"""Administra una campaña; preflight y dry-run nunca crean Jobs ni programaciones."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import tempfile
import uuid

from huggingface_hub import HfApi, get_token

from campaign_controller import (
    ACTIVE, CHECKPOINT_PREFIX, INPUT_BYTES, INPUT_REMOTE, INPUT_SHA256,
    RUN_PREFIX, SCHEDULE, STEP, code_manifest, code_volume, jobs_for_run, stage,
    validate_checkpoint, validate_config,
)
from checkpoint_store import RemoteCheckpointStore
from input_staging import checked_sha256
from job_monitor import utc_now


def git_state() -> dict:
    """Obtiene identidad y limpieza del checkout sin modificar el índice."""
    repository = STEP.parent.parent
    def git(*arguments):
        return subprocess.run(["git", "-C", str(repository), *arguments], check=True,
                              capture_output=True, text=True).stdout.strip()
    return {"git_commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain"))}


def campaign_config(namespace: str, bucket: str, identifier: str, checkout: dict) -> dict:
    return {"schema_version": 1, "campaign_id": identifier, "namespace": namespace,
            "bucket_id": f"{namespace}/{bucket}", "campaign_prefix": f"{RUN_PREFIX}/campanas/{identifier}",
            "run_prefix": RUN_PREFIX, "checkpoint_prefix": CHECKPOINT_PREFIX,
            "input_remote": INPUT_REMOTE, "input_sha256": INPUT_SHA256,
            "verification_seconds": 3600, "worker_timeout_seconds": 5400,
            "worker_flavor": "cpu-upgrade", "git_commit": checkout["git_commit"],
            "code": code_manifest(), "authorized_start": False,
            "created_at_utc": utc_now(), "schedule": SCHEDULE,
            "controller_timeout_seconds": 86400, "controller_flavor": "cpu-basic"}


def preflight(api, store, namespace: str, expected_sha: str | None = None) -> dict:
    """Consulta entrada, manifiesto, privacidad y ejecución; no hace escrituras remotas."""
    api.whoami()
    if api.bucket_info(store.bucket_id).private is not True:
        raise ValueError("El bucket del corpus debe ser privado")
    latest = store.read_json(f"{CHECKPOINT_PREFIX}/latest.json")
    validate_checkpoint(latest)
    if expected_sha is not None and latest["sha256"] != expected_sha:
        raise ValueError("El checkpoint oficial cambió desde la consulta previa")
    if store.read_json(latest["manifest"]) != latest:
        raise ValueError("latest.json no coincide con el manifiesto inmutable")
    if store.stat_file(latest["database"])["size"] != latest["bytes"]:
        raise ValueError("El tamaño remoto del snapshot no coincide")
    if store.stat_file(INPUT_REMOTE)["size"] != INPUT_BYTES:
        raise ValueError("Tamaño de entrada incompatible; el worker comprobará además su SHA-256 completo")
    active = [{"id": job.id, "role": (job.labels or {}).get("role"), "stage": stage(job)}
              for job in jobs_for_run(api, namespace) if stage(job) in ACTIVE]
    schedules = [{"id": schedule.id, "campaign_id": (schedule.job_spec.labels or {}).get("campaign_id")}
                 for schedule in api.list_scheduled_jobs(namespace=namespace, labels={"run_id": "completo-v1"})
                 if not schedule.suspend]
    return {"checkpoint": latest, "active_jobs": active, "active_schedules": schedules,
            "input_bytes": INPUT_BYTES, "private_bucket": True,
            "billing_check_required": True, "full_input_hash_checked_by_worker": True}


def start_campaign(api, store, config: dict, expected_sha: str, *, billing_checked: bool,
                   checkout_clean: bool) -> dict:
    """Publica código fijado y una programación; requiere autorización explícita previa."""
    validate_config(config)
    if not billing_checked or not checkout_clean:
        raise ValueError("Antes de iniciar, confirmar crédito/facturación y crear el commit con checkout limpio")
    result = preflight(api, store, config["namespace"], expected_sha)
    if result["active_jobs"] or result["active_schedules"]:
        raise RuntimeError("Ya hay un Job o programación activa para completo-v1")
    if result["checkpoint"]["phase"] == "exported":
        raise ValueError("La auditoría ya está exportada")
    pointer = f"{RUN_PREFIX}/campaign.json"
    if store.list_files(pointer):
        previous = store.read_json(pointer)
        status = store.read_json(f"{previous['campaign_prefix']}/state.json")["status"]
        if status != "completed":
            raise RuntimeError("Existe una campaña previa; revisar su estado y usar resume")
    prefix = config["campaign_prefix"]
    if store.list_files(prefix + "/"):
        raise FileExistsError("El identificador de campaña ya existe")
    if code_manifest() != config["code"]:
        raise ValueError("El código cambió durante la preparación")
    store.write_json(pointer, {"campaign_id": config["campaign_id"], "campaign_prefix": prefix})
    store.write_json(f"{prefix}/config.json", config)
    state = {"schema_version": 1, "status": "prepared", "sequence": 0, "inflight": None,
             "checkpoint": result["checkpoint"], "history": [], "controller_sessions": {},
             "first_chunk_validated": False, "created_at_utc": utc_now()}
    store.write_json(f"{prefix}/state.json", state)
    store.write_json(f"{prefix}/control.json", {"pause_requested": False})
    for name in config["code"]["files"]:
        store.upload_file(f"{prefix}/code/{name}", STEP / name)
    if code_manifest() != config["code"]:
        raise ValueError("El código cambió durante la subida; no se creará la programación")
    schedule = api.create_scheduled_job(
        namespace=config["namespace"], image="python:3.12", schedule=SCHEDULE,
        suspend=True, concurrency=False, flavor="cpu-basic", timeout=86400,
        command=["sh", "/app/hf/start_hf.sh", "/app/hf/campaign_controller.py",
                 "--bucket-id", config["bucket_id"], "--campaign-prefix", prefix],
        secrets={"HF_TOKEN": get_token()}, env={"PIP_NO_CACHE_DIR": "1"},
        volumes=[code_volume(config)],
        labels={"pipeline": "dedup", "run_id": "completo-v1", "role": "controller",
                "campaign_id": config["campaign_id"]},
    )
    config["schedule_id"] = schedule.id
    store.write_json(f"{prefix}/config.json", config)
    state["status"] = "running"
    store.write_json(f"{prefix}/state.json", state)
    # Sin trigger adicional: el próximo cron inicia una sola sesión, en hasta cinco minutos.
    api.resume_scheduled_job(scheduled_job_id=schedule.id, namespace=config["namespace"])
    return {"campaign_id": config["campaign_id"], "schedule_id": schedule.id,
            "status": "scheduled", "checkpoint": result["checkpoint"]}


def pause_campaign(api, store, config: dict) -> dict:
    """Impide nuevos envíos; el tramo que ya existe puede publicar su cierre."""
    prefix = config["campaign_prefix"]
    store.write_json(f"{prefix}/control.json", {"pause_requested": True, "requested_at_utc": utc_now()})
    api.suspend_scheduled_job(scheduled_job_id=config["schedule_id"], namespace=config["namespace"])
    return {"status": "pause_requested", "active_worker_will_finish": True}


def resume_campaign(api, store, config: dict, expected_sha: str, *, billing_checked: bool) -> dict:
    """Reanuda el artefacto original después de revisar el error y el checkpoint."""
    validate_config(config)
    if not billing_checked:
        raise ValueError("Confirmar crédito/facturación antes de reanudar")
    result = preflight(api, store, config["namespace"], expected_sha)
    if any(item["role"] == "controller" for item in result["active_jobs"]):
        raise RuntimeError("Esperar el cierre del coordinador antes de reanudar")
    prefix = config["campaign_prefix"]
    state = store.read_json(f"{prefix}/state.json")
    if state["status"] == "completed" or result["checkpoint"]["phase"] == "exported":
        raise ValueError("Revisar el cierre de la auditoría exportada; no requiere más workers")
    if any(item["id"] != config["schedule_id"] for item in result["active_schedules"]):
        raise RuntimeError("Hay otra programación activa")
    item = state.get("inflight")
    reconciled = False
    if item and not item.get("job_id"):
        matches = [job for job in jobs_for_run(api, config["namespace"])
                   if (job.labels or {}).get("campaign_id") == config["campaign_id"]
                   and (job.labels or {}).get("chunk_id") == item["chunk_id"]]
        if len(matches) != 1:
            raise RuntimeError("Resolver el envío incierto antes de reanudar; no se repetirá automáticamente")
        item["job_id"] = matches[0].id
        reconciled = True
    if any(job["id"] != (item or {}).get("job_id") for job in result["active_jobs"]):
        raise RuntimeError("Hay un worker ajeno a la campaña")
    if item and not result["active_jobs"] and not reconciled:
        job = api.inspect_job(job_id=item["job_id"], namespace=config["namespace"])
        if stage(job) in ACTIVE:
            raise RuntimeError("El inventario de Jobs cambió; repetir la consulta")
        duration = getattr(job.durations, "running_secs", 0) or 0
        state["history"].append({"job_id": job.id, "chunk_id": item["chunk_id"],
                                 "billable_seconds": ((duration + 59) // 60) * 60,
                                 "reviewed_error": state.get("error"), "export": item["export"]})
        state["inflight"] = None
        state.pop("inflight_billable_seconds", None)
    if not state.get("inflight"):
        state["checkpoint"] = result["checkpoint"]
    state.update(status="running", error=None, resumed_at_utc=utc_now())
    store.write_json(f"{prefix}/state.json", state)
    store.write_json(f"{prefix}/control.json", {"pause_requested": False})
    api.resume_scheduled_job(scheduled_job_id=config["schedule_id"], namespace=config["namespace"])
    return {"status": "scheduled", "campaign_id": config["campaign_id"]}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("preflight", "start", "status", "pause", "resume"), default="preflight")
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--bucket", default="corpus-biomedico-DAP")
    parser.add_argument("--campaign-id")
    parser.add_argument("--expected-checkpoint-sha256", type=checked_sha256)
    parser.add_argument("--authorize-start", action="store_true")
    parser.add_argument("--billing-checked", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.action in {"status", "pause", "resume"} and not args.campaign_id:
        parser.error("Indique --campaign-id")
    if args.action in {"start", "resume"} and not args.dry_run:
        if not args.authorize_start or not args.billing_checked or not args.expected_checkpoint_sha256:
            parser.error("Revisar el resultado con el usuario y pasar --authorize-start, --billing-checked y --expected-checkpoint-sha256")
    identifier = args.campaign_id or ("campaign-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                                      + "-" + uuid.uuid4().hex[:8])
    checkout = git_state()
    config = campaign_config(args.namespace, args.bucket, identifier, checkout)
    # Validar rutas incluso al previsualizar, sin otorgar autorización al documento mostrado.
    validate_config({**config, "authorized_start": True})
    if args.dry_run:
        print(json.dumps({"dry_run": True, "action": args.action, "remote_mutations": False,
                          "checkout": checkout, "configuration": config,
                          "start_requires": ["user_review", "authorize_start", "billing_checked",
                                             "expected_checkpoint_sha256", "clean_committed_checkout"]},
                         ensure_ascii=False, indent=2))
        return 0
    with tempfile.TemporaryDirectory(prefix="dedup-campaign-admin-") as directory:
        store = RemoteCheckpointStore(config["bucket_id"], CHECKPOINT_PREFIX, Path(directory), 120)
        api = HfApi()
        if args.action == "preflight":
            result = {**preflight(api, store, args.namespace, args.expected_checkpoint_sha256), "checkout": checkout}
        elif args.action == "start":
            config.update(authorized_start=True, billing_checked_at_utc=utc_now())
            result = start_campaign(api, store, config, args.expected_checkpoint_sha256,
                                    billing_checked=args.billing_checked, checkout_clean=not checkout["dirty"])
        else:
            config = store.read_json(f"{config['campaign_prefix']}/config.json")
            validate_config(config)
            if config["bucket_id"] != store.bucket_id or config["namespace"] != args.namespace or config["campaign_id"] != identifier:
                raise ValueError("La campaña no coincide con el destino solicitado")
            if args.action == "status":
                result = {"configuration": config,
                          "state": store.read_json(f"{config['campaign_prefix']}/state.json"),
                          "control": store.read_json(f"{config['campaign_prefix']}/control.json")}
            elif args.action == "pause":
                result = pause_campaign(api, store, config)
            else:
                result = resume_campaign(api, store, config, args.expected_checkpoint_sha256,
                                         billing_checked=args.billing_checked)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

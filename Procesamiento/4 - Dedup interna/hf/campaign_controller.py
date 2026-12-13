"""Coordina tramos de auditoría en HF y recupera envíos sin duplicarlos.

La CLI administrativa vive en campaign_cli.py. Este módulo solo corre en HF
después de autorizar el inicio. El estado remoto se confirma antes de cada POST.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
import tempfile
import time
import uuid

from huggingface_hub import HfApi, Volume, get_token

from checkpoint_store import RemoteCheckpointStore, sha256_file
from job_monitor import utc_now
from resource_watch import DISK_BYTES, RAM_BYTES


STEP = Path(__file__).resolve().parent.parent
ROOT = "Base de datos/4 - Dedup interna/v1.0.0"
RUN_PREFIX = ROOT + "/runs/completo-v1"
CHECKPOINT_PREFIX = ROOT + "/checkpoints/completo-v1"
INPUT_REMOTE = "Base de datos/3 - Eliminar ruido/v1.0.0/data/sin_ruido.jsonl"
INPUT_SHA256 = "b5c8c88cfb0930a6fbeb4ac6c912446642be75c7ca5859e8c6e7b18bc050d81f"
INPUT_BYTES = 23_835_715_266
TOTAL_CANDIDATES = 20_290_194
ACTIVE = {"SCHEDULING", "RUNNING", "UPDATING", "STARTING"}
EXPORTS = {"grupos.csv", "miembros.csv", "acciones_propuestas.csv", "auditoria_resumen.json"}
SCHEDULE = "*/5 * * * *"
SESSION_SECONDS = 23 * 3600 + 45 * 60


def code_manifest(directory: Path = STEP) -> dict:
    """Identifica los fuentes desplegados; excluye cachés y artefactos de datos."""
    files = {path.relative_to(directory).as_posix(): sha256_file(path)
             for path in sorted(directory.rglob("*"))
             if path.is_file() and path.suffix in {".py", ".ps1", ".sh", ".md"}
             and "__pycache__" not in path.parts}
    payload = json.dumps(files, sort_keys=True, separators=(",", ":")).encode()
    return {"sha256": hashlib.sha256(payload).hexdigest(), "files": files}


def validate_config(config: dict) -> None:
    """Rechaza campañas sin autorización o fuera del corpus y recorrido aprobados."""
    identifier = config.get("campaign_id", "")
    namespace = config.get("namespace", "")
    bucket_id = config.get("bucket_id", "")
    if (config.get("schema_version") != 1 or config.get("authorized_start") is not True
            or not re.fullmatch(r"[A-Za-z0-9_-]+", identifier)
            or not re.fullmatch(r"[A-Za-z0-9_-]+", namespace)
            or not re.fullmatch(re.escape(namespace) + r"/[A-Za-z0-9_-]+", bucket_id)
            or config.get("campaign_prefix") != f"{RUN_PREFIX}/campanas/{identifier}"
            or config.get("checkpoint_prefix") != CHECKPOINT_PREFIX
            or config.get("run_prefix") != RUN_PREFIX
            or config.get("input_remote") != INPUT_REMOTE
            or config.get("input_sha256") != INPUT_SHA256
            or config.get("verification_seconds") != 3600
            or config.get("worker_timeout_seconds") != 5400
            or config.get("worker_flavor") != "cpu-upgrade"
            or not re.fullmatch(r"[a-f0-9]{40}", config.get("git_commit", ""))
            or not re.fullmatch(r"[a-f0-9]{64}", config.get("code", {}).get("sha256", ""))):
        raise ValueError("Configuración de campaña incompatible o inicio no autorizado")


def validate_checkpoint(value: dict) -> None:
    """Valida el manifiesto antes de usar sus contadores o enviar un worker."""
    if (value.get("snapshot_version") != 2 or value.get("phase") not in {"candidates", "verified", "exported"}
            or value.get("indexed_count") != 2_393_171 or value.get("apply_count") != 0
            or not isinstance(value.get("verified_checked"), int)
            or not 0 <= value["verified_checked"] <= TOTAL_CANDIDATES
            or not isinstance(value.get("bytes"), int) or value["bytes"] <= 0
            or not re.fullmatch(r"[a-f0-9]{64}", value.get("sha256", ""))):
        raise ValueError("Checkpoint oficial incompatible con la auditoría completa")
    for field, folder, extension in (("database", "snapshots", ".sqlite3"), ("manifest", "manifests", ".json")):
        prefix = f"{CHECKPOINT_PREFIX}/{folder}/"
        path = value.get(field, "")
        if not path.startswith(prefix) or "/" in path[len(prefix):] or not path.endswith(extension):
            raise ValueError("Ruta de checkpoint fuera del prefijo oficial")
    last = value.get("verified_last")
    if not isinstance(last, list) or len(last) != 2 or any(type(n) is not int or n < 0 for n in last):
        raise ValueError("Falta el cursor del checkpoint oficial")
    if (value["verified_checked"] and not 0 < last[0] < last[1] <= value["indexed_count"]):
        raise ValueError("El cursor no identifica un par del corpus")
    if value["phase"] != "candidates" and value["verified_checked"] != TOTAL_CANDIDATES:
        raise ValueError("La fase declara verificación completa con candidatos pendientes")


def stage(job) -> str:
    return str(getattr(job.status.stage, "value", job.status.stage)).upper()


def jobs_for_run(api, namespace: str):
    return list(api.list_jobs(namespace=namespace, labels={"run_id": "completo-v1"}))


def estimated_cost(worker_seconds: float, controller_seconds: float) -> dict:
    """Estimaciones de cómputo, separadas de la factura y del almacenamiento."""
    return {"worker_seconds": worker_seconds, "controller_seconds": controller_seconds,
            "published_usd": round(worker_seconds / 3600 * 0.03 + controller_seconds / 3600 * 0.01, 4),
            "observed_charge_scenario_usd": round(worker_seconds / 3600 * 0.096
                                                  + controller_seconds / 3600 * 0.01, 4),
            "includes_storage_or_taxes": False}


class Campaign:
    """Un único coordinador escribe estado; control.json recibe pausa/reanudación."""

    def __init__(self, api, store, config: dict, *, controller_job_id: str):
        validate_config(config)
        self.api, self.store, self.config = api, store, config
        self.prefix = config["campaign_prefix"]
        self.controller_job_id = controller_job_id
        self.state = store.read_json(f"{self.prefix}/state.json")

    def save(self, event: str) -> None:
        self.state["updated_at_utc"] = utc_now()
        self.state["controller_job_id"] = self.controller_job_id
        self.store.write_json(f"{self.prefix}/state.json", self.state)
        self.store.write_json(f"{self.prefix}/events/{uuid.uuid4().hex}.json", {
            "event": event, "at_utc": self.state["updated_at_utc"],
            "status": self.state["status"], "sequence": self.state["sequence"],
            "inflight": self.state.get("inflight"), "error": self.state.get("error"),
        })

    def suspend(self) -> None:
        self.api.suspend_scheduled_job(scheduled_job_id=self.config["schedule_id"],
                                       namespace=self.config["namespace"])

    def fail(self, error: Exception) -> None:
        """Nunca convierte un error o envío incierto en un nuevo intento ciego."""
        self.state.update(status="failed", error=str(error))
        try:
            self.save("failed")
        finally:
            self.suspend()

    def account_controller(self, elapsed: float) -> None:
        sessions = self.state.setdefault("controller_sessions", {})
        sessions[self.controller_job_id] = elapsed
        worker_seconds = (sum(item["billable_seconds"] for item in self.state["history"])
                          + self.state.get("inflight_billable_seconds", 0))
        self.state["estimated_cost"] = estimated_cost(worker_seconds, sum(sessions.values()))

    def validate_result(self, item: dict, report: dict, monitor: dict, latest: dict) -> None:
        """Exige cierre, restauración, procedencia, cursor y presupuestos coherentes."""
        validate_checkpoint(latest)
        before = item["source"]
        if (monitor.get("status") != "completed" or monitor.get("worker_exit_code") != 0
                or report.get("status") != ("completed" if item["export"] else "paused")
                or report.get("official") is not True
                or report.get("restored_checkpoint_verified") is not True
                or report.get("source") != before or report.get("published_checkpoint") != latest
                or report.get("job_id") != item["job_id"]
                or any(report.get(key) != self.config[key] for key in ("campaign_id", "git_commit"))
                or report.get("code_sha256") != self.config["code"]["sha256"]
                or report.get("checkpoint_phase") != latest["phase"]
                or report.get("verified_before") != before["verified_checked"]
                or report.get("verified_after") != latest["verified_checked"]
                or report.get("last_pair_after") != latest["verified_last"]
                or latest["sha256"] == before["sha256"]
                or report.get("pairs_checked") != latest["verified_checked"] - before["verified_checked"]):
            raise ValueError("El cierre del worker no coincide con el checkpoint y el código de campaña")
        resources = report.get("resources", {})
        for key, limit in (("disk_peak_bytes", DISK_BYTES), ("memory_peak_bytes", RAM_BYTES)):
            if not isinstance(resources.get(key), int) or not 0 < resources[key] < limit:
                raise ValueError("Recursos ausentes o presupuesto excedido")
        if item["export"]:
            if (latest["phase"] != "exported" or report.get("exports_validated") is not True
                    or set(report.get("exports", {})) != EXPORTS):
                raise ValueError("La exportación no validó todas sus salidas")
            for name, metadata in report["exports"].items():
                if self.store.stat_file(f"{RUN_PREFIX}/{name}")["size"] != metadata["bytes"]:
                    raise ValueError("Salida remota incompleta")
        elif (report.get("stop_reason") not in {"time_limit", "candidates_exhausted"}
              or latest["phase"] not in {"candidates", "verified"}
              or latest["verified_checked"] < before["verified_checked"]
              or (latest["verified_checked"] == before["verified_checked"] and latest["phase"] != "verified")
              or tuple(latest["verified_last"]) < tuple(before["verified_last"])):
            raise ValueError("El tramo no completó el tiempo previsto o no avanzó")

    def tick(self) -> str:
        """Reconcilia un worker o envía uno; confirma la intención antes del POST."""
        if self.state["status"] in {"failed", "paused", "completed"}:
            self.suspend()
            return self.state["status"]
        control = self.store.read_json(f"{self.prefix}/control.json")
        jobs = jobs_for_run(self.api, self.config["namespace"])
        others = [job for job in jobs if stage(job) in ACTIVE and job.id != self.controller_job_id
                  and (job.labels or {}).get("role") == "controller"]
        if others:
            raise RuntimeError("Hay otro coordinador activo para completo-v1")
        workers = [job for job in jobs if (job.labels or {}).get("role") != "controller"]
        item = self.state.get("inflight")
        if item:
            if not item.get("job_id"):
                matches = [job for job in workers if (job.labels or {}).get("campaign_id") == self.config["campaign_id"]
                           and (job.labels or {}).get("chunk_id") == item["chunk_id"]]
                if len(matches) != 1:
                    raise RuntimeError("Envío incierto: reconciliar el intento antes de volver a enviar")
                item["job_id"] = matches[0].id
                self.save("submission_reconciled")
            job = self.api.inspect_job(job_id=item["job_id"], namespace=self.config["namespace"])
            if any(stage(other) in ACTIVE and other.id != job.id for other in workers):
                raise RuntimeError("Hay otro worker oficial activo")
            if stage(job) in ACTIVE:
                seconds = getattr(job.durations, "running_secs", 0) or 0
                self.state["inflight_billable_seconds"] = math.ceil(seconds / 60) * 60
                return "waiting"
            if stage(job) != "COMPLETED":
                raise RuntimeError(f"El worker {job.id} terminó en {stage(job)}; revisar antes de reanudar")
            report = self.store.read_json(f"{item['diagnostics_prefix']}/result.json")
            monitor = self.store.read_json(f"{item['diagnostics_prefix']}/run.json")
            latest = self.store.read_json(f"{CHECKPOINT_PREFIX}/latest.json")
            self.validate_result(item, report, monitor, latest)
            duration = getattr(job.durations, "running_secs", None)
            if duration is None:
                raise ValueError("Falta la duración del worker para registrar el consumo")
            self.state["history"].append({"job_id": job.id, "chunk_id": item["chunk_id"],
                                          "billable_seconds": math.ceil(duration / 60) * 60,
                                          "result": f"{item['diagnostics_prefix']}/result.json",
                                          "sha256": latest["sha256"], "export": item["export"]})
            self.state.update(checkpoint=latest, inflight=None, first_chunk_validated=True)
            self.state.pop("inflight_billable_seconds", None)
            self.state["projection"] = {key: report.get(key) for key in (
                "pairs_per_second", "remaining_candidates", "estimated_remaining_days")}
            self.save("worker_confirmed")
            if item["export"]:
                self.state["status"] = "completed"
                self.save("completed")
                self.suspend()
                return "completed"
            return "confirmed"
        if control.get("pause_requested"):
            self.state["status"] = "paused"
            self.save("paused")
            self.suspend()
            return "paused"
        if any(stage(job) in ACTIVE for job in workers):
            raise RuntimeError("Hay un worker oficial activo fuera de la campaña")
        latest = self.store.read_json(f"{CHECKPOINT_PREFIX}/latest.json")
        validate_checkpoint(latest)
        if latest != self.state["checkpoint"]:
            raise ValueError("El checkpoint cambió fuera del último tramo confirmado")
        if latest["phase"] == "exported":
            raise ValueError("Checkpoint exportado sin cierre de esta campaña; revisar las salidas")
        self.state["sequence"] += 1
        chunk_id = f"chunk-{self.state['sequence']:06d}"
        diagnostic = f"{RUN_PREFIX}/diagnosticos/{self.config['campaign_id']}-{chunk_id}"
        item = {"chunk_id": chunk_id, "job_id": None, "source": latest,
                "export": latest["phase"] == "verified", "diagnostics_prefix": diagnostic}
        self.state.update(inflight=item, inflight_billable_seconds=0, status="running")
        self.save("submission_intent")
        command = ["sh", "/app/hf/start_hf.sh", "/app/hf/bounded_resume.py", "--official",
                   "--bucket-id", self.config["bucket_id"], "--checkpoint-prefix", CHECKPOINT_PREFIX,
                   "--source-sha256", latest["sha256"], "--run-prefix", RUN_PREFIX,
                   "--diagnostics-prefix", diagnostic, "--input-remote", INPUT_REMOTE,
                   "--input-sha256", INPUT_SHA256, "--output-dir", f"/tmp/dedup-{chunk_id}",
                   "--verification-seconds", "3600", "--worker-seconds", "5000",
                   "--campaign-prefix", self.prefix]
        if item["export"]:
            command.append("--export")
        job = self.api.run_job(
            namespace=self.config["namespace"], image="python:3.12", command=command,
            flavor="cpu-upgrade", timeout=5400, secrets={"HF_TOKEN": get_token()},
            env={"PIP_NO_CACHE_DIR": "1"}, volumes=[code_volume(self.config)],
            labels={"pipeline": "dedup", "run_id": "completo-v1", "role": "worker",
                    "campaign_id": self.config["campaign_id"], "chunk_id": chunk_id},
        )
        item["job_id"] = job.id
        self.save("worker_submitted")
        return "submitted"


def code_volume(config: dict):
    return Volume(type="bucket", source=config["bucket_id"], read_only=True,
                  mount_path="/app", path=f"{config['campaign_prefix']}/code")


def run_controller(api, store, config: dict, *, controller_job_id: str,
                   session_seconds: float = SESSION_SECONDS, sleep=time.sleep, clock=time.monotonic) -> int:
    """Rota el coordinador sin cancelar el worker; la próxima sesión lo adopta."""
    campaign = Campaign(api, store, config, controller_job_id=controller_job_id)
    started = clock()
    try:
        while clock() - started < session_seconds:
            campaign.account_controller(math.ceil((clock() - started) / 60) * 60)
            outcome = campaign.tick()
            print(json.dumps({"status": outcome, "sequence": campaign.state["sequence"],
                              "updated_at_utc": utc_now()}, ensure_ascii=False), flush=True)
            campaign.save("heartbeat")
            if outcome in {"paused", "failed", "completed"}:
                return 0 if outcome != "failed" else 1
            if outcome not in {"confirmed"}:
                sleep(60)
        campaign.account_controller(math.ceil((clock() - started) / 60) * 60)
        campaign.save("controller_rotation")
        return 0
    except Exception as error:
        campaign.fail(error)
        return 1


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket-id", required=True)
    parser.add_argument("--campaign-prefix", required=True)
    args = parser.parse_args(argv)
    identifier = os.environ.get("HF_JOB_ID")
    if not identifier:
        raise RuntimeError("El coordinador solo se ejecuta dentro de un Job de HF autorizado")
    if (not re.fullmatch(r"[A-Za-z0-9_-]+/[A-Za-z0-9_-]+", args.bucket_id)
            or not args.campaign_prefix.startswith(f"{RUN_PREFIX}/campanas/")
            or not re.fullmatch(r"[A-Za-z0-9_-]+", args.campaign_prefix.rsplit("/", 1)[-1])
            or args.campaign_prefix != f"{RUN_PREFIX}/campanas/{args.campaign_prefix.rsplit('/', 1)[-1]}"):
        parser.error("Destino de campaña incompatible")
    with tempfile.TemporaryDirectory(prefix="dedup-controller-") as directory:
        store = RemoteCheckpointStore(args.bucket_id, CHECKPOINT_PREFIX, Path(directory), 120)
        api = HfApi()
        try:
            config = store.read_json(f"{args.campaign_prefix}/config.json")
            validate_config(config)
            if (config["bucket_id"] != args.bucket_id or config["campaign_prefix"] != args.campaign_prefix
                    or code_manifest() != config["code"]):
                raise ValueError("El código desplegado no coincide con la campaña")
            return run_controller(api, store, config, controller_job_id=identifier)
        except Exception as error:
            # Incluso una configuración ilegible debe detener su programación real.
            try:
                state = store.read_json(f"{args.campaign_prefix}/state.json")
                state.update(status="failed", error=str(error), updated_at_utc=utc_now())
                store.write_json(f"{args.campaign_prefix}/state.json", state)
            finally:
                namespace = args.bucket_id.split("/", 1)[0]
                job = api.inspect_job(job_id=identifier, namespace=namespace)
                if job.initiator and job.initiator.type == "scheduled-job":
                    api.suspend_scheduled_job(scheduled_job_id=job.initiator.id, namespace=namespace)
            print(str(error), file=sys.stderr, flush=True)
            return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Adaptador de Hugging Face Jobs para el paso 4 de deduplicación.

Mantiene SQLite en disco temporal y transfiere checkpoints verificados mediante
la API de Buckets. Las salidas de auditoría siguen usando el bucket montado.
"""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
import traceback


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from checkpoint_store import RemoteCheckpointStore
from input_staging import checked_sha256, stage_input

STEP_DIR = HERE.parent
WORKFLOW_PATH = STEP_DIR / "4_Dedup_interna.py"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_workflow():
    sys.path.insert(0, str(STEP_DIR))
    spec = importlib.util.spec_from_file_location("dedup_step4_hf", WORKFLOW_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"No se pudo cargar {WORKFLOW_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("audit", "apply"), default="audit")
    parser.add_argument("--input-file", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--checkpoint-dir", type=Path, required=True)
    parser.add_argument("--bucket-id", required=True)
    parser.add_argument("--checkpoint-prefix", required=True)
    parser.add_argument("--checkpoint-timeout-seconds", type=int, default=1800)
    parser.add_argument("--scratch-dir", type=Path, default=Path("/tmp/dedup"))
    parser.add_argument("--review-csv", type=Path)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--progress-every", type=int, default=10000)
    parser.add_argument("--heartbeat-seconds", type=float, default=15.0)
    parser.add_argument("--checkpoint-seconds", type=float, default=3600.0)
    parser.add_argument("--max-bucket", type=int, default=64)
    parser.add_argument("--max-records", type=int, default=0)
    parser.add_argument("--local-input-sha256", type=checked_sha256)
    parser.add_argument("--expected-checkpoint-sha256", type=checked_sha256)
    parser.add_argument("--verification-seconds", type=int)
    args = parser.parse_args(argv)
    if args.local_input_sha256:
        parser.error("La copia local sin presupuesto fue deshabilitada; use bounded_resume.py")
    if args.mode == "audit" and args.checkpoint_prefix.rstrip("/").endswith("/checkpoints/completo-v1"):
        parser.error("La auditoria oficial requiere bounded_resume.py y presupuestos de recursos")
    if (args.local_input_sha256 or args.expected_checkpoint_sha256 or args.verification_seconds is not None
            ) and (args.mode != "audit" or not args.resume or args.max_records):
        parser.error("La copia local y los límites requieren reanudar una auditoría completa")
    if args.verification_seconds is not None and args.verification_seconds < 1:
        parser.error("--verification-seconds debe ser positivo")
    return args


def run(argv=None, *, checkpoint_store=None) -> int:
    args = parse_args(argv)
    input_path = args.input_file.resolve()
    output_dir = args.output_dir.resolve()
    checkpoint_dir = args.checkpoint_dir.resolve()
    scratch_dir = args.scratch_dir.resolve()
    state_dir = scratch_dir / "state"
    local_checkpoint_dir = scratch_dir / "checkpoints"
    status_path = output_dir / "run.json"
    if not input_path.is_file():
        raise FileNotFoundError(input_path)
    output_dir.mkdir(parents=True, exist_ok=True)
    store = checkpoint_store or RemoteCheckpointStore(
        args.bucket_id, args.checkpoint_prefix, scratch_dir / "metadata",
        args.checkpoint_timeout_seconds,
    )
    restored = None
    if args.resume:
        restored = store.restore(state_dir)
        if restored is None and (status_path.exists() or args.local_input_sha256
                                 or args.expected_checkpoint_sha256 or args.verification_seconds is not None):
            raise RuntimeError("La ejecución previa existe pero no hay checkpoint válido")
    elif (checkpoint_dir / "latest.json").exists():
        raise ValueError("Ya existe un checkpoint remoto; use --resume u otro run-id")
    if args.expected_checkpoint_sha256 and restored.get("sha256") != args.expected_checkpoint_sha256:
        raise ValueError("El checkpoint oficial cambió respecto del punto de partida esperado")
    if args.verification_seconds is not None and restored.get("phase") != "candidates":
        raise ValueError("Un tramo acotado requiere un checkpoint en fase candidates")
    if restored and args.local_input_sha256:
        store.protected_files.update(restored[key] for key in ("database", "manifest") if restored.get(key))

    status = {
        "schema_version": 1,
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "job_id": os.environ.get("JOB_ID"),
        "input_file": str(input_path),
        "output_dir": str(output_dir),
        "checkpoint_dir": str(checkpoint_dir),
        "checkpoint_transport": "huggingface_hub_api",
        "restored_indexed_count": restored.get("indexed_count", 0) if restored else 0,
        "mode": args.mode,
        "max_records": args.max_records,
        "max_bucket": args.max_bucket,
        "batch_size": args.batch_size,
    }
    if args.local_input_sha256 or args.verification_seconds is not None:
        status.update(input_mode="local_copy" if args.local_input_sha256 else "mounted_bucket",
                      restored_checkpoint=restored, checkpoint_history=[],
                      verification_limit_seconds=args.verification_seconds)
    atomic_json(status_path, status)
    workflow_args = [
        "--mode", args.mode,
        "--input-file", str(input_path),
        "--output-dir", str(output_dir),
        "--state-dir", str(state_dir),
        "--checkpoint-mirror-dir", str(local_checkpoint_dir),
        "--checkpoint-mirror-seconds", str(args.checkpoint_seconds),
        "--batch-size", str(args.batch_size),
        "--progress-every", str(args.progress_every),
        "--heartbeat-seconds", str(args.heartbeat_seconds),
        "--max-bucket", str(args.max_bucket),
        "--max-records", str(args.max_records),
    ]
    if args.review_csv is not None:
        workflow_args.extend(("--review-csv", str(args.review_csv.resolve())))
    if args.resume:
        workflow_args.append("--resume")
    workflow = load_workflow()
    publisher = store.publish
    staged_input = None
    try:
        if args.local_input_sha256:
            staged_input = scratch_dir / "input-local.jsonl"

            def staging_progress(phase, **fields):
                status.update(phase=phase, staging_progress=fields, updated_at_utc=utc_now())
                atomic_json(status_path, status)
                print(f"[ENTRADA] {fields['bytes_copied']:,}/{fields['total_bytes']:,} bytes copiados",
                      flush=True)

            status["input_staging"] = stage_input(
                input_path, staged_input, args.local_input_sha256, staging_progress,
                reserve_bytes=(state_dir / "dedup_estado.sqlite3").stat().st_size,
            )
            status.pop("staging_progress", None)
            workflow_args[workflow_args.index("--input-file") + 1] = str(staged_input)

        if "checkpoint_history" in status:
            status.update(phase="auditing", updated_at_utc=utc_now())
            atomic_json(status_path, status)
            started = time.monotonic()

            def publisher(path, metadata):
                published = store.publish(path, metadata)
                status["checkpoint_history"].append(published)
                status.update(published_checkpoint=published, updated_at_utc=utc_now(),
                              audit_seconds=time.monotonic() - started)
                atomic_json(status_path, status)
                print(f"[HF] Pares confirmados en el bucket: {published['verified_checked']:,}", flush=True)

        result = workflow.main(
            workflow_args, checkpoint_publisher=publisher,
            remote_confirmed_count=restored.get("indexed_count", 0) if restored else 0,
            verification_seconds=args.verification_seconds,
            discard_published_copy=bool(args.local_input_sha256),
        )
        if staged_input is not None:
            staged_input.unlink()
        if args.verification_seconds is not None:
            status.update(phase="restoring_published_checkpoint", updated_at_utc=utc_now())
            atomic_json(status_path, status)
            published = status["published_checkpoint"]
            check_state = scratch_dir / "verify-published"
            confirmed = store.restore_snapshot(check_state, published["manifest"], published["sha256"])
            check_db = check_state / "dedup_estado.sqlite3"
            with closing(sqlite3.connect(check_db.as_uri() + "?mode=ro", uri=True)) as db:
                if confirmed != published or any(
                    workflow.get_meta(db, key, default) != published[key]
                    for key, default in (("phase", None), ("verified_checked", 0), ("verified_last", [0, 0]))
                ):
                    raise ValueError("El checkpoint oficial restaurado no coincide con el avance publicado")
            status.update(restored_checkpoint_verified=True,
                          verified_pairs_added=published["verified_checked"] - restored["verified_checked"])
    except BaseException as error:
        status.update({
            "status": "failed",
            "updated_at_utc": utc_now(),
            "error_type": type(error).__name__,
            "error": str(error),
            "traceback": traceback.format_exc(),
        })
        atomic_json(status_path, status)
        raise
    status.update(status="paused" if args.verification_seconds is not None else "completed",
                  updated_at_utc=utc_now())
    if "checkpoint_history" in status:
        status["phase"] = status["status"]
    atomic_json(status_path, status)
    return result


if __name__ == "__main__":
    try:
        raise SystemExit(run())
    except (ValueError, OSError, sqlite3.Error) as error:
        print(f"Error: {error}", file=sys.stderr, flush=True)
        raise SystemExit(1)

"""Valida un snapshot y prueba los próximos pares sin modificar el checkpoint."""

from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys
import time
import traceback

from job_monitor import atomic_json, monitor, utc_now


HERE = Path(__file__).resolve().parent


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--checkpoint-file", type=Path)
    source.add_argument("--checkpoint-prefix")
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--input-file", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--bucket-id")
    parser.add_argument("--diagnostics-prefix")
    parser.add_argument("--sample-pairs", type=int, default=200)
    parser.add_argument("--max-seconds", type=float, default=1800)
    parser.add_argument("--upload-seconds", type=float, default=60)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.sample_pairs < 1 or args.max_seconds <= 0 or args.upload_seconds <= 0:
        parser.error("sample-pairs, max-seconds y upload-seconds deben ser positivos")
    if args.checkpoint_prefix and not args.bucket_id:
        parser.error("checkpoint-prefix requiere bucket-id")
    if args.checkpoint_file and not args.manifest:
        parser.error("Una copia local requiere --manifest para validar su hash")
    if bool(args.bucket_id) != bool(args.diagnostics_prefix):
        parser.error("bucket-id y diagnostics-prefix deben indicarse juntos")
    return args


def load_workflow():
    sys.path.insert(0, str(HERE.parent))
    spec = importlib.util.spec_from_file_location("dedup_probe_workflow", HERE.parent / "4_Dedup_interna.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def inspect(args) -> dict:
    output = args.output_dir.resolve()
    progress = {"probe_only": True, "phase": "preparing"}
    result = {"probe_only": True, "status": "running", "started_at_utc": utc_now()}

    def update(phase=None, **fields):
        if phase is not None:
            progress["phase"] = phase
        progress.update(fields, updated_at_utc=utc_now())
        atomic_json(output / "progress.json", progress)
        print("[PROGRESO] " + json.dumps(progress, ensure_ascii=False), flush=True)

    def save():
        atomic_json(output / "result.json", result)

    try:
        if args.checkpoint_prefix:
            from checkpoint_store import RemoteCheckpointStore
            prefix = args.checkpoint_prefix.strip("/")
            store = RemoteCheckpointStore(args.bucket_id, prefix, output / "transfer-worker", 1200)
            update("download_manifest")
            manifest_path = output / "source-manifest.json"
            store._transfer("download", prefix + "/latest.json", manifest_path)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            remote = manifest.get("database", "")
            if not remote.startswith(prefix + "/snapshots/") or "/../" in remote:
                raise ValueError("El manifiesto no apunta a un snapshot inmutable del run")
            source = output / "source.sqlite3"
            update("download_checkpoint", checkpoint=remote, expected_bytes=manifest.get("bytes"))
            store._transfer("download", remote, source)
        else:
            source = args.checkpoint_file.resolve()
            manifest = json.loads(args.manifest.read_text(encoding="utf-8"))

        if manifest.get("snapshot_version") != 2 or source.stat().st_size != manifest.get("bytes"):
            raise ValueError("Formato o tamaño del snapshot incompatible con su manifiesto")
        result["source_manifest"] = manifest
        update("sha256", bytes_checked=0, total_bytes=source.stat().st_size)
        digest = hashlib.sha256()
        checked = 0
        last_update = time.monotonic()
        with source.open("rb") as stream:
            for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
                digest.update(block)
                checked += len(block)
                if time.monotonic() - last_update >= 15:
                    update(bytes_checked=checked)
                    last_update = time.monotonic()
        if digest.hexdigest() != manifest.get("sha256"):
            raise ValueError("SHA-256 del checkpoint incompatible con su manifiesto")
        result["sha256_verified"] = True
        save()
        workflow = load_workflow()
        with closing(sqlite3.connect(source.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA cache_size=-131072")
            db.execute("PRAGMA mmap_size=2147418112")
            meta = {row["key"]: json.loads(row["value"]) for row in db.execute("SELECT key,value FROM meta")}
            result["meta"] = meta
            if not workflow.compatible_identity(meta.get("input_identity", {}), workflow.quick_identity(args.input_file)):
                raise ValueError("La entrada no coincide con el checkpoint")
            if meta.get("limit") != 0 or meta.get("max_bucket") != 64:
                raise ValueError("Se esperaba la auditoría completa con max_bucket=64 y limit=0")
            if meta.get("phase") not in ("candidates", "verified", "exported", "applied"):
                raise ValueError("El checkpoint todavía no completó la generación de candidatos")
            if meta.get("indexed_offset") != args.input_file.stat().st_size:
                raise ValueError("La indexación no cubre toda la entrada")
            if meta.get("indexed_count") != manifest.get("indexed_count"):
                raise ValueError("El contador de entrada difiere del manifiesto")

            def sql_heartbeat():
                nonlocal last_update
                if time.monotonic() - last_update >= 15:
                    update(sql_active=True)
                    last_update = time.monotonic()
                return 0

            db.set_progress_handler(sql_heartbeat, 100_000)
            update("quick_check", bytes_checked=checked)
            errors = [row[0] for row in db.execute("PRAGMA quick_check")]
            if errors != ["ok"]:
                raise sqlite3.DatabaseError("quick_check: " + "; ".join(errors[:10]))
            result["quick_check"] = "ok"
            save()
            for table in ("records", "candidates", "verified", "groups"):
                update("count_" + table)
                result[table] = db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0]
                save()
            last = meta.get("verified_last", [0, 0])
            update("count_pending")
            pending = db.execute("SELECT COUNT(*) FROM candidates WHERE (a,b)>(?,?)", last).fetchone()[0]
            result["pending_candidates"] = pending
            if result["records"] != meta["indexed_count"]:
                raise ValueError("El contador de registros no coincide con la tabla records")
            if result["candidates"] - pending != meta.get("verified_checked", 0):
                raise ValueError("verified_last y verified_checked no describen el mismo avance")
            if result["verified"] > meta.get("verified_checked", 0):
                raise ValueError("Hay más coincidencias que pares comprobados")
            result["verification_percent"] = round(100 * (result["candidates"] - pending) / result["candidates"], 2) if result["candidates"] else 100.0
            save()
            pairs = db.execute("SELECT a,b FROM candidates WHERE (a,b)>(?,?) ORDER BY a,b LIMIT ?",
                               (*last, args.sample_pairs)).fetchall()
            samples = []
            reader = workflow.RecordReader(args.input_file, db)
            try:
                for row in pairs:
                    a, b = row["a"], row["b"]
                    update("sample_verification", current_pair=[a, b], sample_checked=len(samples))
                    started = time.monotonic()
                    record_a, tokens_a = reader.get(a)
                    record_b, tokens_b = reader.get(b)
                    # Mismos criterios y funciones puras que verify_pairs; no se escribe SQLite.
                    if workflow.exact_text_key(record_a["texto"]) == workflow.exact_text_key(record_b["texto"]) and len(tokens_a) >= 20:
                        kind = "exacto"
                    else:
                        j, ca, cb, matches = workflow.similarity(tokens_a, tokens_b)
                        kind = workflow.relation(tokens_a, tokens_b, j, ca, cb, matches)
                    samples.append({"pair": [a, b], "seconds": time.monotonic() - started, "relation": kind})
                    update(sample_checked=len(samples), last_completed_pair=[a, b])
            finally:
                reader.close()
            result["sample"] = samples
            result["sample_seconds"] = sum(item["seconds"] for item in samples)
            result["sample_pairs_per_second"] = len(samples) / result["sample_seconds"] if result["sample_seconds"] else None
        result.update(status="completed", finished_at_utc=utc_now())
        save()
        update("completed", sample_checked=len(samples))
        return result
    except BaseException as error:
        result.update(status="failed", error_type=type(error).__name__, error=str(error), finished_at_utc=utc_now())
        save()
        update("failed", error=str(error))
        raise


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    args = parse_args(argv)
    if args.worker:
        try:
            inspect(args)
            return 0
        except Exception:
            traceback.print_exc()
            return 1
    command = [sys.executable, "-u", str(Path(__file__).resolve()), *argv, "--worker"]
    return monitor(command, args.output_dir, args.max_seconds, bucket_id=args.bucket_id,
                   prefix=args.diagnostics_prefix, upload_seconds=args.upload_seconds)


if __name__ == "__main__":
    raise SystemExit(main())

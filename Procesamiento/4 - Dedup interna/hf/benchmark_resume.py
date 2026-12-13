"""Mide una reanudación real sobre una copia y verifica el checkpoint publicado."""

from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
import time

from checkpoint_store import RemoteCheckpointStore
from dedup_hf import load_workflow
from input_staging import checked_sha256, stage_input
from job_monitor import atomic_json, diagnostic_prefix, monitor, utc_now


def run(args, *, store_factory=RemoteCheckpointStore) -> dict:
    output = args.output_dir
    input_path = args.input_file
    report = {"status": "running", "benchmark_only": True, "started_at_utc": utc_now(),
              "input_mode": "local_copy" if args.local_input_sha256 else "mounted_bucket",
              "target_pairs": args.max_pairs, "verification_limit_seconds": args.verify_seconds,
              "batch_size": args.batch_size, "batches": []}

    def progress(phase: str, **fields):
        atomic_json(output / "result.json", report)
        state = {"phase": phase, "updated_at_utc": utc_now(), **fields}
        atomic_json(output / "progress.json", state)
        print("[BENCHMARK] " + json.dumps(state, ensure_ascii=False), flush=True)

    def batch_done(batch: dict):
        report["batches"].append(batch)
        progress("verifying", **batch)

    workflow = load_workflow()
    source = store_factory(args.bucket_id, args.checkpoint_prefix, output / "source-meta", 300)
    destination = store_factory(args.bucket_id, f"{args.diagnostics_prefix}/checkpoints",
                                output / "destination-meta", 300)
    state_dir = output / "state"
    heartbeat = workflow.AuditHeartbeat(15)
    try:
        progress("restoring_source")
        started = time.monotonic()
        manifest = source.restore_snapshot(state_dir, args.source_manifest, args.source_sha256)
        report.update(source=manifest, source_restore_seconds=time.monotonic() - started)
        if manifest.get("phase") != "candidates":
            raise ValueError("El snapshot debe estar en la fase candidates")
        with closing(workflow.connect(state_dir / "dedup_estado.sqlite3")) as db:
            def meta(key, default=None):
                return workflow.get_meta(db, key, default)

            if (meta("phase") != "candidates" or meta("limit") != 0 or meta("max_bucket") != 64
                    or not workflow.compatible_identity(meta("input_identity", {}),
                                                        workflow.quick_identity(input_path))
                    or meta("indexed_offset") != input_path.stat().st_size):
                raise ValueError("La entrada o la configuración no coincide con la auditoría completa")
            before = meta("verified_checked", 0)
            last_before = meta("verified_last", [0, 0])
            total = db.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]
            pending = db.execute("SELECT COUNT(*) FROM candidates WHERE (a,b)>(?,?)", last_before).fetchone()[0]
            if before != manifest.get("verified_checked") or total != before + pending:
                raise ValueError("Los contadores del snapshot no coinciden")
            report.update(verified_before=before, last_pair_before=last_before,
                          candidate_pairs=total, pending_at_source=pending)
            if args.local_input_sha256:
                input_path = output / "input-local.jsonl"
                report["input_staging"] = stage_input(args.input_file, input_path,
                                                      args.local_input_sha256, progress)
            progress("verifying", verified_checked=before)
            started = time.monotonic()
            heartbeat.start()
            try:
                reason = workflow.verify_pairs(
                    db, input_path, args.batch_size, 0, heartbeat,
                    max_pairs=args.max_pairs, max_seconds=args.verify_seconds, on_batch=batch_done,
                )
            finally:
                heartbeat.close()
            seconds = time.monotonic() - started
            after = meta("verified_checked", 0)
            last_after = meta("verified_last", [0, 0])
            checked = after - before
            rate = checked / seconds if checked else None
            report.update(stop_reason=reason, verified_after=after, last_pair_after=last_after,
                          pairs_checked=checked, verification_seconds=seconds, pairs_per_second=rate,
                          pending_in_test_checkpoint=pending - checked)
            for field in ("read_seconds", "compare_seconds", "write_seconds"):
                report[field] = sum(batch[field] for batch in report["batches"])
            if rate is not None:
                report["estimated_verification_days_from_source"] = pending / rate / 86400
            if checked == 0:
                raise RuntimeError("No se confirmó ningún par en la prueba")
            if args.local_input_sha256:
                input_path.unlink()

            progress("publishing_checkpoint", verified_checked=after)
            started = time.monotonic()
            mirror = workflow.CheckpointMirror(output / "mirror", publisher=destination.publish)
            mirror.snapshot(db, force=True)
            report["publish_seconds"] = time.monotonic() - started

        published = destination.current
        report["published_checkpoint"] = published
        if published is None:
            raise RuntimeError("No se confirmó la publicación del checkpoint de prueba")
        # El worker conserva la copia de trabajo y libera el duplicado antes de descargar otro.
        (mirror.directory / "latest.sqlite3").unlink()
        progress("validating_published_checkpoint", verified_checked=after)
        started = time.monotonic()
        restored_state = output / "restored"
        restored = destination.restore_snapshot(restored_state, published["manifest"], published["sha256"])
        restored_db = restored_state / "dedup_estado.sqlite3"
        with closing(sqlite3.connect(restored_db.as_uri() + "?mode=ro", uri=True)) as db:
            if (restored != published or restored.get("verified_checked") != after
                    or workflow.get_meta(db, "phase") != "candidates"
                    or workflow.get_meta(db, "verified_checked") != after
                    or workflow.get_meta(db, "verified_last") != last_after):
                raise ValueError("La restauración no coincide con el avance publicado")
        report.update(status="completed" if checked == args.max_pairs else "partial",
                      finished_at_utc=utc_now(), restored_checkpoint_verified=True,
                      published_restore_seconds=time.monotonic() - started)
        progress(report["status"], verified_checked=after, pairs_checked=checked)
        return report
    except Exception as error:
        report.update(status="failed", error=str(error), finished_at_utc=utc_now())
        progress("failed", error=str(error))
        raise


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket-id", required=True)
    parser.add_argument("--checkpoint-prefix", required=True)
    parser.add_argument("--source-manifest", required=True)
    parser.add_argument("--source-sha256", required=True)
    parser.add_argument("--diagnostics-prefix", required=True)
    parser.add_argument("--input-file", type=Path, required=True)
    parser.add_argument("--local-input-sha256", help="Copia el JSONL al disco y valida su SHA-256 completo")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--max-pairs", type=int, default=3000)
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--verify-seconds", type=int, default=1200)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.local_input_sha256:
        parser.error("La copia local sin presupuesto fue deshabilitada; use bounded_resume.py")
    if min(args.batch_size, args.max_pairs, args.verify_seconds) < 1 or args.verify_seconds > 1200:
        parser.error("Los límites deben ser positivos y la verificación admite hasta 1200 segundos")
    if args.local_input_sha256:
        try:
            args.local_input_sha256 = checked_sha256(args.local_input_sha256)
        except ValueError as error:
            parser.error(str(error))
    args.output_dir = args.output_dir.resolve()
    args.diagnostics_prefix = diagnostic_prefix(args.diagnostics_prefix)
    args.checkpoint_prefix = args.checkpoint_prefix.strip("/")
    root, separator, run_id = args.checkpoint_prefix.rpartition("/checkpoints/")
    diagnostics_dir, _, _ = args.diagnostics_prefix.rpartition("/")
    if not separator or not run_id or diagnostics_dir != f"{root}/runs/{run_id}/diagnosticos":
        parser.error("El destino debe ser una carpeta de diagnóstico del run de origen")
    if args.worker:
        run(args)
        return 0
    command = [sys.executable, "-u", str(Path(__file__).resolve()), *argv, "--worker"]
    return monitor(command, args.output_dir, 3300, bucket_id=args.bucket_id,
                   prefix=args.diagnostics_prefix, probe_only=False)


if __name__ == "__main__":
    raise SystemExit(main())

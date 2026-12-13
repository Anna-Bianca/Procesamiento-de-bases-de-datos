"""Reanuda la auditoría con presupuestos de disco y RAM y publica al cerrar."""

from __future__ import annotations

import argparse
import csv
from contextlib import closing, contextmanager
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import time
from types import SimpleNamespace

from checkpoint_store import RemoteCheckpointStore, checkpoint_metadata, sha256_file
from dedup_hf import load_workflow
from input_staging import checked_sha256
from job_monitor import atomic_json, diagnostic_prefix, monitor, utc_now
from resource_watch import DISK_BYTES, RAM_BYTES, ResourceWatch


BOOTSTRAP_SHA = "26e716e7c7741513a0e61084811778d1063be8a64420d4ffd9b95d66738ef911"
TOTAL_CANDIDATES = 20_290_194
BASELINE_PAIRS = 3000
BASELINE_DAYS = 50.95


def export_metadata(exports, workflow, source):
    """Comprueba esquemas y recuentos de los CSV antes de publicar la auditoría."""
    summary = json.loads((exports / "auditoria_resumen.json").read_text(encoding="utf-8"))
    if summary["input_records"] != source["indexed_count"]:
        raise ValueError("La exportación no conserva el recuento de entrada")
    result = {}
    members = actions = 0
    for name, columns in (("grupos.csv", workflow.GROUP_COLUMNS),
                          ("miembros.csv", workflow.MEMBER_COLUMNS),
                          ("acciones_propuestas.csv", workflow.ACTION_COLUMNS)):
        rows = 0
        with (exports / name).open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if reader.fieldnames != columns:
                raise ValueError(f"Esquema incorrecto: {name}")
            for row in reader:
                rows += 1
                if name == "grupos.csv":
                    members += int(row["member_count"])
                    actions += int(row["proposed_deletions"]) + int(row["proposed_trims"])
        result[name] = {"rows": rows}
    if (result["grupos.csv"]["rows"] != summary["groups"]
            or result["miembros.csv"]["rows"] != members
            or result["acciones_propuestas.csv"]["rows"] != actions):
        raise ValueError("Los recuentos de exportación no coinciden")
    result["auditoria_resumen.json"] = {}
    for name, metadata in result.items():
        path = exports / name
        metadata.update(bytes=path.stat().st_size, sha256=sha256_file(path))
    return result


def readonly(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def compare_reference(workflow, original, reference, before, last):
    query = "SELECT * FROM verified WHERE (a,b)>(?,?) AND (a,b)<=(?,?) ORDER BY a,b"
    with closing(readonly(original)) as current, closing(readonly(reference)) as baseline:
        if workflow.get_meta(baseline, "verified_last") != last:
            raise ValueError("El tramo no coincide con el último par del benchmark de referencia")
        if current.execute(query, (*before, *last)).fetchall() != baseline.execute(query, (*before, *last)).fetchall():
            raise ValueError("Las coincidencias del tramo difieren del benchmark de referencia")


def run(args, *, store_factory=RemoteCheckpointStore, watch_factory=ResourceWatch):
    output = args.output_dir
    work = output / "work"
    work.mkdir(parents=True, exist_ok=True)
    staged = work / "input.partial"
    input_file = work / "input.jsonl"
    state = work / "state"
    active_db = state / "dedup_estado.sqlite3"
    snapshot = work / "snapshot.sqlite3"
    store = store_factory(args.bucket_id, args.checkpoint_prefix, work / "metadata", 300)
    target = store if args.official else store_factory(args.bucket_id, args.diagnostics_prefix + "/checkpoints",
                                                       work / "diagnostic-meta", 300)
    workflow = load_workflow()
    report = {"status": "running", "official": args.official, "export_only": args.export,
              "job_id": os.environ.get("HF_JOB_ID") or os.environ.get("JOB_ID"), "started_at_utc": utc_now(),
              "budget_disk_bytes": DISK_BYTES, "budget_ram_bytes": RAM_BYTES, "timings": {}}
    if getattr(args, "campaign_prefix", None):
        from campaign_controller import code_manifest, validate_config
        campaign = store.read_json(f"{args.campaign_prefix}/config.json")
        validate_config(campaign)
        if (campaign["bucket_id"] != args.bucket_id or campaign["checkpoint_prefix"] != args.checkpoint_prefix
                or campaign["campaign_prefix"] != args.campaign_prefix or code_manifest() != campaign["code"]):
            raise ValueError("El código del worker no coincide con el artefacto de campaña")
        report.update(campaign_id=campaign["campaign_id"], git_commit=campaign["git_commit"],
                      code_sha256=campaign["code"]["sha256"])
    watch = None

    def progress(phase, **fields):
        status = {"phase": phase, "updated_at_utc": utc_now(), **fields}
        atomic_json(output / "progress.json", status)
        atomic_json(output / "result.json", report)
        print("[TRAMO] " + json.dumps(status, ensure_ascii=False), flush=True)

    @contextmanager
    def phase(name):
        progress(name)
        started = time.monotonic()
        try:
            with watch.measure(name):
                yield
        finally:
            report["timings"][name] = time.monotonic() - started

    try:
        with watch_factory(output) as watch:
            with phase("restore_source"):
                source = store._json_from_bucket(f"{store.prefix}/latest.json")
                if source.get("sha256") != args.source_sha256:
                    raise ValueError("El checkpoint de partida cambió desde la consulta previa")
                required_phase = "verified" if args.export else "candidates"
                if source.get("phase") != required_phase:
                    raise ValueError(f"Se esperaba el checkpoint en fase {required_phase}")
                watch.reserve_disk(source["bytes"])
                if store.restore_snapshot(state, source["manifest"], args.source_sha256) != source:
                    raise ValueError("El manifiesto inmutable no coincide con latest.json")
                report["source"] = source
                if args.official:
                    target.current = source
                    if source["sha256"] == BOOTSTRAP_SHA:
                        target.protected_files.update((source["database"], source["manifest"]))

            with phase("download_and_validate_input"):
                with closing(readonly(active_db)) as db:
                    expected_size = workflow.get_meta(db, "indexed_offset")
                if not isinstance(expected_size, int) or expected_size <= 0:
                    raise ValueError("El checkpoint no registra el tamaño de la entrada")
                watch.reserve_disk(expected_size)
                store._transfer("download", args.input_remote, staged)
                if staged.stat().st_size != expected_size or sha256_file(staged) != args.input_sha256:
                    raise ValueError("Tamaño o SHA-256 incompatibles con la entrada del paso 4")
                staged.replace(input_file)
                report["input"] = {"bytes": expected_size, "sha256": args.input_sha256}

            last_at_reference = None
            with phase("export" if args.export else "verify"), closing(workflow.connect(active_db)) as db:
                if (workflow.get_meta(db, "phase") != required_phase or workflow.get_meta(db, "limit") != 0
                        or workflow.get_meta(db, "max_bucket") != 64 or not workflow.compatible_identity(
                            workflow.get_meta(db, "input_identity", {}), workflow.quick_identity(input_file))):
                    raise ValueError("La entrada o la configuración no coincide con la auditoría completa")
                before = workflow.get_meta(db, "verified_checked", 0)
                last_before = workflow.get_meta(db, "verified_last", [0, 0])
                if before != source["verified_checked"]:
                    raise ValueError("El avance de la copia difiere del manifiesto")
                if args.export:
                    exports = work / "exports"
                    exports.mkdir()
                    workflow.run_audit(db, input_file, exports, SimpleNamespace(
                        max_records=0, max_bucket=64, batch_size=args.batch_size, progress_every=1000,
                        heartbeat_seconds=15,
                    ))
                    report["exports"] = export_metadata(exports, workflow, source)
                    report["exports_validated"] = True
                else:
                    heartbeat = workflow.AuditHeartbeat(15)

                    def batch_done(batch):
                        report.update(verified_checked=batch["verified_checked"], verified_last=batch["verified_last"])
                        progress("verify", **batch)

                    deadline = time.monotonic() + args.verification_seconds
                    heartbeat.start()
                    try:
                        reason = "continue"
                        if args.reference_manifest:
                            started = time.monotonic()
                            reason = workflow.verify_pairs(db, input_file, args.batch_size, 0, heartbeat,
                                                           max_pairs=BASELINE_PAIRS, max_seconds=args.verification_seconds,
                                                           on_batch=batch_done, stop_requested=watch.near_limit)
                            if reason != "pair_limit":
                                raise RuntimeError("La prueba no completó el tramo de referencia de 3.000 pares")
                            last_at_reference = workflow.get_meta(db, "verified_last")
                            report["reference_verification_seconds"] = time.monotonic() - started
                        remaining = deadline - time.monotonic()
                        if remaining > 0:
                            reason = workflow.verify_pairs(db, input_file, args.batch_size, 0, heartbeat,
                                                           max_seconds=remaining, on_batch=batch_done,
                                                           stop_requested=watch.near_limit)
                        if reason == "candidates_exhausted":
                            workflow.put_meta(db, "phase", "verified")
                            db.commit()
                    finally:
                        heartbeat.close()
                    report["stop_reason"] = reason
                count = workflow.get_meta(db, "verified_checked", 0)
                last = workflow.get_meta(db, "verified_last", [0, 0])
                final_phase = workflow.get_meta(db, "phase")
                report.update(verified_before=before, verified_after=count, last_pair_after=last,
                              pairs_checked=count - before, checkpoint_phase=final_phase)
                if count == before and not args.export and final_phase != "verified":
                    raise RuntimeError("El tramo no confirmó pares nuevos")

            input_file.unlink()
            progress("input_released")
            if last_at_reference is not None:
                with phase("compare_reference"):
                    prefix = args.reference_manifest.rsplit("/manifests/", 1)[0]
                    reference_store = store_factory(args.bucket_id, prefix, work / "reference-meta", 300)
                    reference_dir = work / "reference"
                    watch.reserve_disk(source["bytes"])
                    reference_store.restore_snapshot(reference_dir, args.reference_manifest, args.reference_sha256)
                    reference_db = reference_dir / "dedup_estado.sqlite3"
                    compare_reference(workflow, active_db, reference_db, last_before, last_at_reference)
                    reference_db.unlink()
                    report["reference_matches"] = True

            with phase("snapshot"):
                watch.reserve_disk(active_db.stat().st_size)
                with closing(readonly(active_db)) as db, closing(sqlite3.connect(snapshot)) as copy:
                    db.backup(copy)
                metadata = checkpoint_metadata(snapshot)

            def validate_upload(manifest):
                with phase("restore_published"):
                    snapshot.unlink()  # La copia remota ya existe y la base activa sigue disponible.
                    watch.reserve_disk(manifest["bytes"])
                    downloaded = work / "restore.sqlite3"
                    target._transfer("download", manifest["database"], downloaded)
                    target._validate_file(downloaded, manifest)
                    with closing(readonly(downloaded)) as db:
                        if (workflow.get_meta(db, "phase"), workflow.get_meta(db, "verified_checked"),
                                workflow.get_meta(db, "verified_last")) != (final_phase, count, last):
                            raise ValueError("El snapshot remoto no conserva el último lote confirmado")
                    downloaded.unlink()
                    report["restored_checkpoint_verified"] = True
                if args.export:
                    with phase("upload_exports"):
                        for name in ("grupos.csv", "miembros.csv", "acciones_propuestas.csv", "auditoria_resumen.json"):
                            target._transfer("upload", f"{args.run_prefix}/{name}", exports / name)
                            if target.stat_file(f"{args.run_prefix}/{name}")["size"] != report["exports"][name]["bytes"]:
                                raise ValueError(f"Salida remota incompleta: {name}")
                report["resources"] = watch.check_budgets()

            with phase("publish_checkpoint"):
                report["resources"] = watch.check_budgets()
                published = target.publish(snapshot, metadata, validate_upload=validate_upload,
                                           expected_current_sha=args.source_sha256 if args.official else None)
                report["published_checkpoint"] = published
            report["resources"] = watch.check_budgets()

        if not args.export and count > before:
            verify_seconds = report["timings"]["verify"]
            rate = (count - before) / verify_seconds
            # El intervalo de publicación incluye su validación, por lo que se cuenta una sola vez.
            overhead = sum(report["timings"][name] for name in (
                "restore_source", "download_and_validate_input", "snapshot", "publish_checkpoint"))
            remaining = args.total_candidates - (count if args.official else before)
            chunks = math.ceil(remaining / (rate * 3600))
            report.update(pairs_per_second=rate, remaining_candidates=remaining,
                          estimated_remaining_days=(remaining / rate + chunks * overhead) / 86400)
            if not args.official:
                report["ready_for_official"] = (report.get("reference_matches", False)
                                                 and report["stop_reason"] == "time_limit"
                                                 and report["estimated_remaining_days"] < BASELINE_DAYS)
        report.update(status="completed" if not args.official or final_phase == "exported" else "paused",
                      finished_at_utc=utc_now())
        progress(report["status"])
        if args.official:
            target._transfer("upload", f"{args.run_prefix}/run.json", output / "result.json")
        return report
    except Exception as error:
        if watch is not None:
            try:
                report["resources"] = watch.report()
            except (RuntimeError, OSError):
                pass
        report.update(status="failed", error=str(error), finished_at_utc=utc_now())
        progress("failed", error=str(error))
        raise


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("bucket-id", "checkpoint-prefix", "run-prefix", "diagnostics-prefix", "input-remote"):
        parser.add_argument("--" + name, required=True)
    for name in ("source-sha256", "input-sha256", "reference-sha256"):
        parser.add_argument("--" + name, type=checked_sha256, required=name != "reference-sha256")
    parser.add_argument("--reference-manifest")
    parser.add_argument("--campaign-prefix", help="Metadatos del artefacto autorizado de campaña")
    parser.add_argument("--official", action="store_true")
    parser.add_argument("--export", action="store_true")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--verification-seconds", type=int, default=600)
    parser.add_argument("--worker-seconds", type=int, default=2400)
    parser.add_argument("--total-candidates", type=int, default=TOTAL_CANDIDATES)
    args = parser.parse_args(argv)
    args.batch_size = 1000
    args.output_dir = args.output_dir.resolve()
    args.diagnostics_prefix = diagnostic_prefix(args.diagnostics_prefix)
    root, separator, run_id = args.checkpoint_prefix.rpartition("/checkpoints/")
    if (not separator or not run_id or "/" in run_id or args.run_prefix != f"{root}/runs/{run_id}"
            or args.diagnostics_prefix.rpartition("/")[0] != f"{args.run_prefix}/diagnosticos"):
        parser.error("El destino diagnóstico debe estar separado del checkpoint oficial de ese run")
    if (args.export and not args.official) or args.verification_seconds < 1 or args.worker_seconds <= args.verification_seconds:
        parser.error("Modo o duración incompatible con el tramo")
    if ((not args.official and not (args.reference_manifest and args.reference_sha256))
            or (args.official and (args.reference_manifest or args.reference_sha256))):
        parser.error("El benchmark requiere un manifiesto y hash de referencia")
    work = args.output_dir / "work"
    for env, subdir in (("TMPDIR", "tmp"), ("HF_HOME", "hub-cache"), ("HF_XET_CACHE", "xet-cache")):
        path = work / subdir
        path.mkdir(parents=True, exist_ok=True)
        os.environ[env] = str(path)
    os.environ.update(HF_XET_HIGH_PERFORMANCE="0", HF_XET_SHARD_CACHE_SIZE_LIMIT="250mb",
                      HF_XET_FIXED_DOWNLOAD_CONCURRENCY="8", HF_XET_FIXED_UPLOAD_CONCURRENCY="4",
                      HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_SIZE="512mb",
                      HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_LIMIT="1gb")
    if args.worker:
        run(args)
        return 0
    return monitor([sys.executable, "-u", str(Path(__file__).resolve()), *argv, "--worker"],
                   args.output_dir, args.worker_seconds, bucket_id=args.bucket_id,
                   prefix=args.diagnostics_prefix, probe_only=False)


if __name__ == "__main__":
    raise SystemExit(main())

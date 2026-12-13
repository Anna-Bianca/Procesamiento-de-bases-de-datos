from __future__ import annotations

from contextlib import closing, nullcontext
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace


ROOT = Path(__file__).resolve().parents[1]
STEP = ROOT / "Procesamiento" / "4 - Dedup interna"
sys.path.insert(0, str(STEP))


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


workflow = load_module("dedup_step4_cloud_tests", STEP / "4_Dedup_interna.py")
hf_runner = load_module("dedup_hf_tests", STEP / "hf" / "dedup_hf.py")
benchmark = load_module("dedup_benchmark_tests", STEP / "hf" / "benchmark_resume.py")
bounded = load_module("dedup_bounded_tests", STEP / "hf" / "bounded_resume.py")
from checkpoint_store import RemoteCheckpointStore, checkpoint_metadata
import checkpoint_store


class LocalBucketStore(RemoteCheckpointStore):
    def __init__(self, bucket_root: Path, scratch_dir: Path):
        super().__init__("test/bucket", "checkpoints/pilot", scratch_dir, 30)
        self.bucket_root = bucket_root
        self.fail_operation = None
        self.fail_suffix = None

    def _transfer(self, operation, remote, local=None):
        if operation == self.fail_operation and remote.endswith(self.fail_suffix or ""):
            raise TimeoutError("transferencia simulada interrumpida")
        target = self.bucket_root / remote
        if operation == "upload":
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(local, target)
        elif operation == "download":
            if not target.exists():
                raise FileNotFoundError(target)
            local.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(target, local)
        elif operation == "stat":
            if not target.exists():
                raise FileNotFoundError(target)
            return {"path": remote, "size": target.stat().st_size}
        elif operation == "list":
            return [{"path": item.relative_to(self.bucket_root).as_posix(),
                     "size": item.stat().st_size}
                    for item in self.bucket_root.rglob("*")
                    if item.is_file() and item.relative_to(self.bucket_root).as_posix().startswith(remote)]
        elif operation == "delete":
            target.unlink()


def record(number: int) -> dict:
    text = " ".join(f"palabra{index}" for index in range(120))
    return {
        "id": f"registro-{number}",
        "texto": text,
        "base_de_datos_origen": "CoWeSe" if number == 1 else "MMedC",
        "procesamiento": ["Paso 3: Eliminacion de ruido"],
    }


def write_input(path: Path) -> None:
    path.write_text(
        "".join(json.dumps(record(number), ensure_ascii=False) + "\n" for number in (1, 2)),
        encoding="utf-8",
    )


class DedupCloudTests(unittest.TestCase):
    def test_bounded_resource_gate_uses_kernel_peak_even_after_ram_drops(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work = root / "work"
            group = root / "cgroup"
            work.mkdir()
            group.mkdir()
            (work / "file").write_bytes(b"x" * 4096)
            (group / "memory.current").write_text("1000000")
            (group / "memory.peak").write_text("28000000001")
            (group / "memory.stat").write_text("anon 900000\nfile 100000\n")
            with bounded.ResourceWatch(work, group=group) as watch:
                self.assertFalse(watch.near_limit())
                self.assertGreaterEqual(watch.report()["disk_peak_bytes"], 4096)
                with self.assertRaisesRegex(RuntimeError, "Presupuesto excedido"):
                    watch.check_budgets()

    def test_bounded_resume_releases_input_then_validates_upload_before_updating_pointer(self):
        class TestWatch:
            def __init__(self, _output):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                pass

            def measure(self, _phase):
                return nullcontext()

            def reserve_disk(self, _size):
                pass

            def near_limit(self):
                return False

            def check_budgets(self):
                return self.report()

            def report(self):
                return {"disk_peak_bytes": 1000, "memory_peak_bytes": 1000}

        for fail_restore in (False, True):
            with self.subTest(fail_restore=fail_restore), tempfile.TemporaryDirectory() as directory, \
                    patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                root = Path(directory)
                bucket = root / "bucket"
                output = root / "output"
                input_path = bucket / "inputs" / "sin_ruido.jsonl"
                input_path.parent.mkdir(parents=True)
                write_input(input_path)
                seed = root / "seed.sqlite3"
                with closing(workflow.connect(seed)) as db:
                    workflow.put_meta(db, "input_identity", workflow.quick_identity(input_path))
                    workflow.put_meta(db, "limit", 0)
                    workflow.put_meta(db, "max_bucket", 64)
                    heartbeat = workflow.AuditHeartbeat(0)
                    workflow.index_records(db, input_path, 100, 0, 0, heartbeat)
                    workflow.candidate_pairs(db, 64, 0, heartbeat)

                pointer = bucket / "checkpoints/pilot/latest.json"

                class Store(LocalBucketStore):
                    def __init__(self, _bucket, prefix, scratch, _timeout):
                        super().__init__(bucket, scratch)
                        self.prefix = prefix

                    def _transfer(self, operation, remote, local=None):
                        if operation == "upload" and local.name == "snapshot.sqlite3":
                            self_outer.assertFalse((output / "work/input.jsonl").exists())
                        if operation == "download" and local.name == "restore.sqlite3":
                            self_outer.assertEqual(json.loads(pointer.read_text())["sha256"], initial["sha256"])
                            self_outer.assertFalse((output / "work/snapshot.sqlite3").exists())
                            if fail_restore:
                                raise TimeoutError("restauración de prueba interrumpida")
                        return super()._transfer(operation, remote, local)

                self_outer = self
                initial_store = Store("test/bucket", "checkpoints/pilot", root / "seed-meta", 30)
                initial = initial_store.publish(seed, checkpoint_metadata(seed))
                args = SimpleNamespace(output_dir=output, bucket_id="test/bucket",
                                       checkpoint_prefix=initial_store.prefix, diagnostics_prefix="runs/pilot/diagnosticos/x",
                                       run_prefix="runs/pilot", source_sha256=initial["sha256"], official=True, export=False,
                                       input_remote="inputs/sin_ruido.jsonl", input_sha256=checkpoint_store.sha256_file(input_path),
                                       reference_manifest=None, total_candidates=1, verification_seconds=5, batch_size=1000)
                if fail_restore:
                    with self.assertRaisesRegex(TimeoutError, "interrumpida"):
                        bounded.run(args, store_factory=Store, watch_factory=TestWatch)
                    self.assertEqual(json.loads(pointer.read_text()), initial)
                else:
                    result = bounded.run(args, store_factory=Store, watch_factory=TestWatch)
                    self.assertTrue(result["restored_checkpoint_verified"])
                    self.assertEqual(result["checkpoint_phase"], "verified")
                    self.assertEqual(result["pairs_checked"], 1)
                    self.assertEqual(result["published_checkpoint"], json.loads(pointer.read_text()))

    def test_bounded_chunks_and_export_use_real_sqlite_and_preserve_initial_snapshot(self):
        class Watch:
            def __init__(self, _directory):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                pass

            def measure(self, _phase):
                return nullcontext()

            def reserve_disk(self, _size):
                pass

            def near_limit(self):
                return False

            def report(self):
                return {"disk_peak_bytes": 1000, "memory_peak_bytes": 1000}

            check_budgets = report

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
            root = Path(directory)
            bucket = root / "bucket"
            input_path = bucket / "inputs/sin_ruido.jsonl"
            input_path.parent.mkdir(parents=True)
            input_path.write_text("".join(json.dumps(record(n)) + "\n" for n in range(1, 7)), encoding="utf-8")
            seed = root / "seed.sqlite3"
            with closing(workflow.connect(seed)) as db:
                workflow.put_meta(db, "input_identity", workflow.quick_identity(input_path))
                workflow.put_meta(db, "limit", 0)
                workflow.put_meta(db, "max_bucket", 64)
                heartbeat = workflow.AuditHeartbeat(0)
                workflow.index_records(db, input_path, 100, 0, 0, heartbeat)
                workflow.candidate_pairs(db, 64, 0, heartbeat)
                total = db.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]

            class Store(LocalBucketStore):
                def __init__(self, _bucket_id, prefix, scratch, _timeout):
                    super().__init__(bucket, scratch)
                    self.prefix = prefix

            initial_store = Store("test/bucket", "checkpoints/pilot", root / "initial-meta", 30)
            initial = initial_store.publish(seed, checkpoint_metadata(seed))
            current = initial
            real_get = workflow.RecordReader.get
            for index, export in enumerate((False, False, False, True)):
                clock = [0.0]

                def slow_get(reader, number):
                    clock[0] += 0.6
                    return real_get(reader, number)

                fake_time = SimpleNamespace(monotonic=lambda: clock[0])
                args = SimpleNamespace(output_dir=root / f"chunk-{index}", bucket_id="test/bucket",
                                       checkpoint_prefix="checkpoints/pilot", run_prefix="runs/pilot",
                                       diagnostics_prefix=f"runs/pilot/diagnosticos/chunk-{index}",
                                       source_sha256=current["sha256"], official=True, export=export,
                                       input_remote="inputs/sin_ruido.jsonl",
                                       input_sha256=checkpoint_store.sha256_file(input_path), reference_manifest=None,
                                       total_candidates=total, verification_seconds=100 if index >= 2 else 1,
                                       batch_size=1000)
                with patch.object(bounded, "load_workflow", return_value=workflow), \
                        patch.object(bounded, "BOOTSTRAP_SHA", initial["sha256"]), \
                        patch.object(workflow, "time", fake_time), patch.object(workflow.RecordReader, "get", slow_get):
                    result = bounded.run(args, store_factory=Store, watch_factory=Watch)
                previous = current
                current = result["published_checkpoint"]
                self.assertTrue(result["restored_checkpoint_verified"])
                self.assertTrue((bucket / initial["database"]).exists())
                if previous != initial:
                    self.assertFalse((bucket / previous["database"]).exists())
                self.assertFalse((args.output_dir / "work/input.jsonl").exists())
                if index < 2:
                    self.assertEqual(current["verified_checked"], index + 1)
                    self.assertEqual(current["phase"], "candidates")
                elif index == 2:
                    self.assertEqual(current["phase"], "verified")
                else:
                    self.assertEqual(current["phase"], "exported")
                    self.assertTrue(result["exports_validated"])
                    self.assertEqual(result["exports"]["grupos.csv"]["rows"], 1)
                    for name, metadata in result["exports"].items():
                        self.assertEqual(checkpoint_store.sha256_file(bucket / "runs/pilot" / name), metadata["sha256"])

    def test_legacy_local_audit_is_rejected_before_checkpoint_access(self):
        store = unittest.mock.Mock()
        with self.assertRaises(SystemExit), patch.object(hf_runner, "RemoteCheckpointStore", store):
            hf_runner.run([
                "--input-file", "missing.jsonl", "--output-dir", "missing-output",
                "--checkpoint-dir", "missing-checkpoint", "--bucket-id", "test/bucket",
                "--checkpoint-prefix", "checkpoints/pilot", "--resume",
                "--local-input-sha256", "a" * 64,
            ])
        store.assert_not_called()

    def test_benchmark_publishes_exact_progress_in_separate_prefix(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
            root = Path(directory)
            input_path = root / "input.jsonl"
            input_path.write_text("".join(json.dumps(record(n)) + "\n" for n in range(1, 7)), encoding="utf-8")
            source_state = root / "seed.sqlite3"
            with closing(workflow.connect(source_state)) as db:
                workflow.put_meta(db, "input_identity", workflow.quick_identity(input_path))
                workflow.put_meta(db, "limit", 0)
                workflow.put_meta(db, "max_bucket", 64)
                heartbeat = workflow.AuditHeartbeat(0)
                workflow.index_records(db, input_path, 100, 0, 0, heartbeat)
                workflow.candidate_pairs(db, 64, 0, heartbeat)
                workflow.verify_pairs(db, input_path, 100, 0, heartbeat, max_pairs=1)

            class TestStore(LocalBucketStore):
                def __init__(self, _bucket, prefix, scratch_dir, _timeout):
                    super().__init__(root / "bucket", scratch_dir)
                    self.prefix = prefix

            source = TestStore("test/bucket", "step/checkpoints/completo-v1", root / "seed-meta", 30)
            seed = source.publish(source_state, checkpoint_metadata(source_state))
            canonical = root / "bucket" / source.prefix
            before = {p: p.read_bytes() for p in canonical.rglob("*") if p.is_file()}
            for mode in ("mounted", "timeout", "local"):
                with self.subTest(mode=mode):
                    bounded_by_time = mode == "timeout"
                    output = root / f"benchmark-{mode}"
                    output.mkdir()
                    args = SimpleNamespace(output_dir=output, bucket_id="test/bucket",
                                           checkpoint_prefix=source.prefix, source_manifest=seed["manifest"],
                                           source_sha256=seed["sha256"], input_file=input_path,
                                           local_input_sha256=checkpoint_store.sha256_file(input_path) if mode == "local" else None,
                                           diagnostics_prefix=f"step/runs/completo-v1/diagnosticos/{output.name}",
                                           max_pairs=3, batch_size=2, verify_seconds=1 if bounded_by_time else 1200)
                    clock = [0.0]
                    get_record = workflow.RecordReader.get

                    def measured_get(reader, record_no):
                        clock[0] += 0.6
                        return get_record(reader, record_no)

                    with patch.object(benchmark, "load_workflow", return_value=workflow):
                        if bounded_by_time:
                            with patch.object(workflow, "time", SimpleNamespace(monotonic=lambda: clock[0],
                                                                               strftime=workflow.time.strftime,
                                                                               gmtime=workflow.time.gmtime)), \
                                    patch.object(workflow.RecordReader, "get", measured_get):
                                result = benchmark.run(args, store_factory=TestStore)
                        else:
                            result = benchmark.run(args, store_factory=TestStore)

                    expected = 1 if bounded_by_time else 3
                    self.assertEqual(result["status"], "partial" if bounded_by_time else "completed")
                    self.assertEqual(result["stop_reason"], "time_limit" if bounded_by_time else "pair_limit")
                    self.assertEqual(result["verified_before"], 1)
                    self.assertEqual(result["candidate_pairs"], 15)
                    self.assertEqual(result["pairs_checked"], expected)
                    self.assertEqual(result["verified_after"], 1 + expected)
                    self.assertEqual([batch["pairs"] for batch in result["batches"]], [1] if bounded_by_time else [2, 1])
                    self.assertEqual(result["last_pair_after"], [1, 2 + expected])
                    self.assertTrue(result["restored_checkpoint_verified"])
                    self.assertTrue(result["published_checkpoint"]["database"].startswith(args.diagnostics_prefix + "/"))
                    if mode == "local":
                        self.assertEqual(result["input_mode"], "local_copy")
                        self.assertEqual(result["input_staging"]["bytes"], input_path.stat().st_size)
                        self.assertEqual(result["input_staging"]["sha256"], args.local_input_sha256)
                        self.assertFalse((output / "input-local.jsonl").exists())
                    with closing(workflow.connect(output / "restored" / "dedup_estado.sqlite3")) as db:
                        self.assertEqual(db.execute("SELECT COUNT(*) FROM verified").fetchone()[0], 1 + expected)
                        workflow.verify_pairs(db, input_path, 2, 0, heartbeat)
                        self.assertEqual(workflow.get_meta(db, "verified_checked"), 15)
                        self.assertEqual(db.execute("SELECT COUNT(*) FROM verified").fetchone()[0], 15)
            self.assertEqual({p: p.read_bytes() for p in canonical.rglob("*") if p.is_file()}, before)

    def test_benchmark_rejects_input_copy_with_wrong_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.jsonl"
            target = root / "local.jsonl"
            write_input(source)
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                benchmark.stage_input(source, target, "0" * 64, lambda *a, **kw: None)
            self.assertFalse(target.exists())
            self.assertFalse(target.with_suffix(".partial").exists())

    def test_repository_root_supports_flat_hf_mount(self):
        mounted = PurePosixPath("/app/4_Dedup_interna.py")
        local = PurePosixPath("/repo/Procesamiento/4 - Dedup interna/4_Dedup_interna.py")
        self.assertEqual(workflow.repository_root(mounted), PurePosixPath("/app"))
        self.assertEqual(workflow.repository_root(local), PurePosixPath("/repo"))
    def test_resume_accepts_same_input_from_a_different_path(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = root / "entrada-windows.jsonl"
            second = root / "entrada-linux.jsonl"
            output = root / "output"
            state = root / "state"
            write_input(first)
            args = [
                "--mode", "audit", "--output-dir", str(output),
                "--state-dir", str(state), "--max-records", "2",
                "--progress-every", "0", "--heartbeat-seconds", "0",
            ]
            self.assertEqual(workflow.main([*args, "--input-file", str(first)]), 0)
            first.rename(second)
            self.assertEqual(
                workflow.main([*args, "--input-file", str(second), "--resume"]),
                0,
            )
            with closing(sqlite3.connect(state / "dedup_estado.sqlite3")) as connection:
                metadata = dict(connection.execute("SELECT key,value FROM meta"))
            identity = json.loads(metadata["input_identity"])
            self.assertEqual(identity["version"], 2)
            self.assertNotIn("mtime_ns", identity)
            self.assertEqual(json.loads(metadata["input_path"]), str(second.resolve()))

    def test_hf_runner_restores_a_consistent_remote_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            input_path = root / "input.jsonl"
            output = root / "bucket" / "runs" / "pilot"
            checkpoints = root / "bucket" / "checkpoints" / "pilot"
            scratch = root / "scratch"
            store = LocalBucketStore(root / "bucket", root / "metadata")
            write_input(input_path)
            args = [
                "--input-file", str(input_path),
                "--output-dir", str(output),
                "--checkpoint-dir", str(checkpoints),
                "--bucket-id", "test/bucket",
                "--checkpoint-prefix", "checkpoints/pilot",
                "--scratch-dir", str(scratch),
                "--max-records", "2",
                "--batch-size", "1",
                "--progress-every", "0",
                "--heartbeat-seconds", "0",
                "--checkpoint-seconds", "3600",
                "--resume",
            ]
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                self.assertEqual(hf_runner.run(args, checkpoint_store=store), 0)
            pointer = json.loads((checkpoints / "latest.json").read_text(encoding="utf-8"))
            latest = root / "bucket" / pointer["database"]
            self.assertTrue(latest.is_file())
            self.assertTrue((checkpoints / "latest.json").is_file())
            self.assertEqual(checkpoint_metadata(latest)["sha256"], pointer["sha256"])
            with closing(sqlite3.connect(latest)) as connection:
                self.assertEqual(connection.execute("PRAGMA quick_check").fetchone()[0], "ok")
                phase = json.loads(connection.execute(
                    "SELECT value FROM meta WHERE key='phase'"
                ).fetchone()[0])
            self.assertEqual(phase, "exported")

            shutil.rmtree(scratch)
            resumed_store = LocalBucketStore(root / "bucket", root / "metadata-resume")
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                self.assertEqual(hf_runner.run(args, checkpoint_store=resumed_store), 0)
            self.assertTrue((scratch / "state" / "dedup_estado.sqlite3").is_file())
            status = json.loads((output / "run.json").read_text(encoding="utf-8"))
            self.assertEqual(status["status"], "completed")

    def test_failed_blob_upload_preserves_previous_pointer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / "source.sqlite3"
            with closing(sqlite3.connect(db)) as connection:
                connection.execute("CREATE TABLE meta (key TEXT, value TEXT)")
                connection.execute("CREATE TABLE records (record_no INTEGER)")
                connection.execute("INSERT INTO meta VALUES ('indexed_count', '0')")
                connection.commit()
            store = LocalBucketStore(root / "bucket", root / "scratch")
            metadata = checkpoint_metadata(db)
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                first = store.publish(db, metadata)
                store.fail_operation, store.fail_suffix = "upload", ".sqlite3"
                with self.assertRaisesRegex(TimeoutError, "interrumpida"):
                    store.publish(db, metadata)
            pointer = json.loads((root / "bucket" / "checkpoints/pilot/latest.json").read_text())
            self.assertEqual(pointer, first)

    def test_network_transfer_has_a_hard_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            store = RemoteCheckpointStore("test/bucket", "checkpoints/pilot", Path(directory), 1)
            with patch.object(checkpoint_store.subprocess, "run",
                              side_effect=subprocess.TimeoutExpired(["python"], 1)):
                with self.assertRaisesRegex(TimeoutError, "excedió 1 s"):
                    store._transfer("upload", "checkpoints/pilot/test.sqlite3", Path(directory) / "test.sqlite3")

    def test_failed_manifest_upload_preserves_previous_pointer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / "source.sqlite3"
            with closing(sqlite3.connect(db)) as connection:
                connection.execute("CREATE TABLE meta (key TEXT, value TEXT)")
                connection.execute("CREATE TABLE records (record_no INTEGER)")
                connection.execute("INSERT INTO meta VALUES ('indexed_count', '0')")
                connection.commit()
            store = LocalBucketStore(root / "bucket", root / "scratch")
            metadata = checkpoint_metadata(db)
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                first = store.publish(db, metadata)
                store.fail_operation, store.fail_suffix = "upload", ".json"
                with self.assertRaisesRegex(TimeoutError, "interrumpida"):
                    store.publish(db, metadata)
            pointer = json.loads((root / "bucket" / "checkpoints/pilot/latest.json").read_text())
            self.assertEqual(pointer, first)

    def test_failed_pointer_upload_preserves_previous_pointer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / "source.sqlite3"
            with closing(sqlite3.connect(db)) as connection:
                connection.execute("CREATE TABLE meta (key TEXT, value TEXT)")
                connection.execute("CREATE TABLE records (record_no INTEGER)")
                connection.execute("INSERT INTO meta VALUES ('indexed_count', '0')")
                connection.commit()
            store = LocalBucketStore(root / "bucket", root / "scratch")
            metadata = checkpoint_metadata(db)
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                first = store.publish(db, metadata)
                store.fail_operation, store.fail_suffix = "upload", "latest.json"
                with self.assertRaisesRegex(TimeoutError, "interrumpida"):
                    store.publish(db, metadata)
            pointer = json.loads((root / "bucket" / "checkpoints/pilot/latest.json").read_text())
            self.assertEqual(pointer, first)

    def test_restore_rejects_corrupt_blob(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            input_path = root / "input.jsonl"
            write_input(input_path)
            output = root / "bucket" / "runs" / "pilot"
            store = LocalBucketStore(root / "bucket", root / "scratch")
            args = ["--input-file", str(input_path), "--output-dir", str(output),
                    "--checkpoint-dir", str(root / "bucket" / "checkpoints" / "pilot"),
                    "--bucket-id", "test/bucket", "--checkpoint-prefix", "checkpoints/pilot",
                    "--scratch-dir", str(root / "work"), "--max-records", "2",
                    "--progress-every", "0", "--heartbeat-seconds", "0", "--resume"]
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                self.assertEqual(hf_runner.run(args, checkpoint_store=store), 0)
            shutil.rmtree(root / "work")
            pointer = json.loads((root / "bucket" / "checkpoints/pilot/latest.json").read_text())
            blob = root / "bucket" / pointer["database"]
            blob.write_bytes(b"corrupto")
            with self.assertRaisesRegex(RuntimeError, "no hay checkpoint válido"):
                hf_runner.run(args, checkpoint_store=LocalBucketStore(root / "bucket", root / "other"))

    def test_restore_rejects_same_size_wrong_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / "source.sqlite3"
            with closing(sqlite3.connect(db)) as connection:
                connection.execute("CREATE TABLE meta (key TEXT, value TEXT)")
                connection.execute("CREATE TABLE records (record_no INTEGER)")
                connection.execute("INSERT INTO meta VALUES ('indexed_count', '0')")
                connection.commit()
            store = LocalBucketStore(root / "bucket", root / "scratch")
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                manifest = store.publish(db, checkpoint_metadata(db))
            blob = root / "bucket" / manifest["database"]
            with blob.open("r+b") as stream:
                stream.seek(100)
                original = stream.read(1)
                stream.seek(100)
                stream.write(bytes([original[0] ^ 1]))
            self.assertEqual(blob.stat().st_size, manifest["bytes"])
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                store._validate_file(blob, manifest)

    def test_restore_uses_immutable_manifest_when_pointer_is_corrupt(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / "source.sqlite3"
            with closing(sqlite3.connect(db)) as connection:
                connection.execute("CREATE TABLE meta (key TEXT, value TEXT)")
                connection.execute("CREATE TABLE records (record_no INTEGER)")
                connection.execute("INSERT INTO meta VALUES ('indexed_count', '0')")
                connection.commit()
            store = LocalBucketStore(root / "bucket", root / "scratch")
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                store.publish(db, checkpoint_metadata(db))
            (root / "bucket" / "checkpoints/pilot/latest.json").write_text("{broken")
            recovered = LocalBucketStore(root / "bucket", root / "other")
            manifest = recovered.restore(root / "state")
            self.assertEqual(manifest["indexed_count"], 0)
            self.assertTrue((root / "state/dedup_estado.sqlite3").exists())

    def test_resume_rejects_incompatible_input(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            input_path = root / "input.jsonl"
            write_input(input_path)
            output = root / "bucket" / "runs" / "pilot"
            args = ["--input-file", str(input_path), "--output-dir", str(output),
                    "--checkpoint-dir", str(root / "bucket" / "checkpoints" / "pilot"),
                    "--bucket-id", "test/bucket", "--checkpoint-prefix", "checkpoints/pilot",
                    "--scratch-dir", str(root / "work"), "--max-records", "2",
                    "--progress-every", "0", "--heartbeat-seconds", "0", "--resume"]
            with patch.dict(os.environ, {"HF_TOKEN": "test-token"}):
                self.assertEqual(hf_runner.run(
                    args, checkpoint_store=LocalBucketStore(root / "bucket", root / "scratch")), 0)
            shutil.rmtree(root / "work")
            input_path.write_text(input_path.read_text(encoding="utf-8").replace("palabra", "termino"),
                                  encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "incompatible"):
                hf_runner.run(args, checkpoint_store=LocalBucketStore(root / "bucket", root / "other"))


if __name__ == "__main__":
    unittest.main()

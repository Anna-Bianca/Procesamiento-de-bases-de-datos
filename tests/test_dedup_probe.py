from __future__ import annotations

from contextlib import closing
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
STEP = ROOT / "Procesamiento" / "4 - Dedup interna"
sys.path.insert(0, str(STEP / "hf"))
sys.path.insert(0, str(STEP))
from job_monitor import diagnostic_prefix, monitor
import diagnose_resume

spec = importlib.util.spec_from_file_location("dedup_probe_tests_workflow", STEP / "4_Dedup_interna.py")
workflow = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = workflow
spec.loader.exec_module(workflow)


class DedupProbeTests(unittest.TestCase):
    def fixture(self, root):
        source = root / "input.jsonl"
        text = " ".join(f"palabra{i}" for i in range(120))
        source.write_text("".join(json.dumps({"id": str(i), "texto": text,
                          "base_de_datos_origen": "MMedC", "procesamiento": []}) + "\n"
                          for i in range(3)), encoding="utf-8")
        state = root / "state"
        workflow.main(["--mode", "audit", "--input-file", str(source),
                       "--output-dir", str(state), "--heartbeat-seconds", "0", "--progress-every", "0"])
        db_path = state / "dedup_estado.sqlite3"
        with closing(sqlite3.connect(db_path)) as db:
            db.execute("DELETE FROM verified")
            db.execute("DELETE FROM groups")
            for key, value in (("phase", "candidates"), ("verified_last", [0, 0]), ("verified_checked", 0)):
                db.execute("INSERT OR REPLACE INTO meta VALUES (?,?)", (key, json.dumps(value)))
            db.commit()
        manifest = root / "manifest.json"
        digest = hashlib.sha256(db_path.read_bytes()).hexdigest()
        manifest.write_text(json.dumps({"snapshot_version": 2, "bytes": db_path.stat().st_size,
                                       "sha256": digest, "indexed_count": 3}), encoding="utf-8")
        return source, db_path, manifest, digest

    def test_probe_validates_and_continues_sample_without_changing_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, db_path, manifest, digest = self.fixture(root)
            output = root / "probe"
            self.assertEqual(diagnose_resume.main([
                "--checkpoint-file", str(db_path), "--manifest", str(manifest),
                "--input-file", str(source), "--output-dir", str(output),
                "--sample-pairs", "1", "--max-seconds", "30"]), 0)
            result = json.loads((output / "result.json").read_text(encoding="utf-8"))
            self.assertEqual(result["quick_check"], "ok")
            self.assertEqual(result["pending_candidates"], 3)
            self.assertEqual(result["sample"][0]["relation"], "exacto")
            self.assertEqual(len(result["sample"]), 1)
            self.assertEqual(result["meta"]["verified_checked"], 0)
            self.assertEqual(hashlib.sha256(db_path.read_bytes()).hexdigest(), digest)
            self.assertEqual(json.loads((output / "run.json").read_text())["status"], "completed")
            self.assertIn("sample_verification", (output / "probe.log").read_text(encoding="utf-8"))

    def test_wrong_hash_stops_before_sqlite_or_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, db_path, manifest, digest = self.fixture(root)
            value = json.loads(manifest.read_text())
            value["sha256"] = "0" * 64
            manifest.write_text(json.dumps(value))
            output = root / "probe"
            code = diagnose_resume.main(["--checkpoint-file", str(db_path), "--manifest", str(manifest),
                                         "--input-file", str(source), "--output-dir", str(output)])
            self.assertEqual(code, 1)
            result = json.loads((output / "result.json").read_text(encoding="utf-8"))
            self.assertEqual(result["status"], "failed")
            self.assertIn("SHA-256", result["error"])
            self.assertNotIn("sample", result)
            self.assertEqual(hashlib.sha256(db_path.read_bytes()).hexdigest(), digest)

    def test_inconsistent_record_counter_stops_before_sample(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, db_path, manifest, _ = self.fixture(root)
            with closing(sqlite3.connect(db_path)) as db:
                db.execute("UPDATE meta SET value='4' WHERE key='indexed_count'")
                db.commit()
            value = json.loads(manifest.read_text())
            value.update(indexed_count=4, sha256=hashlib.sha256(db_path.read_bytes()).hexdigest())
            manifest.write_text(json.dumps(value))
            output = root / "probe"
            self.assertEqual(diagnose_resume.main([
                "--checkpoint-file", str(db_path), "--manifest", str(manifest),
                "--input-file", str(source), "--output-dir", str(output)]), 1)
            result = json.loads((output / "result.json").read_text(encoding="utf-8"))
            self.assertIn("contador de registros", result["error"])
            self.assertNotIn("sample", result)

    def test_remote_probe_only_downloads_source_checkpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, db_path, manifest, digest = self.fixture(root)
            value = json.loads(manifest.read_text())
            value["database"] = "checkpoints/full/snapshots/source.sqlite3"
            manifest.write_text(json.dumps(value))
            output = root / "probe"
            output.mkdir()
            args = diagnose_resume.parse_args([
                "--checkpoint-prefix", "checkpoints/full", "--bucket-id", "test/bucket",
                "--diagnostics-prefix", "runs/full/diagnosticos/test",
                "--input-file", str(source), "--output-dir", str(output), "--sample-pairs", "1"])

            def transfer(store, operation, remote, local=None):
                self.assertEqual(operation, "download")
                original = manifest if remote.endswith("latest.json") else db_path
                local.write_bytes(original.read_bytes())

            with patch("checkpoint_store.RemoteCheckpointStore._transfer", transfer):
                result = diagnose_resume.inspect(args)
            self.assertEqual(result["status"], "completed")
            self.assertEqual(hashlib.sha256(db_path.read_bytes()).hexdigest(), digest)

    def test_monitor_preserves_logs_and_marks_hard_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            command = [sys.executable, "-u", "-c", "import time; print('worker started',flush=True); time.sleep(30)"]
            self.assertEqual(monitor(command, output, 1), 124)
            self.assertEqual(json.loads((output / "run.json").read_text())["status"], "timed_out")
            self.assertIn("worker started", (output / "probe.log").read_text(encoding="utf-8"))

    def test_remote_artifacts_use_stable_copies_and_separate_prefix(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            saved = {}

            def transfer(operation, remote, local):
                self.assertEqual(operation, "upload")
                self.assertIn("/diagnosticos/test/", remote)
                self.assertNotEqual(local.parent, output)
                saved[remote] = local.read_text(encoding="utf-8")

            self.assertEqual(monitor([sys.executable, "-c", "print('saved log')"], output, 30,
                                     bucket_id="test/bucket", prefix="runs/full/diagnosticos/test",
                                     transfer=transfer), 0)
            self.assertIn("saved log", saved["runs/full/diagnosticos/test/probe.log"])
            self.assertEqual(json.loads(saved["runs/full/diagnosticos/test/run.json"])["status"], "completed")

    def test_logs_are_uploaded_while_worker_is_still_running(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            running_log_uploaded = []
            current_log = ""

            def transfer(operation, remote, local):
                nonlocal current_log
                content = local.read_text(encoding="utf-8")
                if remote.endswith("probe.log"):
                    current_log = content
                elif remote.endswith("run.json") and json.loads(content)["worker_running"]:
                    running_log_uploaded.append(current_log)

            command = [sys.executable, "-u", "-c", "import time; print('live output',flush=True); time.sleep(1)"]
            self.assertEqual(monitor(command, output, 30, bucket_id="test/bucket",
                                     prefix="runs/full/diagnosticos/test", upload_seconds=0.2,
                                     transfer=transfer), 0)
            self.assertTrue(any("live output" in log for log in running_log_uploaded))

    def test_no_worker_is_started_when_initial_telemetry_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("job_monitor.subprocess.Popen") as popen:
                def fail(*args):
                    raise TimeoutError("offline")
                self.assertEqual(monitor(["unused"], Path(directory), 30,
                                         bucket_id="test/bucket", prefix="runs/full/diagnosticos/test",
                                         transfer=fail), 1)
                popen.assert_not_called()

    def test_worker_errors_and_stderr_are_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            command = [sys.executable, "-c", "import sys; print('failed detail',file=sys.stderr); sys.exit(3)"]
            self.assertEqual(monitor(command, output, 30), 3)
            self.assertEqual(json.loads((output / "run.json").read_text())["status"], "failed")
            self.assertIn("failed detail", (output / "probe.log").read_text(encoding="utf-8"))

    def test_diagnostics_cannot_overwrite_canonical_run_files(self):
        for prefix in ("runs/full", "checkpoints/full", "runs/full/diagnosticos/../full"):
            with self.assertRaises(ValueError):
                diagnostic_prefix(prefix)


if __name__ == "__main__":
    unittest.main()

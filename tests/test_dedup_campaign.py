"""Contratos de campaña con Jobs y bucket simulados; nunca accede a HF."""

from contextlib import redirect_stdout
from copy import deepcopy
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
HF = ROOT / "Procesamiento" / "4 - Dedup interna" / "hf"
sys.path.insert(0, str(HF))
import campaign_cli as cli
import campaign_controller as controller


def checkpoint(number=0, phase="candidates"):
    count = 4_421_181 + number * 1000 if phase == "candidates" else controller.TOTAL_CANDIDATES
    identifier = f"snapshot-{number}"
    return {"snapshot_version": 2, "sha256": f"{number + 1:064x}", "bytes": 6_785_359_872,
            "phase": phase, "indexed_count": 2_393_171, "verified_checked": count,
            "verified_last": [1_990_633, 2_209_459 + number], "apply_count": 0,
            "database": f"{controller.CHECKPOINT_PREFIX}/snapshots/{identifier}.sqlite3",
            "manifest": f"{controller.CHECKPOINT_PREFIX}/manifests/{identifier}.json"}


class MemoryStore:
    def __init__(self):
        self.bucket_id = "anna-bianca/test-bucket"
        self.values = {}
        self.sizes = {}
        self.writes = []

    def read_json(self, path):
        return deepcopy(self.values[path])

    def write_json(self, path, value):
        self.writes.append(path)
        self.values[path] = deepcopy(value)

    def stat_file(self, path):
        return {"path": path, "size": self.sizes[path]}

    def list_files(self, prefix):
        return [{"path": key} for key in self.values if key.startswith(prefix)]

    def upload_file(self, remote, local):
        self.writes.append(remote)
        self.sizes[remote] = local.stat().st_size


class FakeJobs:
    def __init__(self):
        self.jobs = []
        self.submitted = []
        self.suspended = []
        self.resumed = []
        self.created = []
        self.schedules = []
        self.uncertain = False
        self.before_submit = lambda: None

    def list_jobs(self, **_kwargs):
        return iter(self.jobs)

    def inspect_job(self, job_id, **_kwargs):
        return next(job for job in self.jobs if job.id == job_id)

    def run_job(self, **kwargs):
        self.before_submit()
        self.submitted.append(kwargs)
        job = SimpleNamespace(id=f"job-{len(self.jobs) + 1}", labels=kwargs["labels"],
                              status=SimpleNamespace(stage="RUNNING"),
                              durations=SimpleNamespace(running_secs=3700))
        self.jobs.append(job)
        if self.uncertain:
            raise TimeoutError("respuesta del POST perdida")
        return job

    def suspend_scheduled_job(self, scheduled_job_id, **_kwargs):
        self.suspended.append(scheduled_job_id)

    def resume_scheduled_job(self, scheduled_job_id, **_kwargs):
        self.resumed.append(scheduled_job_id)

    def create_scheduled_job(self, **kwargs):
        self.created.append(kwargs)
        return SimpleNamespace(id="schedule-new")

    def list_scheduled_jobs(self, **_kwargs):
        return self.schedules

    def whoami(self):
        return {"name": "anna-bianca"}

    def bucket_info(self, _bucket):
        return SimpleNamespace(private=True)


class CampaignTests(unittest.TestCase):
    def setUp(self):
        self.store, self.api = MemoryStore(), FakeJobs()
        self.config = cli.campaign_config("anna-bianca", "test-bucket", "campaign-test",
                                          {"git_commit": "a" * 40})
        self.config.update(authorized_start=True, schedule_id="schedule-test")
        self.prefix = self.config["campaign_prefix"]
        self.store.values[f"{self.prefix}/config.json"] = deepcopy(self.config)
        self.store.values[f"{self.prefix}/control.json"] = {"pause_requested": False}
        self.store.values[f"{self.prefix}/state.json"] = {
            "status": "running", "sequence": 0, "inflight": None, "checkpoint": checkpoint(),
            "history": [], "controller_sessions": {}, "first_chunk_validated": False}
        self.publish(checkpoint())
        self.store.sizes[controller.INPUT_REMOTE] = controller.INPUT_BYTES
        self.token = patch.dict(os.environ, {"HF_TOKEN": "synthetic-test-token"})
        self.token.start()
        self.addCleanup(self.token.stop)

    def publish(self, value):
        self.store.values[f"{controller.CHECKPOINT_PREFIX}/latest.json"] = deepcopy(value)
        self.store.values[value["manifest"]] = deepcopy(value)
        self.store.sizes[value["database"]] = value["bytes"]

    def campaign(self, identifier="controller-1"):
        return controller.Campaign(self.api, self.store, self.config, controller_job_id=identifier)

    def finish(self, campaign, latest):
        item = campaign.state["inflight"]
        self.api.inspect_job(item["job_id"]).status.stage = "COMPLETED"
        report = {"status": "completed" if item["export"] else "paused", "official": True,
                  "job_id": item["job_id"], "campaign_id": self.config["campaign_id"],
                  "git_commit": self.config["git_commit"], "code_sha256": self.config["code"]["sha256"],
                  "source": item["source"], "published_checkpoint": latest,
                  "restored_checkpoint_verified": True, "checkpoint_phase": latest["phase"],
                  "verified_before": item["source"]["verified_checked"], "verified_after": latest["verified_checked"],
                  "pairs_checked": latest["verified_checked"] - item["source"]["verified_checked"],
                  "last_pair_after": latest["verified_last"], "stop_reason": "time_limit",
                  "resources": {"disk_peak_bytes": 31_000_000_000, "memory_peak_bytes": 24_000_000_000}}
        if item["export"]:
            report.update(exports_validated=True, exports={name: {"bytes": 100} for name in controller.EXPORTS})
            for name in controller.EXPORTS:
                self.store.sizes[f"{controller.RUN_PREFIX}/{name}"] = 100
        self.store.values[f"{item['diagnostics_prefix']}/result.json"] = deepcopy(report)
        self.store.values[f"{item['diagnostics_prefix']}/run.json"] = {"status": "completed", "worker_exit_code": 0}
        self.publish(latest)
        return f"{item['diagnostics_prefix']}/result.json"

    def test_consecutive_chunks_restore_and_export_before_campaign_completion(self):
        campaign = self.campaign()
        def intent_exists():
            state = self.store.read_json(f"{self.prefix}/state.json")
            self.assertIsNone(state["inflight"]["job_id"])
            self.assertEqual(state["status"], "running")
        self.api.before_submit = intent_exists
        self.assertEqual(campaign.tick(), "submitted")
        self.assertEqual(campaign.tick(), "waiting")
        self.assertEqual(len(self.api.submitted), 1)
        self.finish(campaign, checkpoint(1))
        self.assertEqual(campaign.tick(), "confirmed")
        self.assertTrue(campaign.state["first_chunk_validated"])
        self.assertEqual(campaign.tick(), "submitted")
        self.finish(campaign, checkpoint(2, "verified"))
        self.assertEqual(campaign.tick(), "confirmed")
        self.assertEqual(campaign.tick(), "submitted")
        self.assertIn("--export", self.api.submitted[-1]["command"])
        self.finish(campaign, checkpoint(3, "exported"))
        self.assertEqual(campaign.tick(), "completed")
        self.assertEqual(len(campaign.state["history"]), 3)
        self.assertEqual(self.api.suspended, ["schedule-test"])
        self.assertEqual(self.api.submitted[0]["timeout"], 5400)
        self.assertEqual(self.api.submitted[0]["volumes"][0].path, self.prefix + "/code")
        self.assertNotIn("--local-input-sha256", self.api.submitted[0]["command"])

    def test_new_controller_adopts_existing_worker_without_resubmitting(self):
        self.campaign().tick()
        restarted = self.campaign("controller-2")
        self.assertEqual(restarted.tick(), "waiting")
        self.assertEqual(len(self.api.submitted), 1)

    def test_uncertain_post_is_reconciled_by_chunk_label(self):
        self.api.uncertain = True
        with self.assertRaises(TimeoutError):
            self.campaign().tick()
        self.assertIsNone(self.store.read_json(f"{self.prefix}/state.json")["inflight"]["job_id"])
        self.assertEqual(self.campaign("controller-2").tick(), "waiting")
        self.assertEqual(len(self.api.submitted), 1)

    def test_unresolved_intent_never_sends_a_second_job(self):
        self.api.uncertain = True
        with self.assertRaises(TimeoutError):
            self.campaign().tick()
        self.api.jobs = []
        with self.assertRaisesRegex(RuntimeError, "Envío incierto"):
            self.campaign().tick()
        self.assertEqual(len(self.api.submitted), 1)

    def test_pause_allows_active_worker_to_publish_then_stops(self):
        campaign = self.campaign()
        campaign.tick()
        cli.pause_campaign(self.api, self.store, self.config)
        self.assertEqual(campaign.tick(), "waiting")
        self.finish(campaign, checkpoint(1))
        self.assertEqual(campaign.tick(), "confirmed")
        self.assertEqual(campaign.tick(), "paused")
        self.assertEqual(len(self.api.submitted), 1)

    def test_result_mismatch_resource_margin_and_corruption_pause_without_more_workers(self):
        for mutation in (lambda r: r.update(restored_checkpoint_verified=False),
                         lambda r: r.update(code_sha256="f" * 64),
                         lambda r: r.update(stop_reason="resource_margin"),
                         lambda r: r["resources"].update(memory_peak_bytes=28_000_000_000)):
            with self.subTest(mutation=mutation):
                self.setUp_case()
                campaign = self.campaign()
                campaign.tick()
                path = self.finish(campaign, checkpoint(1))
                mutation(self.store.values[path])
                self.assertEqual(controller.run_controller(self.api, self.store, self.config,
                                                           controller_job_id="controller-2", sleep=lambda _: None), 1)
                self.assertEqual(len(self.api.submitted), 1)
                self.assertEqual(self.store.values[f"{self.prefix}/state.json"]["status"], "failed")
                self.assertTrue(self.api.suspended)

    def setUp_case(self):
        self.api.jobs.clear()
        self.api.submitted.clear()
        state = self.store.values[f"{self.prefix}/state.json"]
        state.update(status="running", sequence=0, inflight=None, checkpoint=checkpoint(), history=[])
        self.publish(checkpoint())

    def test_failed_worker_pauses_and_requires_explicit_review_to_resume(self):
        self.campaign().tick()
        self.api.jobs[0].status.stage = "ERROR"
        result = controller.run_controller(self.api, self.store, self.config, controller_job_id="controller-2")
        self.assertEqual(result, 1)
        self.assertEqual(len(self.api.submitted), 1)
        cli.resume_campaign(self.api, self.store, self.config, checkpoint()["sha256"], billing_checked=True)
        state = self.store.values[f"{self.prefix}/state.json"]
        self.assertEqual(state["status"], "running")
        self.assertIsNone(state["inflight"])
        self.assertEqual(state["history"][0]["job_id"], "job-1")

    def test_external_worker_or_checkpoint_change_blocks_submission(self):
        campaign = self.campaign()
        self.api.jobs.append(SimpleNamespace(id="external", labels={}, status=SimpleNamespace(stage="RUNNING")))
        with self.assertRaisesRegex(RuntimeError, "fuera de la campaña"):
            campaign.tick()
        self.api.jobs.clear()
        self.publish(checkpoint(1))
        with self.assertRaisesRegex(ValueError, "cambió fuera"):
            campaign.tick()
        self.assertFalse(self.api.submitted)

    def test_other_controller_blocks_submission_and_wrong_checkpoint_blocks_resume(self):
        self.api.jobs.append(SimpleNamespace(id="controller-other", labels={"role": "controller"},
                                            status=SimpleNamespace(stage="RUNNING")))
        with self.assertRaisesRegex(RuntimeError, "otro coordinador"):
            self.campaign().tick()
        self.api.jobs.clear()
        with self.assertRaisesRegex(ValueError, "cambió"):
            cli.resume_campaign(self.api, self.store, self.config, "f" * 64, billing_checked=True)
        self.assertFalse(self.api.resumed or self.api.submitted)

    def test_incomplete_export_does_not_complete_campaign(self):
        self.publish(checkpoint(1, "verified"))
        self.store.values[f"{self.prefix}/state.json"]["checkpoint"] = checkpoint(1, "verified")
        campaign = self.campaign()
        campaign.tick()
        self.finish(campaign, checkpoint(2, "exported"))
        self.store.sizes[f"{controller.RUN_PREFIX}/miembros.csv"] = 99
        with self.assertRaisesRegex(ValueError, "Salida remota incompleta"):
            campaign.tick()
        self.assertNotEqual(campaign.state["status"], "completed")

    def test_legacy_python_entrypoints_cannot_bypass_launcher_guards(self):
        import dedup_hf
        import benchmark_resume
        arguments = ["--input-file", "missing", "--output-dir", "missing",
                     "--checkpoint-dir", "missing", "--bucket-id", "test/bucket",
                     "--checkpoint-prefix", controller.CHECKPOINT_PREFIX]
        with patch.object(dedup_hf, "RemoteCheckpointStore") as store:
            with self.assertRaises(SystemExit):
                dedup_hf.run(arguments)
            store.assert_not_called()
        arguments = ["--bucket-id", "test/bucket", "--checkpoint-prefix", "checkpoints/pilot",
                     "--source-manifest", "missing", "--source-sha256", "a" * 64,
                     "--diagnostics-prefix", "runs/pilot/diagnosticos/test", "--input-file", "missing",
                     "--output-dir", "missing", "--local-input-sha256", "a" * 64]
        with patch.object(benchmark_resume, "monitor") as monitor:
            with self.assertRaises(SystemExit):
                benchmark_resume.main(arguments)
            monitor.assert_not_called()

    def test_controller_entrypoint_requires_hf_context_and_suspends_invalid_config(self):
        arguments = ["--bucket-id", self.store.bucket_id, "--campaign-prefix", self.prefix]
        with patch.dict(os.environ, {}, clear=True), patch.object(controller, "HfApi") as api:
            with self.assertRaisesRegex(RuntimeError, "dentro de un Job"):
                controller.main(arguments)
            api.assert_not_called()
        self.store.values[f"{self.prefix}/config.json"]["authorized_start"] = False
        job = SimpleNamespace(id="controller-1", initiator=SimpleNamespace(type="scheduled-job", id="schedule-test"))
        self.api.jobs.append(job)
        with patch.dict(os.environ, {"HF_JOB_ID": job.id}), \
                patch.object(controller, "HfApi", return_value=self.api), \
                patch.object(controller, "RemoteCheckpointStore", return_value=self.store):
            self.assertEqual(controller.main(arguments), 1)
        self.assertEqual(self.api.suspended, ["schedule-test"])
        self.assertEqual(self.store.values[f"{self.prefix}/state.json"]["status"], "failed")
        self.assertFalse(self.api.submitted)

    def test_controller_rotation_preserves_worker_and_records_cost_separately(self):
        times = iter([0, 0, 0, 1, 1])
        result = controller.run_controller(self.api, self.store, self.config, controller_job_id="controller-1",
                                           session_seconds=1, clock=lambda: next(times), sleep=lambda _: None)
        self.assertEqual(result, 0)
        state = self.store.values[f"{self.prefix}/state.json"]
        self.assertEqual(state["inflight"]["job_id"], "job-1")
        self.assertEqual(state["status"], "running")
        self.assertFalse(self.api.suspended)
        self.assertFalse(state["estimated_cost"]["includes_storage_or_taxes"])

    def test_missing_authorization_is_rejected_before_api_or_bucket_access(self):
        with patch.object(cli, "HfApi") as api, patch.object(cli, "RemoteCheckpointStore") as store:
            for action in ("start", "resume"):
                with self.assertRaises(SystemExit):
                    cli.main(["--namespace", "anna-bianca", "--action", action, "--campaign-id", "test"])
            api.assert_not_called()
            store.assert_not_called()
        with self.assertRaises(ValueError):
            controller.validate_config({**self.config, "authorized_start": False})

    def test_dry_run_is_offline_and_does_not_authorize_start(self):
        with patch.object(cli, "HfApi") as api, patch.object(cli, "RemoteCheckpointStore") as store, \
                patch.object(cli, "git_state", return_value={"git_commit": "a" * 40, "dirty": True}), \
                redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(["--namespace", "anna-bianca", "--action", "start", "--dry-run"]), 0)
            document = json.loads(output.getvalue())
            self.assertFalse(document["remote_mutations"])
            self.assertFalse(document["configuration"]["authorized_start"])
            api.assert_not_called()
            store.assert_not_called()

    def test_start_requires_clean_commit_and_billing_and_creates_suspended_schedule_first(self):
        config = {**self.config, "campaign_id": "campaign-new",
                  "campaign_prefix": f"{controller.RUN_PREFIX}/campanas/campaign-new"}
        for clean, billing in ((False, True), (True, False)):
            with self.assertRaises(ValueError):
                cli.start_campaign(self.api, self.store, config, checkpoint()["sha256"],
                                   billing_checked=billing, checkout_clean=clean)
        self.assertFalse(self.api.created)
        result = cli.start_campaign(self.api, self.store, config, checkpoint()["sha256"],
                                    billing_checked=True, checkout_clean=True)
        self.assertEqual(result["schedule_id"], "schedule-new")
        self.assertTrue(self.api.created[0]["suspend"])
        self.assertFalse(self.api.created[0]["concurrency"])
        self.assertEqual(self.api.resumed, ["schedule-new"])
        self.assertEqual(self.api.submitted, [])

    def test_preflight_only_reads_remote_state(self):
        result = cli.preflight(self.api, self.store, "anna-bianca", checkpoint()["sha256"])
        self.assertTrue(result["private_bucket"])
        self.assertTrue(result["billing_check_required"])
        self.assertEqual(self.store.writes, [])
        self.assertFalse(self.api.created or self.api.submitted or self.api.resumed)

    def test_checkpoint_and_code_tampering_are_rejected(self):
        for change in ({"phase": "applied"}, {"manifest": "outside.json"},
                       {"verified_last": [2_393_171, 2_393_172]}, {"phase": "verified"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                controller.validate_checkpoint({**checkpoint(), **change})


@unittest.skipUnless(os.name == "nt", "Launchers PowerShell de Windows")
class LauncherGuardsTests(unittest.TestCase):
    def powershell(self, name, *arguments):
        return subprocess.run(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                               str(HF / name), *arguments], capture_output=True, text=True, errors="replace")

    def test_local_input_without_resource_budget_is_rejected_by_both_launchers(self):
        for name, extra in (("submit_dedup.ps1", ["-RunId", "completo-v1"]), ("submit_benchmark.ps1", [])):
            with self.subTest(name=name):
                result = self.powershell(name, "-Namespace", "anna-bianca", *extra, "-LocalInput", "-DryRun")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("requiere -ResourceBounded", result.stderr)
                self.assertNotIn('"jobs" "run"', result.stdout)

    def test_official_audit_requires_resource_budget_even_without_local_input(self):
        result = self.powershell("submit_dedup.ps1", "-Namespace", "anna-bianca", "-RunId", "completo-v1", "-DryRun")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requiere -ResourceBounded", result.stderr)

    def test_bounded_preview_still_builds_the_supported_worker(self):
        result = self.powershell("submit_dedup.ps1", "-Namespace", "anna-bianca", "-RunId", "completo-v1",
                                 "-ResourceBounded", "-LocalInput", "-ExpectedCheckpointSha256", "a" * 64,
                                 "-VerificationSeconds", "3600", "-DryRun")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("bounded_resume.py", result.stdout)
        self.assertNotIn("dedup_hf.py", result.stdout)


if __name__ == "__main__":
    unittest.main()

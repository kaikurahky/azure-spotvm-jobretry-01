import argparse
import contextlib
import importlib.util
import io
import json
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    "spot_retry", Path(__file__).with_name("spot-retry.py")
)
spot = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(spot)


class SpotRetryTest(unittest.TestCase):
    def test_only_own_preempt_is_selected(self):
        elsewhere = dict(EventType="Preempt", EventStatus="Scheduled",
                         ResourceType="VirtualMachine", Resources=["other"])
        reboot = dict(elsewhere, EventType="Reboot", Resources=["self"])
        actual = dict(elsewhere, Resources=["self", "other"])
        self.assertIsNone(spot.own_preempt([elsewhere, reboot], "self"))
        self.assertEqual(spot.own_preempt([elsewhere, reboot, actual], "self"), actual)

    def test_non_eviction_terminal_states_do_not_retry(self):
        for state, exit_code, event in [
            ("FAILED", "1:0", True), ("CANCELLED", "0:15", True),
            ("NODE_FAIL", "0:0", False), ("PREEMPTED", "0:15", True),
        ]:
            with self.subTest(state=state):
                self.assertEqual(spot.outcome(state, exit_code, event), "other-failure")
        self.assertEqual(spot.outcome("COMPLETED", "0:0", True), "success")

    def test_monitor_reads_controller_through_cleanup_until_node_failure(self):
        states = ["PENDING", "CONFIGURING", "COMPLETING", "NODE_FAIL"]
        records = [SimpleNamespace(stdout=f"JobId=123 JobName=wrap JobState={state} Reason=None "
                                    "Dependency=(null) Requeue=0 ExitCode=0:0\n")
                   for state in states]
        with patch.object(spot, "command", side_effect=records) as run, patch.object(spot.time, "sleep"):
            self.assertEqual(spot.monitor("123"), ("NODE_FAIL", "0:0"))
        self.assertEqual([call.args for call in run.call_args_list],
                         [("scontrol", "-o", "show", "job", "123")] * len(states))

    def test_monitor_stops_when_controller_no_longer_knows_job(self):
        error = subprocess.CalledProcessError(
            1, ["scontrol"], stderr="slurm_load_jobs error: Invalid job id specified\n"
        )
        with patch.object(spot, "command", side_effect=error):
            with self.assertRaisesRegex(RuntimeError, r"job=123: .*not retrying.*Invalid job id"):
                spot.monitor("123")

    def test_cli_rejects_user_config_override(self):
        result = subprocess.run(
            [sys.executable, spot.__file__, "--work-root", "runs", "demo-workload.sh",
             "--config", "my-policy.ini"],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("unrecognized arguments: --config", result.stderr)

    def test_retry_limit_and_notifications(self):
        for retries, email, expected_count in [
            (3, None, 4),
            (0, "job@example.org", 1),
        ]:
            with self.subTest(retries=retries, email=email), \
                    tempfile.TemporaryDirectory() as root:
                base = Path(root)
                config = base / "retry.ini"
                config.write_text(f"[spot]\nspot_retry={retries}\n", encoding="utf-8")
                args = argparse.Namespace(email=email, work_root=base / "runs",
                                          workload=Path(__file__).with_name("demo-workload.sh"))
                job_ids = iter(range(100, 105))

                def monitor(job):
                    attempt, = args.work_root.glob(f"spot-*/attempt-{int(job) - 100}")
                    (attempt / "preempt.json").write_text(json.dumps({"job": job}))
                    return "NODE_FAIL", "0:0"

                with patch.object(spot, "POLICY_PATH", config), \
                        patch.object(spot, "command",
                                  side_effect=lambda *a, **k: SimpleNamespace(stdout=str(next(job_ids)))) as sbatch, \
                        patch.object(spot, "monitor", side_effect=monitor), \
                        patch.object(spot, "notify") as mail, \
                        patch.object(spot.os, "access", return_value=email is not None) as mta, \
                        contextlib.redirect_stderr(io.StringIO()) as stderr:
                    self.assertEqual(spot.supervise(args), 1)
                self.assertEqual(sbatch.call_count, expected_count)
                self.assertEqual(len(list(args.work_root.glob("spot-*/attempt-*"))), expected_count)
                run, = args.work_root.glob("spot-*")
                for call in sbatch.call_args_list:
                    self.assertIn("--partition=htcspot", call.args)
                    self.assertFalse(any(arg.startswith("--gres") for arg in call.args))
                    wrapped, = (arg for arg in call.args if arg.startswith("--wrap="))
                    worker = Path(shlex.split(wrapped.split("=", 1)[1])[2])
                    self.assertEqual(worker.parent, run)
                    self.assertEqual(worker.read_bytes(), Path(spot.__file__).read_bytes())
                self.assertIn(f"outcome=retries-exhausted job={99 + expected_count}", stderr.getvalue())
                if email is None:
                    mta.assert_not_called()
                    mail.assert_not_called()
                else:
                    mail.assert_called_once()
                    self.assertEqual(mail.call_args.args[:2], (email, "[Slurm] Spot retries exhausted"))

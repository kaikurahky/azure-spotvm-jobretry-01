import argparse
import importlib.util
import json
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
                self.assertEqual(spot.outcome(state, exit_code, "ready", event), "other-failure")
        self.assertEqual(spot.outcome("COMPLETED", "0:0", "ready", True), "success")

    def test_ready_job_is_not_cancelled_at_deadline(self):
        with tempfile.TemporaryDirectory() as root:
            attempt = Path(root)
            spot.gate(attempt / "gate", "ready")
            with patch.object(spot, "accounting", side_effect=[("RUNNING", "0:0"),
                                                               ("COMPLETED", "0:0")]), \
                    patch.object(spot.time, "sleep"), \
                    patch.object(spot.subprocess, "run") as run:
                self.assertEqual(spot.monitor("123", attempt, 0), ("COMPLETED", "0:0"))
            run.assert_not_called()

    def test_timeout_blocks_workload_and_cancels_once_even_while_configuring(self):
        with tempfile.TemporaryDirectory() as root:
            attempt = Path(root)
            def accounting(job):
                if not accounting_states:
                    return "CANCELLED", "0:15"
                self.assertIsNone(spot.decision_at(attempt / "gate"))
                return accounting_states.pop(0)

            accounting_states = [("PENDING", "0:0"), ("CONFIGURING", "0:0")]
            with patch.object(spot, "accounting", side_effect=accounting), \
                    patch.object(spot.time, "sleep"), \
                    patch.object(spot.time, "monotonic", side_effect=[29, 30, 30]), \
                    patch.object(spot.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as run:
                self.assertEqual(spot.monitor("123", attempt, 30), ("CANCELLED", "0:15"))
            self.assertEqual(run.call_args.args[0], ["scancel", "123"])
            run.assert_called_once()
            self.assertEqual(spot.gate(attempt / "gate", "ready"), "expired")

    def test_retry_limit_and_notifications(self):
        for retries, behavior, expected_count, expected_subject in [
            (3, "eviction", 4, "[Slurm] Spot retries exhausted"),
            (0, "eviction", 1, "[Slurm] Spot retries exhausted"),
            (3, "gpu-wait", 1, "[Slurm] GPU wait expired"),
        ]:
            with self.subTest(retries=retries, behavior=behavior), \
                    tempfile.TemporaryDirectory() as root:
                base = Path(root)
                config = base / "retry.ini"
                config.write_text(f"[spot]\nspot_retry={retries}\nspot_wait_seconds=30\n"
                                  "job_cancel_if_spotvm_not_acquired=yes\n", encoding="utf-8")
                args = argparse.Namespace(config=config, email="job@example.org",
                                          work_root=base / "runs", hold=False,
                                          workload=Path(__file__).with_name("demo-workload.sh"))
                job_ids = iter(range(100, 105))

                def monitor(job, attempt, wait_until):
                    self.assertIsNotNone(wait_until)
                    if behavior == "gpu-wait":
                        spot.gate(attempt / "gate", "expired")
                        return "CANCELLED", "0:15"
                    spot.gate(attempt / "gate", "ready")
                    (attempt / "preempt.json").write_text(json.dumps({"job": job}))
                    return "NODE_FAIL", "0:0"

                with patch.object(spot, "command",
                                  side_effect=lambda *a, **k: SimpleNamespace(stdout=str(next(job_ids)))) as sbatch, \
                        patch.object(spot, "monitor", side_effect=monitor), \
                        patch.object(spot, "notify") as mail, \
                        patch.object(spot.os, "access", return_value=True):
                    self.assertEqual(spot.supervise(args), 1)
                self.assertEqual(sbatch.call_count, expected_count)
                self.assertEqual(len(list(args.work_root.glob("spot-*/attempt-*"))), expected_count)
                mail.assert_called_once()
                self.assertEqual(mail.call_args.args[:2], (args.email, expected_subject))

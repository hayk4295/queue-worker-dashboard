import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
CUTOFF = "2026-04-03T09:06:00Z"
DEMO = HERE / "events.example.jsonl"


class DashboardTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.events = Path(folder.name, "ledger.jsonl")

    def snapshot(self, path=None, cutoff=CUTOFF, style="json"):
        return subprocess.run(
            [sys.executable, "-B", str(HERE / "dashboard.py"), str(path or self.events),
             "--as-of", cutoff, "--format", style],
            text=True, capture_output=True, check=False,
        )

    def write_rows(self, *rows):
        self.events.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")

    def event(self, action, at="2026-04-03T09:00:00Z", **extra):
        return {"queue": "exports", "job": "one", "at": at, "action": action, **extra}

    def result(self, proc):
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)["queues"]

    def check_error(self, phrase, proc=None):
        proc = proc or self.snapshot()
        self.assertEqual(proc.returncode, 2)
        self.assertIn(phrase, proc.stderr)
        self.assertEqual(proc.stdout, "")

    def test_demo_counts_queue_backlog_retries(self):
        data = self.result(self.snapshot(DEMO))
        self.assertEqual(data["exports"], {
            "ready": 1, "delayed": 1, "running": 1, "succeeded": 1, "dead_letter": 0,
            "attempts_started": 3, "retries_scheduled": 1, "start_wait_p95_seconds": 35,
            "oldest_running_seconds": 40, "oldest_ready_seconds": 30,
        })
        self.assertEqual(data["reports"]["dead_letter"], 1)
        self.assertIsNone(data["reports"]["oldest_ready_seconds"])

    def test_delayed_job_becomes_ready_at_boundary(self):
        data = self.result(self.snapshot(DEMO, "2026-04-03T13:10:00+04:00"))
        self.assertEqual(data["exports"]["ready"], 2)
        self.assertEqual(data["exports"]["delayed"], 0)
        self.assertEqual(data["exports"]["succeeded"], 2)

    def test_wait_excludes_retry_delay(self):
        data = self.result(self.snapshot(DEMO, "2026-04-03T09:04:30Z"))
        self.assertEqual(data["exports"]["start_wait_p95_seconds"], 30)
        self.assertEqual(data["exports"]["running"], 1)

    def test_events_sorted_and_equal_time_uses_input_order(self):
        self.write_rows(self.event("succeed", "2026-04-03T09:01:00Z"),
                        self.event("enqueue"), self.event("start"))
        data = self.result(self.snapshot())
        self.assertEqual(data["exports"]["succeeded"], 1)
        self.assertEqual(data["exports"]["start_wait_p95_seconds"], 0)

    def test_refuses_start_before_ready(self):
        self.write_rows(self.event("enqueue", available_at="2026-04-03T09:01:00Z"),
                        self.event("start"))
        self.check_error("line 2: exports/one: attempt starts before available_at")

    def test_refuses_orphan(self):
        self.write_rows(self.event("dead_letter"))
        self.check_error("event has no preceding enqueue")

    def test_refuses_duplicate_enqueue_and_restart_after_completion(self):
        self.write_rows(self.event("enqueue"), self.event("enqueue"))
        self.check_error("duplicate enqueue")
        self.write_rows(self.event("enqueue"), self.event("start"), self.event("succeed"),
                        self.event("start"))
        self.check_error("cannot start from succeed")

    def test_schema_and_timestamp_errors(self):
        self.write_rows(self.event("enqueue", available_at="2025-01-01T00:00:00Z"))
        self.check_error("available_at precedes its event")
        self.write_rows(self.event("enqueue", at="2026-04-03T09:00:00"))
        self.check_error("explicit UTC offset")
        self.write_rows(self.event("enqueue", extra=True))
        self.check_error("fields must be")
        self.events.write_text('{"at":"one","at":"two"}\n')
        self.check_error("duplicate JSON key")

    def test_history_can_be_reported_before_later_bad_transition(self):
        self.write_rows(self.event("enqueue"),
                        self.event("succeed", "2026-04-03T09:06:01Z"))
        self.assertEqual(self.result(self.snapshot())["exports"]["ready"], 1)
        self.check_error("cannot succeed from queued",
                         self.snapshot(cutoff="2026-04-03T09:06:01Z"))

    def test_text_and_empty_history(self):
        proc = self.snapshot(DEMO, style="text")
        self.assertEqual(proc.returncode, 0)
        self.assertIn("exports: ready=1 delayed=1 running=1 succeeded=1 dead_letter=0", proc.stdout)
        self.assertIn("wait_p95=35s", proc.stdout)
        empty = self.snapshot(DEMO, "2026-04-03T08:59:59Z", "text")
        self.assertEqual(empty.returncode, 0)
        self.assertIn("No queue activity at this cutoff.", empty.stdout)


if __name__ == "__main__":
    unittest.main()

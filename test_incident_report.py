import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from engine import decide, latest, run, tick, undo
from incident_report import read_report
from lab import local
from pilot import CRASH_CODE, simulate


class IncidentReportTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "demo.sqlite"

    def init(self, scenario):
        db = local(self.path, scenario)
        self.addCleanup(db.conn.close)
        return db

    def cli(self, *args, script="incident_report.py"):
        return subprocess.run(
            [sys.executable, str(Path(__file__).with_name(script)),
             "--db", str(self.path), *args],
            text=True, capture_output=True,
        )

    def file_hash(self):
        return hashlib.sha256(self.path.read_bytes()).hexdigest()

    def test_no_incidents_and_unknown_case(self):
        self.init("healthy")
        self.assertEqual(read_report(self.path), {"schema_version": 1, "cases": []})
        failed = self.cli("--case", "999")
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(failed.stdout, "")

    def test_pending_decision_does_not_leak_approval_or_raw_evidence(self):
        db = self.init("closed")
        list(run(db, now=100))
        case = latest(db)
        before = self.file_hash()
        result = self.cli("--case", str(case.id))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(before, self.file_hash())
        self.assertNotIn(case.state["request"], result.stdout)
        for forbidden in ("A101", "A102", "B201", "reason", "snapshot", "before_image"):
            self.assertNotIn(forbidden, result.stdout)
        dossier = json.loads(result.stdout)["cases"][0]
        self.assertEqual(dossier["stage"], "needs_owner")
        self.assertEqual(dossier["events"][-1]["event"], "decision_requested")
        self.assertIsNone(dossier["action"])
        self.assertEqual(dossier["journal_warnings"], [])
        shadow = next(row for row in dossier["events"] if row["event"] == "shadow")
        self.assertEqual(shadow["plans"]["day"], {"passed": 4, "total": 4})
        self.assertLess(shadow["plans"]["retry_append"]["passed"], 4)

    def test_commit_and_verification_are_separate_after_actual_process_crash(self):
        self.init("gap")
        crashed = self.cli("run", "--crash-after-commit", script="pilot.py")
        self.assertEqual(crashed.returncode, CRASH_CODE)
        pending = read_report(self.path)["cases"][0]
        self.assertEqual(pending["stage"], "verify")
        self.assertEqual(pending["action"], {"plan": "day", "undone": False})
        self.assertNotIn("verified", [e["event"] for e in pending["events"]])
        resumed = self.cli("run", "--wait", script="pilot.py")
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        final = read_report(self.path)["cases"][0]
        self.assertEqual(final["stage"], "resolved")
        self.assertEqual(final["events"][-1]["event"], "verified")
        self.assertEqual(final["journal_warnings"], [])

    def test_approved_and_rolled_back(self):
        db = self.init("closed")
        list(run(db, now=100))
        token = latest(db).state["request"]
        self.assertEqual(decide(db, 1, token, True), "approved")
        list(run(db, now=100))
        self.assertEqual(tick(db, now=101), "verified")
        self.assertEqual(undo(db, 1), "rolled_back")
        text = self.cli().stdout
        case = json.loads(text)["cases"][0]
        self.assertNotIn(token, text)
        self.assertEqual(case["action"], {"plan": "day", "undone": True})
        self.assertEqual(case["stage"], "rolled_back")
        self.assertEqual(case["journal_warnings"], [])

    def test_history_inconsistency_is_reported_without_raw_fields(self):
        db = self.init("gap")
        list(run(db, now=100))
        with db.transaction():
            db.sql("DELETE FROM history WHERE case_id=1 AND seq=2")
        case = read_report(self.path)["cases"][0]
        self.assertIn("history_sequence_mismatch", case["journal_warnings"])

    def test_missing_or_foreign_database_is_not_modified(self):
        failed = self.cli()
        self.assertNotEqual(failed.returncode, 0)
        self.assertFalse(self.path.exists())
        self.path.write_bytes(b"not sqlite")
        before = self.file_hash()
        failed = self.cli()
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(before, self.file_hash())
        self.assertEqual(failed.stdout, "")

    def test_single_case_filter_retains_order_for_multiple_investigations(self):
        db = self.init("gap")
        list(run(db, now=100))
        tick(db, now=101)
        simulate(db, "gap")
        list(run(db, now=102))
        self.assertEqual([row["id"] for row in read_report(self.path)["cases"]], [1, 2])
        self.assertEqual([row["id"] for row in read_report(self.path, 2)["cases"]], [2])


if __name__ == "__main__":
    unittest.main()

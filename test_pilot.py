import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

from analyst import Analyst, parse
from benchmark import trial
from engine import decide, latest, run, tick, undo
from lab import SCENARIOS, TUE, WED, local, pack, publish
from pilot import CRASH_CODE
from shadow import ORDERS, compare, passes, problems, producer, prove, repair


@contextmanager
def provider(replies):
    """An actual loopback HTTP transport, but deterministic scripted model answers."""
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, json.loads(request["messages"][1]["content"])))
            message = next(replies, {"bad": "answer"})
            response = {"choices": [{"message": {"content": pack(message)}}]}
            self.send_response(200)
            self.end_headers()
            self.wfile.write(pack(response).encode())

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield Analyst("test-double", server.server_port), requests
        finally:
            server.shutdown()
            thread.join()


class LabTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "lab.sqlite"

    def start(self, name="gap"):
        db = local(self.path, name)
        self.addCleanup(db.conn.close)
        return db

    def reopen(self):
        db = local(self.path)
        self.addCleanup(db.conn.close)
        return db

    def history(self, db, event):
        return [
            json.loads(row[0])
            for row in db.rows(
                "SELECT payload FROM history WHERE event=? ORDER BY case_id,seq", (event,)
            )
        ]

    def test_no_incident_until_an_actual_gap(self):
        db = self.start("healthy")
        self.assertEqual(list(run(db)), [])
        self.assertIsNone(latest(db))
        with db.transaction():
            db.sql("DELETE FROM facts WHERE sale='A102'")
            publish(db, TUE)
            db.bump()
        self.assertEqual(tick(db), "detected")

    def test_actual_missing_sale_abandons_report_only_hypothesis(self):
        db = self.start()
        self.assertIn("committed", list(run(db, now=100)))
        probes = self.history(db, "probe")
        self.assertEqual(probes[0]["proposal"]["cause"], "stale_report")
        self.assertEqual(
            [p["proposal"]["probe"] for p in probes], ["publication", "manifest", "ledger"]
        )
        self.assertEqual(probes[-1]["data"]["missing"], [[TUE, "A102", 8000]])
        self.assertEqual(latest(db).state["last"]["cause"], "incomplete_load")
        self.assertEqual(latest(db).state["plan"], "day")
        self.assertEqual(tick(db, now=100), "idle")
        self.assertEqual(tick(db, now=101), "verified")
        self.assertEqual(db.snapshot()["report"], [[TUE, 2, 20000], [WED, 2, 50000]])
        self.assertEqual(db.rows("SELECT * FROM notices"), [])

    def test_stale_report_has_different_probe_order_and_never_rewrites_facts(self):
        db = self.start("stale")
        db.sql("""CREATE TRIGGER guard BEFORE DELETE ON facts BEGIN
                  SELECT RAISE(ABORT,'facts must not be touched'); END""")
        list(run(db, now=100))
        probes = self.history(db, "probe")
        self.assertEqual(probes[1]["proposal"]["probe"], "ledger")
        self.assertEqual(latest(db).state["plan"], "publish")
        self.assertEqual(tick(db, now=101), "verified")

    def test_shadow_isolated_and_broad_rebuild_loses_a_later_sale(self):
        db = self.start()
        before = db.snapshot()
        trials = compare(before)
        self.assertEqual(db.snapshot(), before)
        self.assertEqual(len(trials), 4)
        self.assertTrue(passes(trials, "day"))
        self.assertFalse(passes(trials, "both"))
        self.assertFalse(trials["both"]["normal"]["errors"])
        self.assertIn("B203", trials["both"]["producer_first"]["errors"][0])
        self.assertGreater(trials["retry_append"]["lost_ack"]["report"][0][1], 2)
        self.assertFalse(prove(before, "both"))
        with self.assertRaises(ValueError):
            repair(db, "both", before)

    def test_closed_decision_survives_restart_and_has_scope(self):
        db = self.start("closed")
        list(run(db))
        case = latest(db)
        self.assertEqual(case.stage, "needs_owner")
        token = case.state["request"]
        question = db.rows("SELECT body FROM notices")[0][0]
        for fragment in ("120.00", "200.00", "500.00", TUE, token):
            self.assertIn(fragment, question)
        db.conn.close()
        db = self.reopen()
        self.assertEqual(list(run(db)), [])
        self.assertEqual(db.rows("SELECT count(*) FROM notices"), [[1]])
        self.assertEqual(db.rows("SELECT * FROM actions"), [])
        with self.assertRaises(ValueError):
            decide(db, 1, "wrong", True)
        self.assertEqual(decide(db, 1, token, True), "approved")
        with self.assertRaises(ValueError):
            decide(db, 1, token, True)
        list(run(db, now=100))
        self.assertEqual(tick(db, now=110), "verified")
        self.assertEqual(db.rows("SELECT count(*) FROM actions"), [[1]])

    def test_refusal_stays_quiet(self):
        db = self.start("closed")
        list(run(db))
        decide(db, 1, latest(db).state["request"], False)
        self.assertEqual(list(run(db)), [])
        with db.transaction():
            producer(db)
            db.bump()
        self.assertEqual(list(run(db)), [])
        self.assertEqual(latest(db).stage, "denied")
        self.assertEqual(db.rows("SELECT * FROM actions"), [])

    def test_pending_ticket_no_longer_authorizes_a_new_snapshot(self):
        db = self.start("closed")
        list(run(db))
        old_token = latest(db).state["request"]
        with db.transaction():
            db.sql("UPDATE source SET cents=9000 WHERE sale='A102'")
        self.assertEqual(decide(db, 1, old_token, True), "snapshot_changed")
        list(run(db))
        self.assertEqual(latest(db).stage, "needs_owner")
        self.assertNotEqual(latest(db).state["request"], old_token)
        self.assertIn("210.00", db.rows("SELECT body FROM notices WHERE case_id=2")[0][0])
        self.assertEqual(db.rows("SELECT count(*) FROM notices"), [[1]])
        self.assertEqual(len(self.history(db, "decision_requested")), 2)
        self.assertEqual(db.rows("SELECT * FROM actions"), [])

    def test_already_approved_but_changed_source_invalidates_request(self):
        db = self.start("closed")
        list(run(db))
        decide(db, 1, latest(db).state["request"], True)
        with db.transaction():
            producer(db)
            db.bump()
        self.assertEqual(tick(db), "snapshot_changed")
        self.assertNotIn("approval", latest(db).state)
        self.assertEqual(db.rows("SELECT * FROM actions"), [])

    def test_guard_recomputes_instead_of_trusting_stored_plan(self):
        db = self.start()
        for _ in range(10):
            if tick(db) == "plan_verified":
                break
        self.assertEqual(latest(db).stage, "ready")
        state = latest(db).state
        state["plan"] = "both"
        state["trials"]["both"] = state["trials"]["day"]
        db.sql("UPDATE cases SET state=?", (pack(state),))
        self.assertEqual(tick(db), "escalated")
        self.assertEqual(db.rows("SELECT * FROM actions"), [])

    def test_late_provider_answer_is_discarded_if_warehouse_changed(self):
        db = self.start()
        other = self.reopen()
        self.assertEqual(tick(db), "detected")
        agent = Analyst()
        infer = agent.infer

        def delayed(context):
            with other.transaction():
                other.sql("INSERT INTO facts VALUES (?,?,?)", (TUE, "A102", 8000))
                other.bump()
            return infer(context)

        with patch.object(agent, "infer", delayed):
            self.assertEqual(tick(db, agent), "snapshot_changed")
        self.assertEqual(self.history(db, "probe"), [])
        list(run(db, now=100))
        self.assertEqual(latest(db).state["plan"], "publish")
        self.assertEqual(tick(db, now=101), "verified")

    def test_unsealed_source_reconciles_before_deadline(self):
        db = self.start("late")
        list(run(db, now=100))
        self.assertEqual(latest(db).stage, "wait_source")
        self.assertEqual(tick(db, now=103), "idle")
        with db.transaction():
            db.sql("UPDATE runs SET sealed=1 WHERE day=?", (TUE,))
            db.bump()
        self.assertEqual(tick(db, now=104), "snapshot_changed")
        list(run(db, now=104))
        self.assertEqual(tick(db, now=105), "verified")
        self.assertFalse(db.rows("SELECT * FROM notices"))

    def test_unsealed_source_deadline_not_lost_on_restart(self):
        db = self.start("late")
        list(run(db, now=100))
        db.conn.close()
        db = self.reopen()
        self.assertEqual(tick(db, now=105), "escalated")
        self.assertEqual(tick(db, now=106), "idle")
        self.assertEqual(db.rows("SELECT count(*) FROM notices"), [[1]])
        self.assertFalse(db.rows("SELECT * FROM actions"))

    def test_conflicting_sale_despite_matching_totals_escalates(self):
        db = self.start("healthy")
        db.sql("UPDATE facts SET sale='mystery' WHERE sale='A102'")
        list(run(db))
        self.assertEqual(latest(db).stage, "escalated")
        self.assertFalse(db.rows("SELECT * FROM actions"))

    def test_missing_source_not_treated_as_zero(self):
        db = self.start("unknown")
        list(run(db))
        self.assertEqual(latest(db).stage, "escalated")
        self.assertFalse(db.rows("SELECT * FROM actions"))
        self.assertEqual(db.snapshot()["report"][0], [TUE, 1, 12000])

    def test_wrong_report_after_repair_reopens_instead_of_closing(self):
        db = self.start()
        list(run(db, now=100))
        db.sql("UPDATE report SET cents=0 WHERE day=?", (TUE,))
        self.assertEqual(tick(db, now=101), "escalated")
        self.assertEqual(list(run(db, now=102)), [])
        self.assertIn("20000", db.rows("SELECT body FROM notices")[0][0])
        with db.transaction():
            producer(db)
            db.bump()
        self.assertEqual(list(run(db, now=104)), [])
        self.assertEqual(db.rows("SELECT count(*) FROM actions"), [[1]])

    def test_rollback_is_reversible_and_never_retries_automatically(self):
        db = self.start()
        initial = db.snapshot()
        list(run(db, now=100))
        tick(db, now=101)
        undo(db, 1)
        self.assertEqual(db.snapshot()["facts"], initial["facts"])
        self.assertEqual(db.snapshot()["report"], initial["report"])
        self.assertEqual(list(run(db)), [])
        with self.assertRaises(ValueError):
            undo(db, 1)

    def test_new_wednesday_rows_survive_verification_and_block_stale_rollback(self):
        db = self.start()
        list(run(db, now=100))
        with db.transaction():
            producer(db)
            db.bump()
        self.assertEqual(tick(db, now=101), "verified")
        with self.assertRaises(ValueError):
            undo(db, 1)
        self.assertEqual(db.snapshot()["report"][1], [WED, 3, 56000])

    def test_transaction_abort_cannot_leave_data_without_ledger(self):
        db = self.start()
        image = db.snapshot()
        db.sql("""CREATE TRIGGER failure BEFORE INSERT ON actions BEGIN
                  SELECT RAISE(ABORT,'simulated failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            list(run(db, now=100))
        self.assertEqual(latest(db).stage, "ready")
        self.assertEqual(db.snapshot(), image)
        db.sql("DROP TRIGGER failure")
        self.assertEqual(tick(db, now=101), "committed")
        self.assertEqual(tick(db, now=102), "verified")

    def test_two_workers_race(self):
        db = self.start()
        barrier = threading.Barrier(2)

        def worker():
            connection = local(self.path)
            try:
                barrier.wait(timeout=5)
                return list(run(connection, now=100))
            finally:
                connection.conn.close()

        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(worker) for _ in range(2)]
            events = [event for job in jobs for event in job.result()]
        self.assertEqual(events.count("committed"), 1)
        self.assertEqual(tick(db, now=101), "verified")
        self.assertEqual(db.rows("SELECT count(*) FROM actions"), [[1]])
        self.assertEqual(problems(db.snapshot()), [])

    def test_real_cli_crash_after_commit_then_restart(self):
        command = [
            sys.executable,
            str(Path(__file__).with_name("pilot.py")),
            "--db",
            str(self.path),
        ]

        def call(*args):
            result = subprocess.run([*command, *args], capture_output=True, check=False, timeout=10)
            return result.returncode

        self.assertEqual(call("init", "gap"), 0)
        self.assertEqual(call("run", "--crash-after-commit"), CRASH_CODE)
        db = self.reopen()
        self.assertEqual(latest(db).stage, "verify")
        self.assertEqual(call("run", "--wait"), 0)
        self.assertEqual(latest(db).stage, "resolved")
        self.assertEqual(db.rows("SELECT count(*) FROM actions"), [[1]])
        self.assertNotEqual(call("init", "healthy"), 0)

    def test_watch_observes_an_injected_gap_and_resolves_it(self):
        db = self.start("healthy")
        cli = [sys.executable, str(Path(__file__).with_name("pilot.py")), "--db", str(self.path)]
        process = subprocess.Popen([*cli, "watch"], stdout=subprocess.DEVNULL)
        try:
            subprocess.run([*cli, "simulate", "gap"], capture_output=True, check=True, timeout=5)
            until = time.monotonic() + 8
            while time.monotonic() < until:
                case = latest(db)
                if case and case.stage == "resolved":
                    break
                time.sleep(0.05)
            self.assertIsNone(process.poll())
            self.assertEqual(latest(db).stage, "resolved")
            self.assertFalse(problems(db.snapshot()))
        finally:
            process.terminate()
            process.wait(timeout=5)

    def test_matrix_all_orders_and_fixtures(self):
        for scenario in SCENARIOS:
            for order in ORDERS:
                with self.subTest(scenario=scenario, order=order):
                    scores = trial("pilot", scenario, order)
                    self.assertEqual(scores["auto_ok"], int(scenario in ("gap", "stale")))
                    self.assertEqual(scores["notices"], int(scenario in ("closed", "unknown")))
                    self.assertEqual(scores["false_repairs"] + scores["false_notices"], 0)

    def test_wrong_marker_refused(self):
        db = self.start()
        db.sql("UPDATE lab SET marker='unrelated'")
        with self.assertRaises(ValueError):
            local(self.path)

    def test_http_model_can_choose_probe_order_and_replan_but_not_write_both(self):
        db = self.start()
        replies = iter(
            [
                {
                    "probe": tool,
                    "cause": "incomplete_load",
                    "plan": plan,
                    "reason": "Проверяю A102.",
                }
                for tool, plan in [
                    ("ledger", "none"),
                    ("manifest", "none"),
                    ("publication", "none"),
                    ("none", "both"),
                    ("none", "day"),
                ]
            ]
        )
        with provider(replies) as (model, requests):
            events = list(run(db, model, now=100))
        self.assertIn("plan_rejected", events)
        self.assertEqual(requests[-1][0], "/v1/chat/completions")
        self.assertEqual(requests[-1][1]["rejected"], ["both"])
        self.assertEqual(list(requests[1][1]["observations"]), ["ledger"])
        self.assertEqual(db.rows("SELECT plan FROM actions"), [["day"]])
        self.assertEqual(tick(db, now=101), "verified")

    def test_restart_cannot_silently_replace_requested_model(self):
        db = self.start()
        self.assertEqual(tick(db, Analyst("my-model")), "detected")
        with self.assertRaisesRegex(ValueError, "original model"):
            tick(db)
        self.assertEqual(latest(db).stage, "investigate")
        self.assertFalse(db.rows("SELECT * FROM actions"))

    def test_reopened_case_gets_prior_hypothesis_as_evidence_changes(self):
        db = self.start("late")
        list(run(db, now=100))
        with db.transaction():
            db.sql("UPDATE runs SET sealed=1 WHERE day=?", (TUE,))
            db.bump()
        list(run(db, now=102))
        self.assertEqual(latest(db).state["previous"]["cause"], "late_source")
        self.assertEqual(latest(db).state["last"]["cause"], "incomplete_load")

    def test_untrusted_model_cannot_invent_a_tool_or_plan(self):
        for answer in [
            {"probe": "sql", "plan": "none"},
            {"probe": "ledger", "plan": "day"},
            {"probe": "ledger", "plan": "none", "command": "ignored"},
        ]:
            with self.assertRaises((TypeError, ValueError)):
                parse(
                    pack({"cause": "unknown", "reason": "?", **answer}), {"remaining": ["ledger"]}
                )
        db = self.start()
        with provider(iter([{"probe": "sql"}])) as (model, _):
            list(run(db, model))
        self.assertEqual(latest(db).stage, "escalated")
        self.assertFalse(db.rows("SELECT * FROM actions"))


if __name__ == "__main__":
    unittest.main()

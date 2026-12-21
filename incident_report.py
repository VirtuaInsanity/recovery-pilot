"""Export a small, read-only incident dossier from a local Recovery Pilot lab."""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from analyst import CAUSES, TOOLS
from lab import MARKER
from shadow import ORDERS, PLANS

STAGES = (
    "investigate", "ready", "verify", "needs_owner", "wait_source",
    "resolved", "escalated", "denied", "rolled_back", "superseded",
)
EVENTS = (
    "detected", "probe", "shadow", "plan_verified", "plan_rejected",
    "waiting_for_seal", "decision_requested", "approved", "denied",
    "snapshot_changed", "committed", "verified", "escalated",
    "recovered_externally", "rolled_back",
)


def known(value, choices):
    """Never include uncontrolled strings (model explanations, tokens, etc.)."""
    return value if isinstance(value, str) and value in choices else "unknown"


def event_summary(seq, event, raw):
    item = {"sequence": seq, "event": known(event, EVENTS)}
    # Some history payloads contain approval codes or raw warehouse rows.
    # Only decode the records whose bounded fields we actually need.
    if event == "probe":
        data = json.loads(raw)["proposal"]
        item.update(
            probe=known(data["probe"], TOOLS),
            cause=known(data["cause"], CAUSES),
            provider=known(data["provider"], ("bayes", "local-model", "failed")),
        )
    elif event == "shadow":
        data = json.loads(raw)
        item["plans"] = {
            plan: {
                "passed": sum(not data[plan][order]["errors"] for order in ORDERS),
                "total": len(ORDERS),
            }
            for plan in PLANS
        }
    elif event in ("plan_verified", "plan_rejected"):
        item["plan"] = known(json.loads(raw)["plan"], PLANS)
    return item


def read_report(path, case_id=None):
    """Use one read transaction, including when a repair worker is operating."""
    path = Path(path)
    if not path.is_file() or path.is_symlink():
        raise ValueError("Use a regular existing Recovery Pilot lab file")
    if case_id is not None and case_id < 1:
        raise ValueError("Case ID must be positive")

    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=15)
    try:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        if conn.execute("SELECT marker FROM lab").fetchall() != [(MARKER,)]:
            raise ValueError("Not a Recovery Pilot lab")
        query = "SELECT id,stage,state,version FROM cases"
        args = ()
        if case_id is not None:
            query += " WHERE id=?"
            args = (case_id,)
        rows = conn.execute(query + " ORDER BY id", args).fetchall()
        if case_id is not None and not rows:
            raise ValueError("Case not found")

        cases = []
        for cid, stage, state, version in rows:
            history = [
                event_summary(seq, event, raw)
                for seq, event, raw in conn.execute(
                    "SELECT seq,event,payload FROM history WHERE case_id=? ORDER BY seq",
                    (cid,),
                )
            ]
            action = conn.execute(
                "SELECT plan,undone FROM actions WHERE case_id=?", (cid,)
            ).fetchone()
            problems = []
            if len(history) != version or any(
                row["sequence"] != index for index, row in enumerate(history, 1)
            ):
                problems.append("history_sequence_mismatch")
            if stage not in STAGES or any(row["event"] == "unknown" for row in history):
                problems.append("unknown_stage_or_event")
            names = [item["event"] for item in history]
            if names.count("committed") != int(action is not None):
                problems.append("action_history_mismatch")
            if action and (
                action[1] not in (0, 1) or bool(action[1]) != ("rolled_back" in names)
            ):
                problems.append("rollback_history_mismatch")
            state_plan = json.loads(state).get("plan", "none")
            cases.append({
                "id": cid,
                "stage": known(stage, STAGES),
                "version": version,
                "plan": known(state_plan, (*PLANS, "none")),
                "action": None if action is None else {
                    "plan": known(action[0], PLANS),
                    "undone": action[1] == 1,
                },
                "events": history,
                "journal_warnings": problems,
            })
        conn.commit()
        return {"schema_version": 1, "cases": cases}
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, help="existing local SQLite demo")
    parser.add_argument("--case", type=int, help="export only one incident ID")
    args = parser.parse_args()
    try:
        report = read_report(args.db, args.case)
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, AttributeError):
        # A damaged or unrelated database must not print raw data to stdout.
        sys.exit("Cannot export: check the lab file, case ID and schema")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

"""Run all fixtures and orders on fresh copies. This is not a production estimate."""

import argparse
import sqlite3
from collections import Counter

from engine import run, tick
from lab import SCENARIOS, TUE, Lab, publish
from shadow import ORDERS, problems, producer, replay

STRATEGIES = ("retry_append", "both", "page_on_mismatch", "pilot")
FIELDS = (
    "runs",
    "auto_ok",
    "false_repairs",
    "missed_auto",
    "notices",
    "false_notices",
    "missed_page",
)


def trial(strategy, scenario, order):
    db = Lab(sqlite3.connect(":memory:", isolation_level=None))
    try:
        db.seed(scenario)
        image = db.snapshot()
        alert = bool(problems(image))
        if strategy == "pilot":
            tick(db, now=100)  # observe before a possible concurrent write
        if order == "producer_first":
            with db.transaction():
                producer(db)
                db.bump()
        notices = 0
        wrote = False
        if strategy == "pilot":
            list(run(db, now=100))
            if order == "lost_ack":
                list(run(db, now=100))
            wrote = bool(db.rows("SELECT * FROM actions"))
        elif strategy == "page_on_mismatch":
            notices = int(alert)
        elif alert:
            # Pure baselines see the SAME initial discrepancy and use the same SQL.
            replay(db, strategy, image)
            if order == "lost_ack":
                replay(db, strategy, image)
            wrote = True

        if order == "producer_last":
            with db.transaction():
                producer(db)
                db.bump()
        if scenario == "late":
            # The upstream job finishes on its own before the 5s deadline.
            with db.transaction():
                db.sql("UPDATE runs SET sealed=1 WHERE day=?", (TUE,))
                db.sql("INSERT INTO facts VALUES (?,?,?)", (TUE, "A102", 8000))
                publish(db, TUE)
                db.bump()
        if strategy == "pilot":
            list(run(db, now=102))
            notices = db.rows("SELECT COUNT(*) FROM notices")[0][0]
        # Fixture labels, not policy output, define which interventions are warranted.
        eligible = scenario in ("gap", "stale")
        needs_owner = scenario in ("closed", "unknown")
        correct = not problems(db.snapshot())
        success = wrote and eligible and correct
        return Counter(
            runs=1,
            auto_ok=int(success),
            false_repairs=int(wrote and not success),
            missed_auto=int(eligible and not success),
            notices=notices,
            false_notices=notices if not needs_owner else 0,
            missed_page=int(needs_owner and not notices),
        )
    finally:
        db.conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--all", action="store_true", help="include every individual trial")
    args = parser.parse_args()
    print("strategy", *FIELDS)
    for strategy in STRATEGIES:
        total = Counter()
        for scenario in SCENARIOS:
            for order in ORDERS:
                scores = trial(strategy, scenario, order)
                total.update(scores)
                if args.all:
                    print(strategy, scenario, order, *(scores[k] for k in FIELDS))
        print(strategy, *(total[k] for k in FIELDS))


if __name__ == "__main__":
    main()

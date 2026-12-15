"""Recovery Pilot command line. Run 'python pilot.py demo' first."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from analyst import Analyst
from engine import decide, latest, run, undo
from lab import SCENARIOS, TUE, local, publish
from shadow import ORDERS, passes, producer

CRASH_CODE = 73


def status(db, verbose=False):
    with db.transaction():
        case = latest(db)
        print("Отчёт (дата, число продаж, копейки):", db.snapshot()["report"])
        if not case:
            print("Журнал инцидентов пока пуст.")
            return
        print(
            f"#{case.id} {case.stage} | план: {case.state.get('plan', 'не выбран')} | "
            f"записей в журнале действий: {db.rows('SELECT count(*) FROM actions')[0][0]}"
        )
        for event, raw in db.rows(
            "SELECT event,payload FROM history WHERE case_id=? ORDER BY seq", (case.id,)
        ):
            data = json.loads(raw)
            if event == "probe":
                p = data["proposal"]
                print(f"  {p['provider']} → {p['probe']}: {p['reason']}")
            elif event == "shadow":
                for plan, trials in data.items():
                    if passes(data, plan):
                        print(f"  {plan}: {len(trials)}/{len(trials)}")
                    else:
                        order = next(order for order in ORDERS if trials[order]["errors"])
                        print(f"  {plan}: отклонён ({order}) — {trials[order]['errors'][0]}")
            elif event in ("plan_verified", "plan_rejected"):
                print(f"  {event}: {data['reason']}")
        if case.stage in ("needs_owner", "escalated"):
            kind = "decision" if case.stage == "needs_owner" else "escalation"
            for row in db.rows(
                "SELECT body FROM notices WHERE case_id=? AND kind=?", (case.id, kind)
            ):
                print(row[0])
        if verbose:
            for row in db.rows("SELECT * FROM history ORDER BY case_id,seq"):
                print(*row)


def simulate(db, event):
    """Manual fault injection. These fixture controls are not model tools."""
    with db.transaction():
        if event == "gap":
            db.sql("DELETE FROM facts WHERE day=? AND sale='A102'", (TUE,))
            publish(db, TUE)
        elif event == "seal":
            db.sql("UPDATE runs SET sealed=1 WHERE day=?", (TUE,))
        elif event == "next-sale":
            producer(db)
        elif event == "stale":
            db.sql("UPDATE report SET n=1,cents=12000 WHERE day=?", (TUE,))
        else:
            raise ValueError("Unknown fixture event")
        db.bump()


def demo():
    """Exercise the same CLI as a user, including an actual abrupt worker exit."""
    with tempfile.TemporaryDirectory() as directory:

        def invoke(name, *args, expect=0, quiet=False):
            cmd = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--db",
                str(Path(directory) / name),
                *args,
            ]
            result = subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL if quiet else None)
            if result.returncode != expect:
                raise RuntimeError(f"{args}: unexpected return code {result.returncode}")

        print("1. Открытый отчёт. Инъекция сбоя после COMMIT.", flush=True)
        invoke("auto.sqlite", "init", "gap")
        invoke("auto.sqlite", "run", "--crash-after-commit", expect=CRASH_CODE)
        invoke("auto.sqlite", "status")
        print("Новый процесс подхватит отложенную сверку.", flush=True)
        invoke("auto.sqlite", "run", "--wait", quiet=True)
        print("2. Закрытый отчёт. Симулируем решение владельца.", flush=True)
        invoke("owner.sqlite", "init", "closed", quiet=True)
        invoke("owner.sqlite", "run")
        db = local(Path(directory) / "owner.sqlite")
        try:
            case = latest(db)
            ticket = case.state["request"]
        finally:
            db.conn.close()
        invoke("owner.sqlite", "approve", "1", ticket, quiet=True)
        invoke("owner.sqlite", "run", "--wait", quiet=True)
        for name in ("auto.sqlite", "owner.sqlite"):
            db = local(Path(directory) / name)
            try:
                if latest(db).stage != "resolved" or db.rows("SELECT count(*) FROM actions") != [
                    [1]
                ]:
                    raise RuntimeError(f"Demo did not resolve {name}")
                print(name, "resolved | 1 действие |", db.snapshot()["report"])
            finally:
                db.conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="pilot.sqlite")
    commands = parser.add_subparsers(dest="cmd", required=True)
    commands.add_parser("init").add_argument("fixture", choices=SCENARIOS)
    commands.add_parser("status").add_argument("--verbose", action="store_true")
    commands.add_parser("demo")
    commands.add_parser("simulate").add_argument(
        "event", choices=("gap", "seal", "next-sale", "stale")
    )
    for action in ("approve", "deny", "undo"):
        sub = commands.add_parser(action)
        sub.add_argument("id", type=int)
        if action != "undo":
            sub.add_argument("token")
    for mode in ("run", "watch"):
        sub = commands.add_parser(mode)
        sub.add_argument("--model", help="local OpenAI-compatible model name")
        sub.add_argument("--port", type=int, default=11434)
        if mode == "run":
            sub.add_argument("--wait", action="store_true", help="wait for scheduled checks")
            sub.add_argument("--crash-after-commit", action="store_true")
    args = parser.parse_args()
    if args.cmd == "demo":
        return demo()
    db = local(args.db, getattr(args, "fixture", None))
    try:
        if args.cmd == "simulate":
            simulate(db, args.event)
        elif args.cmd in ("approve", "deny"):
            print(decide(db, args.id, args.token, args.cmd == "approve"))
        elif args.cmd == "undo":
            print(undo(db, args.id))
        elif args.cmd in ("run", "watch"):
            model = Analyst(args.model, args.port)
            while True:
                events = []
                for event in run(db, model):
                    events.append(event)
                    if event == "committed" and getattr(args, "crash_after_commit", False):
                        print("COMMIT завершён. Прерываю процесс до сверки.", flush=True)
                        os._exit(CRASH_CODE)
                if events:
                    print(" → ".join(events), flush=True)
                if args.cmd == "watch":
                    if events:
                        status(db)
                    time.sleep(1)
                    continue
                case = latest(db)
                if not (args.wait and case and case.stage in ("verify", "wait_source")):
                    break
                time.sleep(max(case.due - time.time(), 0.01))
        status(db, getattr(args, "verbose", False))
    finally:
        db.conn.close()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, sqlite3.Error) as error:
        sys.exit(f"Ошибка: {error}")
    except KeyboardInterrupt:
        sys.exit(130)

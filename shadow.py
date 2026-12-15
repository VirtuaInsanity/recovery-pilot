"""Compare real SQL outcomes, not plan names or model confidence."""

import sqlite3

from lab import DAYS, TUE, WAREHOUSE_DDL, WED, Lab, publish

PLANS = ("retry_append", "both", "day", "publish")
ALLOWED = ("day", "publish")
ORDERS = ("normal", "producer_first", "producer_last", "lost_ack")


def partition(snapshot, table, day):
    return [row for row in snapshot[table] if row[0] == day]


def total(rows):
    return [len(rows), sum(row[2] for row in rows)]


def problems(snapshot):
    """Independent contract: exact rows by key + consumer-visible count and total."""
    errors = []
    if any(
        day not in DAYS for table in ("source", "facts", "report") for day, *_ in snapshot[table]
    ):
        errors.append("Неизвестный период")
    for day in DAYS:
        src = partition(snapshot, "source", day)
        actual = partition(snapshot, "facts", day)
        output = partition(snapshot, "report", day)
        expected = [[day, *total(src)]]
        if not src:
            errors.append(f"{day}: нет контрольных данных")
        if src != actual:
            errors.append(f"{day}: ожидаются {src}, фактически {actual}")
        if output != expected:
            errors.append(f"{day}: ожидается отчёт {expected}, опубликовано {output}")
    return errors


def admissible(snapshot):
    """Only an isolated, well-understood gap in the synthetic Tuesday is repairable."""
    if [run[0] for run in snapshot["runs"]] != list(DAYS):
        return False
    if any(
        day not in DAYS for table in ("source", "facts", "report") for day, *_ in snapshot[table]
    ):
        return False
    if any(
        status != "success" or sealed != 1 or locked not in (0, 1)
        for _, status, sealed, locked in snapshot["runs"]
    ):
        return False
    if any(not partition(snapshot, "source", day) for day in DAYS):
        return False
    tue = partition(snapshot, "source", TUE)
    facts = partition(snapshot, "facts", TUE)
    # Don't erase unexpected, duplicated or conflicting entries.
    if len({row[1] for row in facts}) != len(facts) or any(row not in tue for row in facts):
        return False
    issues = problems(snapshot)
    return bool(issues) and all(issue.startswith(TUE) for issue in issues)


def repair(db, plan, image):
    """The only two writes available to the real executor. No free-form parameters."""
    if plan not in ALLOWED:
        raise ValueError("Shadow-only plan")
    if plan == "day":
        replace(db, TUE, image)
    else:
        publish(db, TUE)


def replace(db, day, image):
    db.sql("DELETE FROM facts WHERE day=?", (day,))
    for row in partition(image, "source", day):
        db.sql("INSERT INTO facts VALUES (?,?,?)", row)
    publish(db, day)


def replay(db, plan, image):
    if plan == "retry_append":
        # Replaying an append job after it committed some rows doubles revenue.
        for row in image["source"]:
            db.sql("INSERT INTO facts VALUES (?,?,?)", row)
        for day in DAYS:
            publish(db, day)
    elif plan == "both":
        for day in DAYS:
            replace(db, day, image)
    else:
        repair(db, plan, image)


def producer(db):
    """A normal Wednesday writer makes progress while we are planning."""
    key = "B203"
    while db.rows("SELECT 1 FROM source WHERE day=? AND sale=?", (WED, key)):
        key += "a"
    for table in ("source", "facts"):
        db.sql(f"INSERT INTO {table} VALUES (?,?,?)", (WED, key, 6000))
    publish(db, WED)


def simulate(snapshot, plan, order):
    """One fresh, isolated SQL copy per trial. Never calls the main database."""
    clone = Lab(sqlite3.connect(":memory:", isolation_level=None))
    try:
        for statement in WAREHOUSE_DDL:
            clone.sql(statement)
        clone.sql("INSERT INTO lab VALUES ('shadow',1)")
        for table in ("runs", "source", "facts", "report"):
            for row in snapshot[table]:
                slots = ",".join("?" for value in row)
                clone.sql(f"INSERT INTO {table} VALUES ({slots})", row)
        if order == "producer_first":
            producer(clone)
        replay(clone, plan, snapshot)
        if order == "producer_last":
            producer(clone)
        if order == "lost_ack":
            replay(clone, plan, snapshot)
        result = clone.snapshot()
        return {"report": result["report"], "errors": problems(result)}
    finally:
        clone.conn.close()


def compare(snapshot):
    return {plan: {order: simulate(snapshot, plan, order) for order in ORDERS} for plan in PLANS}


def passes(trials, plan):
    return plan in PLANS and all(not trials[plan][order]["errors"] for order in ORDERS)


def permitted(snapshot, plan):
    # Enforce least scope even if the model prefers a broader valid rebuild.
    expected = (
        "publish"
        if partition(snapshot, "facts", TUE) == partition(snapshot, "source", TUE)
        else "day"
    )
    return admissible(snapshot) and plan in ALLOWED and plan == expected


def prove(snapshot, plan):
    # Fresh sandbox runs instead of trusting a persisted verdict or owner approval.
    return permitted(snapshot, plan) and passes(compare(snapshot), plan)

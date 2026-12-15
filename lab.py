"""A tiny warehouse. All amounts are integer kopecks; a 'report' is a real table."""

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

TUE = "2026-01-06"
WED = "2026-01-07"
DAYS = (TUE, WED)
SCENARIOS = ("gap", "closed", "stale", "late", "unknown", "healthy")
MARKER = "recovery-pilot:sandbox:v1"

# No scheduler metadata or production credentials. A green run != correct data.
WAREHOUSE_DDL = [
    "CREATE TABLE lab(marker TEXT PRIMARY KEY, rev INTEGER NOT NULL)",
    """CREATE TABLE runs(day TEXT PRIMARY KEY, dag_status TEXT NOT NULL,
       sealed INTEGER NOT NULL, locked INTEGER NOT NULL)""",
    """CREATE TABLE source(day TEXT NOT NULL, sale TEXT NOT NULL, cents INTEGER NOT NULL,
       PRIMARY KEY(day,sale))""",
    # This models a legacy append-only job without a business key constraint.
    "CREATE TABLE facts(day TEXT NOT NULL, sale TEXT NOT NULL, cents INTEGER NOT NULL)",
    "CREATE TABLE report(day TEXT PRIMARY KEY, n INTEGER NOT NULL, cents INTEGER NOT NULL)",
]

DDL = WAREHOUSE_DDL + [
    """CREATE TABLE cases(id INTEGER PRIMARY KEY, stage TEXT NOT NULL, due BIGINT NOT NULL,
       snapshot TEXT NOT NULL, state TEXT NOT NULL, version INTEGER NOT NULL)""",
    """CREATE TABLE history(case_id INTEGER, seq INTEGER, event TEXT NOT NULL,
       payload TEXT NOT NULL, PRIMARY KEY(case_id,seq))""",
    """CREATE TABLE notices(episode INTEGER, kind TEXT, case_id INTEGER, body TEXT NOT NULL,
       PRIMARY KEY(episode,kind))""",
    """CREATE TABLE actions(case_id INTEGER PRIMARY KEY, plan TEXT NOT NULL,
       before_image TEXT NOT NULL, post_hash TEXT NOT NULL, undone INTEGER NOT NULL)""",
]


def pack(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(obj):
    return hashlib.sha256(pack(obj).encode()).hexdigest()


class Lab:
    """Explicit transactions. A single lab has exactly one pipeline to serialize."""

    def __init__(self, connection, postgres=False):
        self.conn = connection
        self.pg = postgres

    def sql(self, statement, params=()):
        if self.pg:
            statement = statement.replace("?", "%s")
        return self.conn.execute(statement, params)

    def rows(self, statement, params=()):
        return [list(row) for row in self.sql(statement, params).fetchall()]

    @contextmanager
    def transaction(self, creating=False):
        self.sql("BEGIN" if self.pg else "BEGIN IMMEDIATE")
        try:
            if not creating:
                lock = " FOR UPDATE" if self.pg else ""
                if self.rows("SELECT marker FROM lab" + lock) != [[MARKER]]:
                    raise ValueError("Not a Recovery Pilot lab")
            yield
            self.sql("COMMIT")
        except BaseException:
            self.sql("ROLLBACK")
            raise

    def seed(self, scenario, *, with_report=True):
        if scenario not in SCENARIOS:
            raise ValueError("Unknown fixture")
        with self.transaction(creating=True):
            for statement in DDL:
                self.sql(statement)
            self.sql("INSERT INTO lab VALUES (?,1)", (MARKER,))
            for day in DAYS:
                sealed = int(day == WED or scenario not in ("late", "unknown"))
                locked = int(day == TUE and scenario == "closed")
                self.sql("INSERT INTO runs VALUES (?,'success',?,?)", (day, sealed, locked))
            for day, sale, amount in [
                (TUE, "A101", 12000),
                (TUE, "A102", 8000),
                (WED, "B201", 35000),
                (WED, "B202", 15000),
            ]:
                self.sql("INSERT INTO source VALUES (?,?,?)", (day, sale, amount))
                if day == WED or sale == "A101" or scenario in ("healthy", "stale"):
                    self.sql("INSERT INTO facts VALUES (?,?,?)", (day, sale, amount))
            if with_report:
                for day in DAYS:
                    publish(self, day)
            if scenario == "stale":
                self.sql("UPDATE report SET n=1,cents=12000 WHERE day=?", (TUE,))
            if scenario == "unknown":
                self.sql("DELETE FROM source WHERE day=?", (TUE,))

    def snapshot(self):
        return {
            "rev": self.rows("SELECT rev FROM lab")[0][0],
            "runs": self.rows("SELECT * FROM runs ORDER BY day"),
            "source": self.rows("SELECT * FROM source ORDER BY day,sale"),
            "facts": self.rows("SELECT * FROM facts ORDER BY day,sale,cents"),
            "report": self.rows("SELECT * FROM report ORDER BY day"),
        }

    def bump(self):
        self.sql("UPDATE lab SET rev=rev+1")


def local(path, scenario=None):
    """Never initialize over an existing file; existing labs must carry our marker."""
    path = Path(path)
    if scenario is not None:
        with path.open("xb"):
            pass
    if not path.is_file() or path.is_symlink():
        raise ValueError("Run init first; use a regular file")
    lab = Lab(
        sqlite3.connect(
            path.resolve().as_uri() + "?mode=rw", uri=True, isolation_level=None, timeout=15
        )
    )
    try:
        if scenario is not None:
            lab.seed(scenario)
        with lab.transaction():
            pass
        return lab
    except BaseException:
        lab.conn.close()
        raise


def publish(db, day):
    db.sql("DELETE FROM report WHERE day=?", (day,))
    db.sql(
        """INSERT INTO report SELECT ?,COUNT(*),COALESCE(SUM(cents),0)
              FROM facts WHERE day=?""",
        (day, day),
    )


def restore_day(db, image):
    db.sql("DELETE FROM facts WHERE day=?", (TUE,))
    db.sql("DELETE FROM report WHERE day=?", (TUE,))
    for table in ("facts", "report"):
        for row in image[table]:
            if row[0] == TUE:
                db.sql(f"INSERT INTO {table} VALUES (?,?,?)", row)

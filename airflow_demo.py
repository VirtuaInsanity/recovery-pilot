"""Optional end-to-end rehearsal: an actual Airflow DAG and a throwaway PostgreSQL.

No DSN or credentials are accepted. No scheduler, webserver, Docker or cloud account.
"""

import os
import secrets
import socket
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier

from engine import latest, run
from lab import DAYS, TUE, WED, Lab, publish
from pilot import status
from shadow import problems


@contextmanager
def temporary_postgres(root):
    import pgserver
    import psycopg

    data = root / "pgdata"
    secret = secrets.token_urlsafe()
    password_file = root / "bootstrap"
    password_file.write_text(secret)
    pgserver.initdb(
        [
            "-U",
            "pilot",
            "-A",
            "scram-sha-256",
            "--pwfile",
            str(password_file),
            "-E",
            "UTF8",
            "--no-locale",
        ],
        pgdata=data,
    )
    password_file.unlink()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    pgserver.pg_ctl(["-w", "-o", f"-h 127.0.0.1 -k '' -p {port}", "start"], pgdata=data)

    @contextmanager
    def connect():
        with psycopg.connect(
            host="127.0.0.1",
            hostaddr="127.0.0.1",
            port=port,
            user="pilot",
            password=secret,
            dbname="postgres",
            autocommit=True,
        ) as conn:
            yield Lab(conn, postgres=True)

    try:
        yield connect
    finally:
        pgserver.pg_ctl(["-w", "-m", "fast", "stop"], pgdata=data)


def green_dag(connect):
    import airflow
    from airflow.operators.python import PythonOperator
    from airflow.utils import db

    db.initdb()

    def ingest():
        with connect() as lab:
            lab.seed("gap", with_report=False)
            # The embedded scheduler's actual outcome is recorded after DAG.test().
            with lab.transaction():
                lab.sql("UPDATE runs SET dag_status='running'")

    def build_report():
        with connect() as lab, lab.transaction():
            for day in DAYS:
                publish(lab, day)

    date = datetime(2026, 1, 7, tzinfo=timezone.utc)
    with airflow.DAG("synthetic_sales", schedule=None, start_date=date, catchup=False) as dag:
        load = PythonOperator(task_id="ingest", python_callable=ingest)
        output = PythonOperator(task_id="report", python_callable=build_report)
        load >> output
    result = dag.test(execution_date=date)
    if result.state != "success":
        raise RuntimeError(f"DAG failed: {result.state}")
    with connect() as lab, lab.transaction():
        lab.sql("UPDATE runs SET dag_status=?", (str(result.state),))
        lab.bump()
        print(
            "Airflow",
            airflow.__version__,
            "DAG:",
            result.state,
            "| PostgreSQL",
            lab.rows("SHOW server_version")[0][0],
        )
        print("Перед расследованием:", lab.snapshot()["report"])


def check_workers(connect):
    start = Barrier(2)

    def worker():
        with connect() as lab:
            start.wait(timeout=10)
            return list(run(lab, now=100))

    with ThreadPoolExecutor(2) as pool:
        workers = [pool.submit(worker) for _ in range(2)]
        events = [event for task in workers for event in task.result()]
    with connect() as lab:
        if events.count("committed") != 1 or latest(lab).stage != "verify":
            raise RuntimeError(f"Expected a single committed repair, saw {events}")
        if list(run(lab, now=101)) != ["verified"]:
            raise RuntimeError("Downstream verification failed")
        image = lab.snapshot()
        status(lab)
        if (
            image["report"] != [[TUE, 2, 20000], [WED, 2, 50000]]
            or problems(image)
            or lab.rows("SELECT count(*) FROM actions") != [[1]]
        ):
            raise RuntimeError("Incorrect report or duplicate action")
        print("PASS: PostgreSQL, 2 workers, 1 action, downstream verified.")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        # Do not reuse the caller's scheduler, secrets backend, settings or database.
        for key in list(os.environ):
            if key.startswith(("AIRFLOW_", "PG")):
                del os.environ[key]
        from cryptography.fernet import Fernet

        os.environ.update(
            AIRFLOW__CORE__FERNET_KEY=Fernet.generate_key().decode(),
            AIRFLOW_HOME=str(tmp / "airflow"),
            AIRFLOW__CORE__LOAD_EXAMPLES="False",
            AIRFLOW__LOGGING__LOGGING_LEVEL="ERROR",
            XDG_RUNTIME_DIR=folder,
        )
        with temporary_postgres(tmp) as connect:
            green_dag(connect)
            check_workers(connect)

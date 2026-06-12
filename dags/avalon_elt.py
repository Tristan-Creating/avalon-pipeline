"""Avalon ELT — orchestrates the warehouse rebuild every 15 minutes.

Flow:
    check_source_freshness  → warn (never block) if no event landed recently
    dbt_build               → models + schema tests + singular tests, in DAG order
    record_run_metrics      → row counts & DLQ depth into ops.pipeline_runs
                              (the Grafana SQL datasource reads this table)

Design notes:
- `dbt build` runs tests *with* the models: a failing data-quality test fails
  the task, Airflow retries, and the run is visibly red — quality gates are
  part of the pipeline, not an afterthought.
- The streaming path (Kafka consumer) runs continuously and is NOT scheduled
  here; this DAG only transforms what has already landed.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_DIR = os.getenv("DBT_DIR", "/opt/airflow/dbt")
DBT_ENV = {
    "AVALON_DB_HOST": os.getenv("AVALON_DB_HOST", "postgres"),
    "AVALON_DB_PORT": os.getenv("AVALON_DB_PORT", "5432"),
    "AVALON_DB_USER": os.getenv("AVALON_DB_USER", "avalon"),
    "AVALON_DB_PASSWORD": os.getenv("AVALON_DB_PASSWORD", "avalon_dev_password"),
    "AVALON_DB_NAME": os.getenv("AVALON_DB_NAME", "avalon"),
    "HOME": "/tmp",
}

OPS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id        TEXT PRIMARY KEY,
    finished_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    fact_rows     BIGINT NOT NULL,
    stream_events BIGINT NOT NULL,
    stream_share  NUMERIC(6, 4) NOT NULL,
    dq_status     TEXT NOT NULL
);
"""


def record_run_metrics(run_id: str) -> None:
    """Snapshot warehouse health after a successful build (for Grafana)."""
    import psycopg2

    dsn = (
        f"postgresql://{DBT_ENV['AVALON_DB_USER']}:{DBT_ENV['AVALON_DB_PASSWORD']}"
        f"@{DBT_ENV['AVALON_DB_HOST']}:{DBT_ENV['AVALON_DB_PORT']}/{DBT_ENV['AVALON_DB_NAME']}"
    )
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(OPS_DDL)
        cur.execute("SELECT count(*) FROM warehouse.fact_enrollments")
        fact_rows = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM staging.raw_enrollment_events")
        stream_events = cur.fetchone()[0]
        cur.execute(
            "SELECT count(*) FILTER (WHERE record_source = 'stream')::numeric"
            " / greatest(count(*), 1) FROM warehouse.fact_enrollments"
        )
        stream_share = cur.fetchone()[0]
        cur.execute(
            """
            INSERT INTO ops.pipeline_runs (run_id, fact_rows, stream_events, stream_share, dq_status)
            VALUES (%s, %s, %s, %s, 'pass')
            ON CONFLICT (run_id) DO UPDATE
                SET finished_at = now(), fact_rows = EXCLUDED.fact_rows,
                    stream_events = EXCLUDED.stream_events,
                    stream_share = EXCLUDED.stream_share, dq_status = 'pass'
            """,
            (run_id, fact_rows, stream_events, stream_share),
        )
    print(f"run {run_id}: {fact_rows} facts, {stream_events} staged events, {stream_share:.2%} from stream")


with DAG(
    dag_id="avalon_elt",
    description="Kafka landing zone + app schema → dbt star schema, with quality gates",
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["avalon", "elt", "dbt"],
) as dag:

    check_source_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command=f"dbt source freshness --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --no-use-colors",
        env=DBT_ENV,
        append_env=True,  # merge into the container env — never replace PATH
        # freshness warnings exit 0; only real errors (none configured) fail
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"dbt build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --no-use-colors",
        env=DBT_ENV,
        append_env=True,
    )

    record_metrics = PythonOperator(
        task_id="record_run_metrics",
        python_callable=record_run_metrics,
        op_kwargs={"run_id": "{{ run_id }}"},
    )

    check_source_freshness >> dbt_build >> record_metrics

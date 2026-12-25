"""Apache Airflow DAG template orchestrating the Medallion Lakehouse pipeline.

Drop this file into your Airflow `dags/` folder with the `lakehouse` package on PYTHONPATH
(or packaged into your Airflow worker image).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

try:
    from airflow.decorators import dag, task
    from airflow.utils.task_group import TaskGroup
except ImportError:  # pragma: no cover - optional dependency for local demo environments
    dag = None
    task = None
    TaskGroup = None

from lakehouse.pipeline import (
    build_gold_star_schema,
    connect_db,
    ingest_bronze,
    init_schema,
    process_silver_and_quarantine,
)
from lakehouse.quality import evaluate_quality_gates, write_reports

INPUT_DIR = Path("data/batches")
DB_PATH = Path("artifacts/lakehouse.db")
REPORT_DIR = Path("artifacts")


def on_pipeline_failure(context: dict) -> None:
    """Alerting hook (wire to Slack, PagerDuty, or DataOps AI Agent triage)."""
    task_instance = context.get("task_instance")
    dag_id = getattr(task_instance, "dag_id", "medallion_lakehouse_dq")
    task_id = getattr(task_instance, "task_id", "unknown")
    print(f"[ALERT] DAG={dag_id} task={task_id} failed — trigger incident triage.")


if dag is not None:

    @dag(
        dag_id="medallion_lakehouse_dq",
        schedule="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        default_args={
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
            "on_failure_callback": on_pipeline_failure,
        },
        tags=["data-engineering", "medallion", "data-quality"],
    )
    def medallion_lakehouse_dag():
        with TaskGroup(group_id="bronze_ingestion"):

            @task
            def load_raw_batches() -> list[dict]:
                conn = connect_db(DB_PATH)
                try:
                    init_schema(conn)
                    return ingest_bronze(conn, INPUT_DIR)
                finally:
                    conn.close()

            bronze_result = load_raw_batches()

        @task
        def transform_silver_and_quarantine(_batches: list[dict]) -> None:
            conn = connect_db(DB_PATH)
            try:
                process_silver_and_quarantine(conn)
            finally:
                conn.close()

        @task
        def publish_gold_star_schema() -> None:
            conn = connect_db(DB_PATH)
            try:
                build_gold_star_schema(conn)
            finally:
                conn.close()

        @task
        def enforce_dq_gates() -> dict:
            conn = connect_db(DB_PATH)
            try:
                report = evaluate_quality_gates(conn)
                write_reports(report, REPORT_DIR)
                if report["overall_status"] == "FAIL":
                    raise ValueError(f"Data quality gate failed: {report['checks']}")
                return report
            finally:
                conn.close()

        bronze_result >> transform_silver_and_quarantine(bronze_result) >> publish_gold_star_schema() >> enforce_dq_gates()

    medallion_lakehouse_dag()

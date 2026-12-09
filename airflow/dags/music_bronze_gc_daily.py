"""Airflow DAG: Daily Bronze MinIO stale .tmp garbage collection (UTC)."""
from __future__ import annotations

from datetime import timedelta

import pendulum

try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task

from batch.airflow_tasks import cleanup_bronze_stale_tmp


@dag(
    dag_id="music_bronze_gc_daily",
    description="Daily cleanup of stale .tmp files in Bronze MinIO storage (UTC).",
    schedule="15 3 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["batch", "bronze", "maintenance"],
)
def music_bronze_gc_daily():
    @task(queue="ingestion", retries=2, retry_delay=timedelta(minutes=2))
    def cleanup_bronze_stale_tmp_task() -> dict:
        return cleanup_bronze_stale_tmp()

    cleanup_bronze_stale_tmp_task()


music_bronze_gc_daily()

"""Airflow DAG: Daily backup of Data Lake, PostgreSQL, Redis, and HBase to external MinIO."""
from __future__ import annotations

from datetime import timedelta
import sys
from pathlib import Path

import pendulum

PROJECT_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = Path("/opt/airflow/app")
for root in (APP_ROOT, PROJECT_ROOT):
    if root.exists() and str(root) not in sys.path:
        sys.path.insert(0, str(root))

try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task

from scripts.backup import run_backup_from_env


@dag(
    dag_id="music_backup_daily",
    description="Daily backup of MinIO lake, PostgreSQL, Redis, and HBase to external Backup MinIO (UTC).",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["backup", "ops", "minio"],
)
def music_backup_daily():
    @task(queue="default", retries=2, retry_delay=timedelta(minutes=5))
    def run_daily_backup_task() -> dict:
        return run_backup_from_env()

    run_daily_backup_task()


music_backup_daily()

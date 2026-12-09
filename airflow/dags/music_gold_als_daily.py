"""Airflow DAG: Daily Spark ALS Recommendations at 00:45 UTC+7 (Asia/Ho_Chi_Minh)."""
from __future__ import annotations

from datetime import timedelta

import pendulum

try:
    from airflow.sdk import Param, dag, get_current_context, task
except ImportError:
    from airflow.decorators import dag, task
    from airflow.models.param import Param
    from airflow.operators.python import get_current_context

from batch.airflow_tasks import run_gold_als


@dag(
    dag_id="music_gold_als_daily",
    description="Daily Spark ALS 7-day Top-20 recommendations refresh scheduled at 00:45 UTC+7 (Asia/Ho_Chi_Minh).",
    schedule="45 0 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    params={"force": Param(False, type="boolean")},
    tags=["batch", "gold", "als"],
)
def music_gold_als_daily():
    @task(queue="gold", retries=2, retry_delay=timedelta(minutes=5))
    def gold_als_recommendations_task() -> dict:
        ctx = get_current_context()
        params = ctx.get("params") or {}
        return run_gold_als(force=bool(params.get("force", False)))

    gold_als_recommendations_task()


music_gold_als_daily()

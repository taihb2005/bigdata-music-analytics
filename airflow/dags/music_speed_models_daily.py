"""Train the ALS and BPR models used by the speed layer."""
from __future__ import annotations

from datetime import timedelta

import pendulum

try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task

from batch.airflow_tasks import train_recommendation_models


@dag(
    dag_id="music_speed_models_daily",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["batch", "gold", "recommendation"],
)
def music_speed_models_daily():
    @task(
        queue="gold",
        retries=3,
        retry_delay=timedelta(minutes=1),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=10),
    )
    def train_models_task() -> dict:
        return train_recommendation_models()

    train_models_task()


music_speed_models_daily()

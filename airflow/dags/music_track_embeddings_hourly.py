"""Refresh track embeddings at minute 45 of each hour."""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="music_track_embeddings_hourly",
    schedule="45 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["batch", "embeddings"],
)
def music_track_embeddings_hourly():
    @task(queue="default", retries=3, retry_delay=timedelta(minutes=1), retry_exponential_backoff=True)
    def sync_track_embeddings():
        from batch.embeddings import run_from_env

        return run_from_env()

    sync_track_embeddings()


music_track_embeddings_hourly()

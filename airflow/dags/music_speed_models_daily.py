"""Train ALS/BPR for the speed API at 09:00 Vietnam time."""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="music_speed_models_daily",
    schedule="0 9 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["batch", "recommendations", "speed"],
)
def music_speed_models_daily():
    @task(queue="gold", retries=3, retry_delay=timedelta(minutes=1), retry_exponential_backoff=True)
    def train_speed_models():
        from batch.gold.recommendation.job import train_recommendation_models

        run = get_current_context()["dag_run"]
        return train_recommendation_models(run_epoch=int(run.start_date.timestamp()))

    train_speed_models()


music_speed_models_daily()

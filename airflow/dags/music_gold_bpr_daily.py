"""Publish the pretrained BPR model independently of the Spark ALS DAG."""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="music_gold_bpr_daily",
    schedule="45 0 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["batch", "gold", "bpr"],
)
def music_gold_bpr_daily():
    @task(queue="default", retries=2, retry_delay=timedelta(minutes=5))
    def publish_bpr():
        from batch.gold.bpr_job import refresh_bpr_recommendations

        return refresh_bpr_recommendations()

    publish_bpr()


music_gold_bpr_daily()

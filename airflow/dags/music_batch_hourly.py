"""Airflow DAG: Hourly Batch Pipeline (Producer -> Kafka -> Bronze -> Silver -> Gold -> Vacuum)."""
from __future__ import annotations

from datetime import timedelta

import pendulum

try:
    from airflow.sdk import dag, get_current_context, task
except ImportError:
    from airflow.decorators import dag, task
    from airflow.operators.python import get_current_context

from batch.airflow_tasks import (
    drain_kafka_to_bronze,
    ingest_user_shard,
    plan_producer_shards,
    run_bronze_to_silver,
    run_gold_analytics,
    vacuum_silver_tables,
)
from batch.bronze.producer.window import current_hour


def _resolve_trigger_time() -> int:
    ctx = get_current_context()
    dt = ctx.get("data_interval_end") or ctx.get("logical_date")
    if dt is not None:
        return int(dt.timestamp()) // 3600 * 3600
    return current_hour()


@dag(
    dag_id="music_batch_hourly",
    description="Hourly Last.fm batch ingestion, Kafka drain to Bronze, Silver Delta Lake cleaning, Gold analytics refresh, and delta-rs VACUUM (UTC).",
    schedule="0 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["batch", "bronze", "silver", "gold"],
)
def music_batch_hourly():
    @task(queue="ingestion")
    def plan_producer_shards_task() -> list[dict]:
        return plan_producer_shards(trigger_time=_resolve_trigger_time())

    @task(
        queue="ingestion",
        retries=5,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(seconds=300),
    )
    def ingest_user_shard_task(shard: dict) -> dict:
        return ingest_user_shard(shard)

    @task(queue="ingestion", retries=3, retry_delay=timedelta(seconds=30))
    def drain_kafka_to_bronze_task() -> dict:
        return drain_kafka_to_bronze()

    @task(queue="silver", retries=3, retry_delay=timedelta(seconds=60))
    def bronze_to_silver_task() -> dict:
        return run_bronze_to_silver(trigger_time=_resolve_trigger_time())

    @task(queue="silver", retries=2, retry_delay=timedelta(seconds=60))
    def vacuum_silver_tables_task() -> dict:
        return vacuum_silver_tables()

    @task(queue="gold", retries=2, retry_delay=timedelta(seconds=60))
    def gold_analytics_refresh_task() -> dict:
        return run_gold_analytics()

    shards = plan_producer_shards_task()
    ingested = ingest_user_shard_task.expand(shard=shards)
    drained = drain_kafka_to_bronze_task()
    silver = bronze_to_silver_task()
    vacuumed = vacuum_silver_tables_task()
    gold = gold_analytics_refresh_task()

    ingested >> drained >> silver >> gold >> vacuumed


music_batch_hourly()

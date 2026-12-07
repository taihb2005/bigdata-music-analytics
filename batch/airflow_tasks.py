"""Pure-Python task functions for Apache Airflow Batch DAGs (no airflow imports)."""
from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any

from batch.bronze.producer.config import Settings, load_users_from_file
from batch.bronze.producer.demo import DEMO_USER
from batch.bronze.producer.pipeline import (
    init_batch_run_dir,
    run_batch_window,
    split_users_into_shards,
)
from batch.bronze.producer.window import current_hour, window
from batch.common.config import _parse_user_statuses
from common.env import load_env, require_env_int

logger = logging.getLogger("batch.airflow_tasks")


def default_batch_workers() -> int:
    """Resolve number of parallel producer shards strictly from BATCH_PRODUCER_WORKERS."""
    load_env()
    return require_env_int("BATCH_PRODUCER_WORKERS", minimum=1)


def resolve_task_users(
    settings: Settings,
    *,
    demo: bool = False,
    users_file: str | None = None,
    statuses: str | tuple[str, ...] | list[str] | None = None,
    usernames: list[str] | tuple[str, ...] | None = None,
) -> tuple[tuple[str, ...], str]:
    """Resolve deduplicated Last.fm usernames and source file path for batch ingestion."""
    if demo:
        return (DEMO_USER,), ""
    if usernames is not None:
        resolved = tuple(dict.fromkeys(u.strip() for u in usernames if isinstance(u, str) and u.strip()))
        return resolved, str(users_file) if users_file is not None else ""

    if isinstance(statuses, str):
        parsed_statuses = _parse_user_statuses(statuses)
    elif statuses is not None:
        parsed_statuses = tuple(statuses)
    else:
        parsed_statuses = settings.user_statuses

    if users_file is not None:
        target_file = str(users_file)
        resolved = load_users_from_file(users_file, parsed_statuses)
    elif statuses is not None and str(settings.users_file).strip() not in ("", "."):
        target_file = str(settings.users_file)
        resolved = load_users_from_file(settings.users_file, parsed_statuses)
    else:
        target_file = "" if str(settings.users_file).strip() in ("", ".") else str(settings.users_file)
        resolved = settings.resolve_users()
    return resolved, target_file


def plan_producer_shards(
    trigger_time: int | None = None,
    *,
    demo: bool = False,
    users_file: str | None = None,
    statuses: str | None = None,
    workers: int | None = None,
) -> list[dict[str, Any]]:
    """Split resolved users into shards and initialize a shared producer run directory."""
    resolved_trigger = current_hour() if trigger_time is None else int(trigger_time)
    window(resolved_trigger)

    settings = Settings()
    usernames, target_file = resolve_task_users(
        settings,
        demo=demo,
        users_file=users_file,
        statuses=statuses,
    )
    if not usernames:
        raise ValueError("No users found in LASTFM_USERS_FILE or LASTFM_USERS")

    worker_count = max(1, int(workers)) if workers is not None else default_batch_workers()
    shards = split_users_into_shards(usernames, worker_count)
    directory, _ = init_batch_run_dir(
        usernames,
        resolved_trigger,
        demo=demo,
        settings=settings,
        total_shards=len(shards),
    )

    return [
        {
            "trigger_time": resolved_trigger,
            "demo": bool(demo),
            "users_file": target_file,
            "statuses": statuses,
            "usernames": list(shard_users),
            "run_dir": str(directory),
            "shard_index": idx,
            "total_shards": len(shards),
        }
        for idx, shard_users in enumerate(shards)
    ]


def ingest_user_shard(shard: dict[str, Any]) -> dict[str, Any]:
    """Crawl and immediately publish Kafka events for one producer shard."""
    settings = Settings()
    demo = bool(shard.get("demo", False))
    users_file = shard.get("users_file")
    statuses = shard.get("statuses")
    usernames = shard.get("usernames")
    resolved_users, target_file = resolve_task_users(
        settings,
        demo=demo,
        users_file=users_file,
        statuses=statuses,
        usernames=usernames,
    )
    if not resolved_users:
        raise ValueError("No users found in LASTFM_USERS_FILE or LASTFM_USERS")

    shard_index = int(shard.get("shard_index", 0))
    total_shards = int(shard.get("total_shards", 1))
    summary = run_batch_window(
        resolved_users,
        int(shard["trigger_time"]),
        publish=True,
        demo=demo,
        settings=settings,
        run_dir=shard.get("run_dir"),
        shard_index=shard_index,
        total_shards=total_shards,
    )
    summary["users_file"] = target_file
    summary["shard_index"] = shard_index
    summary["total_shards"] = total_shards
    return summary


def drain_kafka_to_bronze(max_empty_polls: int = 3) -> dict[str, Any]:
    """Drain Kafka topic records into Bronze MinIO .jsonl.gz files."""
    from batch.bronze.consumer.kafka_consumer import BatchConsumer
    from batch.common.config import BatchConsumerConfig

    config = BatchConsumerConfig.from_env_and_args()
    consumer = BatchConsumer(config=config)
    consumer.start(drain=True, max_empty_polls=max_empty_polls)
    return {
        "status": "drained",
        "topic": config.topic,
        "bucket": config.s3_bucket,
        "prefix": config.s3_prefix,
    }


def run_bronze_to_silver(trigger_time: int | None = None) -> dict[str, Any]:
    """Run Bronze -> Silver Delta Lake cleaning job for the target UTC hour window."""
    from batch.silver.job import BronzeToSilverJob

    target_trigger = current_hour() if trigger_time is None else int(trigger_time)
    window_start, window_end = window(target_trigger)
    logger.info(
        "Running Silver cleaning for window [%s, %s) (trigger_time=%s)",
        datetime.fromtimestamp(window_start, tz=timezone.utc).isoformat(),
        datetime.fromtimestamp(window_end, tz=timezone.utc).isoformat(),
        target_trigger,
    )
    report = BronzeToSilverJob().run()
    result = dict(report.to_dict())
    if report.minio_sync is not None:
        logger.info(
            "Silver pushed to MinIO endpoint=%s (uploaded_files=%s, skipped_files=%s)",
            report.minio_sync.get("endpoint"),
            report.minio_sync.get("uploaded_files"),
            report.minio_sync.get("skipped_files"),
        )
    result["target_trigger_time"] = target_trigger
    result["target_window_start"] = window_start
    result["target_window_end"] = window_end
    return result


def vacuum_silver_tables(
    retention_hours: int | None = None,
    dry_run: bool = False,
    include_quality: bool = True,
) -> dict[str, Any]:
    """Run Delta Lake VACUUM on Silver and Quality tables under FileLock."""
    from filelock import FileLock

    from batch.common.config import BatchSilverConfig

    config = BatchSilverConfig.from_env_and_args()
    eff_retention = config.vacuum_retention_hours if retention_hours is None else int(retention_hours)
    config.lock_file_path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(config.lock_file_path), timeout=60):
        if config.engine == "spark":
            from batch.silver.spark_delta_writer import SparkDeltaLakeManager

            manager = SparkDeltaLakeManager(config)
            try:
                report = manager.vacuum_silver_tables(
                    retention_hours=eff_retention,
                    dry_run=bool(dry_run),
                    include_quality=bool(include_quality),
                )
            finally:
                manager.close()
        else:
            from batch.silver.delta_writer import DeltaLakeManager

            report = DeltaLakeManager(config).vacuum_silver_tables(
                retention_hours=eff_retention,
                dry_run=bool(dry_run),
                include_quality=bool(include_quality),
            )
    logger.info(
        "Completed Silver VACUUM (engine=%s, retention_hours=%s, dry_run=%s, total_deleted_files=%s)",
        config.engine,
        report["retention_hours"],
        report["dry_run"],
        report["total_deleted_files"],
    )
    return report


def run_gold_analytics() -> dict[str, Any]:
    """Refresh Gold analytics Parquet tables in MinIO from the latest Silver snapshot."""
    from batch.gold.__main__ import SharedSparkHolder, run_once
    from batch.gold.catalog import Settings as GoldSettings
    from batch.gold.parquet import GoldStore

    base_settings = GoldSettings.from_env()
    analytics_store = GoldStore(base_settings)
    spark_holder = SharedSparkHolder(base_settings)
    try:
        return run_once("analytics", analytics_store, None, spark_holder, None)
    finally:
        spark_holder.close()


def run_gold_als(force: bool = False) -> dict[str, Any]:
    """Run daily Spark ALS 7-day Top-20 recommendations refresh."""
    from batch.common.config import AlsConfig
    from batch.gold.__main__ import SharedSparkHolder, run_once
    from batch.gold.catalog import Settings as GoldSettings

    als_settings = GoldSettings.for_als_recommendations()
    als_cfg = AlsConfig.from_env()
    spark_holder = SharedSparkHolder(als_settings)
    try:
        return run_once("als", None, als_settings, spark_holder, als_cfg, force=bool(force))
    finally:
        spark_holder.close()


def cleanup_bronze_stale_tmp() -> dict[str, Any]:
    """Clean up stale .tmp objects from Bronze MinIO storage."""
    from batch.common.config import BatchConsumerConfig
    from batch.datalake import MinioStorageClient

    config = BatchConsumerConfig.from_env_and_args()
    storage = MinioStorageClient(
        endpoint=config.minio_endpoint,
        access_key=config.minio_access_key,
        secret_key=config.minio_secret_key,
        secure=config.minio_secure,
    )
    deleted = storage.cleanup_stale_tmp(
        bucket=config.s3_bucket,
        prefix=config.s3_prefix,
        max_age_seconds=config.gc_max_age_seconds,
    )
    return {"deleted_count": len(deleted), "deleted": deleted}

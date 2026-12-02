from datetime import datetime, timezone
import logging
import os

from batch.bronze.producer.config import Settings, load_users_from_file
from batch.bronze.producer.demo import DEMO_USER
from batch.bronze.producer.kafka import KafkaDeliveryError
from batch.bronze.producer.lastfm import TemporaryAPIError
from batch.bronze.producer.pipeline import (
    init_batch_run_dir,
    run_batch_window,
    run_window,
    split_users_into_shards,
)
from batch.bronze.producer.window import current_hour, window
from batch.common.config import _parse_user_statuses

from .celery_app import app

logger = logging.getLogger("batch.scheduler.tasks")


def _default_batch_workers() -> int:
    raw = os.getenv("BATCH_PRODUCER_WORKERS") or os.getenv("CELERY_WORKER_CONCURRENCY") or "4"
    try:
        return max(1, int(raw))
    except ValueError:
        return 4


def _resolve_task_users(settings, demo=False, users_file=None, statuses=None, usernames=None):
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


@app.task(name="batch.bronze.producer.ingest_user_window", bind=True,
          autoretry_for=(TemporaryAPIError, KafkaDeliveryError),
          retry_backoff=True, retry_backoff_max=60, retry_jitter=True,
          retry_kwargs={"max_retries": 5}, acks_late=True, reject_on_worker_lost=True)
def ingest_user_window(self, username, trigger_time, demo=False):
    # Retry reuses these serialized arguments. Do not calculate 'now' here.
    return run_window(username, trigger_time, publish=True, demo=demo)


@app.task(name="batch.bronze.producer.ingest_batch_window", bind=True,
          autoretry_for=(TemporaryAPIError, KafkaDeliveryError),
          retry_backoff=True, retry_backoff_max=60, retry_jitter=True,
          retry_kwargs={"max_retries": 5}, acks_late=True, reject_on_worker_lost=True)
def ingest_batch_window(
    self,
    trigger_time,
    demo=False,
    users_file=None,
    statuses=None,
    usernames=None,
    run_dir=None,
    shard_index=0,
    total_shards=1,
):
    """Chạy thu thập và đẩy Kafka ngay sau từng user cho batch hoặc một shard trong batch."""
    settings = Settings()
    resolved_users, target_file = _resolve_task_users(
        settings, demo=demo, users_file=users_file, statuses=statuses, usernames=usernames
    )
    if not resolved_users:
        raise ValueError("No users found in LASTFM_USERS_FILE or LASTFM_USERS")
    summary = run_batch_window(
        resolved_users,
        trigger_time,
        publish=True,
        demo=demo,
        settings=settings,
        run_dir=run_dir,
        shard_index=shard_index,
        total_shards=total_shards,
    )
    summary["users_file"] = target_file
    summary["shard_index"] = shard_index
    summary["total_shards"] = total_shards
    return summary


@app.task(name="batch.bronze.producer.enqueue_hourly_users", bind=True,
          autoretry_for=(TemporaryAPIError, KafkaDeliveryError),
          retry_backoff=True, retry_backoff_max=60, retry_jitter=True,
          retry_kwargs={"max_retries": 5}, acks_late=True, reject_on_worker_lost=True)
def enqueue_hourly_users(self, trigger_time, demo=False, users_file=None, statuses=None, workers=None):
    """Đọc toàn bộ danh sách user từ file, chia thành tối đa 4 shard chạy song song trong 1 batch."""
    settings = Settings()
    usernames, target_file = _resolve_task_users(
        settings, demo=demo, users_file=users_file, statuses=statuses
    )
    if not usernames:
        raise ValueError("No users found in LASTFM_USERS_FILE or LASTFM_USERS")

    worker_count = max(1, int(workers)) if workers is not None else _default_batch_workers()
    shards = split_users_into_shards(usernames, worker_count)
    if len(shards) <= 1:
        summary = run_batch_window(
            shards[0] if shards else usernames,
            trigger_time,
            publish=True,
            demo=demo,
            settings=settings,
            total_shards=1,
        )
        summary["users_file"] = target_file
        return summary

    directory, _ = init_batch_run_dir(
        usernames,
        trigger_time,
        demo=demo,
        settings=settings,
        total_shards=len(shards),
    )
    task_ids = []
    for shard_idx, shard_users in enumerate(shards):
        async_result = ingest_batch_window.delay(
            trigger_time=trigger_time,
            demo=demo,
            users_file=target_file,
            statuses=statuses,
            usernames=shard_users,
            run_dir=str(directory),
            shard_index=shard_idx,
            total_shards=len(shards),
        )
        task_ids.append(async_result.id)

    return {
        "mode": "batch",
        "status": "dispatched",
        "trigger_time": trigger_time,
        "run_dir": str(directory),
        "usernames_count": len(usernames),
        "shards_total": len(shards),
        "shard_sizes": [len(s) for s in shards],
        "task_ids": task_ids,
        "users_file": target_file,
    }


@app.task(name="batch.silver.run_hourly_cleaning", bind=True,
          autoretry_for=(Exception,), dont_autoretry_for=(ValueError, TypeError),
          retry_backoff=True, retry_backoff_max=120, retry_jitter=True,
          retry_kwargs={"max_retries": 3}, acks_late=True, reject_on_worker_lost=True)
def run_hourly_cleaning(self, trigger_time=None):
    """Chạy job làm sạch Bronze -> Silver định kỳ mỗi giờ vào phút thứ 30 trên queue riêng, song song với crawl."""
    from batch.silver.job import BronzeToSilverJob

    target_trigger = current_hour() if trigger_time is None else int(trigger_time)
    window_start, window_end = window(target_trigger)
    logger.info(
        "Running Silver cleaning at :30 for previous hour window [%s, %s) (trigger_time=%s)",
        datetime.fromtimestamp(window_start, tz=timezone.utc).isoformat(),
        datetime.fromtimestamp(window_end, tz=timezone.utc).isoformat(),
        target_trigger,
    )
    report = BronzeToSilverJob().run()
    result = dict(report.to_dict())
    result["target_trigger_time"] = target_trigger
    result["target_window_start"] = window_start
    result["target_window_end"] = window_end
    return result


@app.task(name="batch.recommendation.train_models", bind=True,
          autoretry_for=(Exception,), retry_backoff=True, retry_backoff_max=600,
          retry_jitter=True, retry_kwargs={"max_retries": 3},
          acks_late=True, reject_on_worker_lost=True)
def train_recommendation_models(self, models=None, top_n=None):
    """Train ALS/BPR from Silver MinIO, publish Gold artifacts, and refresh speed Redis."""
    import tempfile
    import time
    from pathlib import Path

    from batch.common.config import MinioConfig
    from batch.datalake.storage import MinioStorageClient
    from batch.gold.recommendation.interactions import (
        MATRIX_COLUMNS,
        METADATA_COLUMNS,
        build_interaction_matrix_from_arrow,
        read_silver_table_from_minio,
        track_metadata_from_arrow,
    )
    from batch.gold.recommendation.trainer import train_model, write_artifact

    model_names = tuple(models or ("als", "bpr"))
    limit = int(top_n or os.getenv("RECOMMENDATION_TOP_N", "50"))
    minio = MinioConfig.from_env()
    storage = MinioStorageClient(
        endpoint=minio.endpoint, access_key=minio.access_key,
        secret_key=minio.secret_key, secure=minio.secure,
    )
    silver_bucket = os.getenv("MINIO_SILVER_BUCKET", "silver")
    silver_root = os.getenv("MINIO_SILVER_PREFIX", "").strip("/")
    silver_prefix = os.getenv("MINIO_RECOMMENDATION_PREFIX") or f"{silver_root + '/' if silver_root else ''}fact_listen"
    gold_bucket = os.getenv("MINIO_GOLD_BUCKET", "gold")
    gold_prefix = os.getenv("MINIO_GOLD_PREFIX", "recommendation").strip("/")

    # Đọc thẳng bản Delta hiện hành, chỉ các cột cần (không tải cả thư mục, không tạo dict cho từng dòng).
    columns = sorted(set(MATRIX_COLUMNS) | set(METADATA_COLUMNS))
    table = read_silver_table_from_minio(minio, bucket=silver_bucket, prefix=silver_prefix,
                                         columns=columns, storage=storage)
    matrix = build_interaction_matrix_from_arrow(
        table, weight_mode=os.getenv("RECOMMENDATION_WEIGHT_MODE", "log1p"))
    if not matrix.num_users or not matrix.num_items:
        raise ValueError("Silver chưa có interaction hợp lệ để train recommendation")

    from redis import Redis
    from stream.processing.model_scores import store_model_scores, store_track_metadata

    # Redis của speed có thể ở máy khác (qua Tailscale) với mật khẩu riêng.
    redis_url = os.getenv("SPEED_REDIS_URL", "redis://redis-speed:6379/0")
    redis_password = os.getenv("SPEED_REDIS_PASSWORD") or os.getenv("REDIS_PASSWORD")
    redis_client = Redis.from_url(redis_url, password=redis_password, decode_responses=True)
    redis_client.ping()
    storage.ensure_bucket(gold_bucket)
    default_iterations = {"als": "20", "bpr": "100"}
    summaries = []
    recommended_tracks: set[str] = set()
    with tempfile.TemporaryDirectory(prefix="recommendation-gold-") as temp_dir:
        for model_name in model_names:
            iterations = int(
                os.getenv(f"RECOMMENDATION_{model_name.upper()}_ITERATIONS")
                or os.getenv("RECOMMENDATION_ITERATIONS")
                or default_iterations.get(model_name, "20")
            )
            _, output_rows = train_model(
                matrix, model_name=model_name, factors=int(os.getenv("RECOMMENDATION_FACTORS", "64")),
                iterations=iterations, top_n=limit,
                num_threads=int(os.getenv("RECOMMENDATION_THREADS", "4")),
            )
            model_dir = Path(temp_dir) / model_name
            write_artifact(output_rows, model_dir, model_name=model_name, interactions=matrix)
            run_prefix = f"{gold_prefix}/{model_name}/{int(time.time())}"
            uploaded = []
            for path in model_dir.iterdir():
                object_name = f"{run_prefix}/{path.name}"
                storage.upload_file(gold_bucket, object_name, path, content_type="application/octet-stream")
                uploaded.append(object_name)
            store_model_scores(redis_client, output_rows, model=model_name)
            recommended_tracks.update(row["track_id"] for row in output_rows)
            summaries.append({"model": model_name, "iterations": iterations,
                              "rows": len(output_rows), "objects": uploaded})
    metadata_written = store_track_metadata(redis_client, track_metadata_from_arrow(table, recommended_tracks))
    return {"users": matrix.num_users, "items": matrix.num_items, "listens": table.num_rows,
            "metadata_written": metadata_written, "models": summaries}

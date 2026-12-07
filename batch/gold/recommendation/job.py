"""Publish the daily ALS/BPR recommendations used by the speed API."""
import os
import tempfile
from pathlib import Path

from redis import Redis

from batch.common.config import MinioConfig
from batch.datalake.storage import MinioStorageClient
from batch.gold.recommendation.interactions import (
    MATRIX_COLUMNS,
    METADATA_COLUMNS,
    build_interaction_matrix_from_arrow,
    read_silver_table_from_minio,
    track_metadata_from_arrow,
)
from batch.gold.recommendation.trainer import model_params_from_env, train_model, write_artifact
from stream.processing.model_scores import store_model_scores, store_track_metadata


def train_recommendation_models(run_epoch: int, models=None, top_n=None) -> dict:
    """Use the same Gold output paths for all attempts of an Airflow run."""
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
    gold_prefix = os.getenv("RECOMMENDATION_GOLD_PREFIX", "recommendation").strip("/")

    # Đọc thẳng bản Delta hiện hành, chỉ các cột cần (không tải cả thư mục, không tạo dict cho từng dòng).
    columns = sorted(set(MATRIX_COLUMNS) | set(METADATA_COLUMNS))
    table = read_silver_table_from_minio(minio, bucket=silver_bucket, prefix=silver_prefix,
                                         columns=columns, storage=storage)
    matrix = build_interaction_matrix_from_arrow(
        table, weight_mode=os.getenv("RECOMMENDATION_WEIGHT_MODE", "log1p"))
    if not matrix.num_users or not matrix.num_items:
        raise ValueError("Silver chưa có interaction hợp lệ để train recommendation")

    # Redis của speed có thể ở máy khác (qua Tailscale) với mật khẩu riêng.
    redis_url = os.getenv("SPEED_REDIS_URL", "redis://redis-speed:6379/0")
    redis_password = os.getenv("SPEED_REDIS_PASSWORD") or os.getenv("REDIS_PASSWORD")
    redis_client = Redis.from_url(redis_url, password=redis_password, decode_responses=True)
    redis_client.ping()
    storage.ensure_bucket(gold_bucket)
    summaries = []
    recommended_tracks: set[str] = set()
    with tempfile.TemporaryDirectory(prefix="recommendation-gold-") as temp_dir:
        for model_name in model_names:
            params = model_params_from_env(model_name)
            _, output_rows = train_model(
                matrix, model_name=model_name, top_n=limit,
                num_threads=int(os.getenv("RECOMMENDATION_THREADS", "4")), **params,
            )
            model_dir = Path(temp_dir) / model_name
            write_artifact(output_rows, model_dir, model_name=model_name, interactions=matrix)
            run_prefix = f"{gold_prefix}/{model_name}/{run_epoch}"
            uploaded = []
            # Readers can use the manifest once every data file for this model is present.
            for path in sorted(model_dir.iterdir(), key=lambda path: path.name == "_manifest.json"):
                object_name = f"{run_prefix}/{path.name}"
                storage.upload_file(gold_bucket, object_name, path, content_type="application/octet-stream")
                uploaded.append(object_name)
            store_model_scores(redis_client, output_rows, model=model_name)
            recommended_tracks.update(row["track_id"] for row in output_rows)
            summaries.append({"model": model_name, **params,
                              "rows": len(output_rows), "objects": uploaded})
    metadata_written = store_track_metadata(redis_client, track_metadata_from_arrow(table, recommended_tracks))
    return {"users": matrix.num_users, "items": matrix.num_items, "listens": table.num_rows,
            "metadata_written": metadata_written, "models": summaries}

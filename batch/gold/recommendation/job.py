"""Publish the daily ALS/BPR recommendations used by the speed API."""
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from redis import Redis

from batch.common.config import MinioConfig
from batch.datalake.storage import MinioStorageClient
from batch.gold.recommendation.interactions import (
    InteractionMatrix,
    MATRIX_COLUMNS,
    METADATA_COLUMNS,
    build_interaction_matrix_from_arrow,
    read_silver_table_from_minio,
    track_metadata_from_arrow,
)
from batch.gold.recommendation.trainer import model_params_from_env, train_model, write_artifact
from stream.processing.model_scores import store_model_scores, store_track_metadata


GOLD_BPR_TOP_N = 10


@dataclass
class ModelExport:
    model: Any
    interactions: InteractionMatrix
    rows: list[dict]
    report: dict
    scores_object: str


def train_and_export_model(model_name: str, run_epoch: int, top_n: int | None = None) -> ModelExport:
    """Fit one Silver snapshot and export its raw scores and display metadata together."""
    limit = int(os.getenv("RECOMMENDATION_TOP_N", "50")) if top_n is None else top_n
    if limit < 1:
        raise ValueError("RECOMMENDATION_TOP_N phải lớn hơn 0")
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

    params = model_params_from_env(model_name)
    train_limit = max(GOLD_BPR_TOP_N, limit) if model_name == "bpr" else limit
    model, rows = train_model(matrix, model_name=model_name, top_n=train_limit,
                              num_threads=int(os.getenv("RECOMMENDATION_THREADS", "4")), **params)
    metadata = track_metadata_from_arrow(table, {row["track_id"] for row in rows})
    for row in rows:
        row.update(metadata[row["track_id"]])

    storage.ensure_bucket(gold_bucket)
    run_prefix = f"{gold_prefix}/{model_name}/{run_epoch}"
    speed_rows = rows if train_limit == limit else [row for row in rows if row["rank"] <= limit]
    uploaded = []
    with tempfile.TemporaryDirectory(prefix="recommendation-gold-") as temp_dir:
        model_dir = Path(temp_dir)
        write_artifact(speed_rows, model_dir, model_name=model_name, interactions=matrix)
        for path in sorted(model_dir.iterdir(), key=lambda path: path.name == "_manifest.json"):
            object_name = f"{run_prefix}/{path.name}"
            storage.upload_file(gold_bucket, object_name, path, content_type="application/octet-stream")
            uploaded.append(object_name)
    report = {"users": matrix.num_users, "items": matrix.num_items, "listens": table.num_rows,
              "models": [{"model": model_name, **params, "rows": len(speed_rows), "objects": uploaded}]}
    return ModelExport(model, matrix, rows, report, f"{run_prefix}/{model_name}_recommendations.parquet")


def refresh_speed_scores(model_name, rows):
    redis_url = os.getenv("SPEED_REDIS_URL", "redis://redis-speed:6379/0")
    redis_password = os.getenv("SPEED_REDIS_PASSWORD") or os.getenv("REDIS_PASSWORD")
    redis_client = Redis.from_url(redis_url, password=redis_password, decode_responses=True)
    try:
        written = store_track_metadata(redis_client, {row["track_id"]: row for row in rows})
        store_model_scores(redis_client, rows, model=model_name, replace_all=model_name == "bpr")
        return written
    finally:
        redis_client.close()


def train_speed_als(run_epoch, top_n=None):
    export = train_and_export_model("als", run_epoch, top_n)
    export.report["metadata_written"] = refresh_speed_scores("als", export.rows)
    return export.report

"""Speed tự train ALS/BPR từ Silver và nạp điểm Top-N vào redis-speed (dùng để rerank gợi ý realtime).

Đọc `fact_listen` Silver từ MinIO của batch (chỉ đọc), train bằng đúng code của batch
(`batch/gold/recommendation`), ghi `rec:model:<als|bpr>:user:*` (TTL 7 ngày) và metadata các bài
được gợi ý mà speed chưa có. Không upload gì lên MinIO. Chạy hằng ngày (Task Scheduler/cron):

  python -m stream.tools.train_model_scores
  python -m stream.tools.train_model_scores --models bpr --redis-url redis://localhost:6380/0

Redis mặc định: SPEED_REDIS_URL, nếu không có thì redis://<REDIS_SPEED_BIND_IP>:<REDIS_SPEED_HOST_PORT>/0.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# implicit khuyên tắt threadpool của OpenBLAS (nếu không ALS chạy chậm hơn nhiều).
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")

from common.env import load_env  # noqa: E402

load_env()


def default_redis_url() -> str:
    if os.getenv("SPEED_REDIS_URL"):
        return os.environ["SPEED_REDIS_URL"]
    host = os.getenv("REDIS_SPEED_BIND_IP") or "localhost"
    if host in ("0.0.0.0", "::"):
        host = "localhost"
    return f"redis://{host}:{os.getenv('REDIS_SPEED_HOST_PORT', '6380')}/0"


def log(message: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


def train(redis_url: str, models: tuple[str, ...], top_n: int, ttl_days: int) -> dict:
    from redis import Redis

    from batch.common.config import MinioConfig
    from batch.datalake.storage import MinioStorageClient
    from batch.gold.recommendation.interactions import (
        MATRIX_COLUMNS, METADATA_COLUMNS, build_interaction_matrix_from_arrow,
        read_silver_table_from_minio, track_metadata_from_arrow,
    )
    from batch.gold.recommendation.trainer import model_params_from_env, train_model
    from stream.processing.model_scores import store_model_scores, store_track_metadata
    from stream.storage.redis_utils import redis_password

    client = Redis.from_url(redis_url, password=redis_password(), decode_responses=True)
    client.ping()  # hỏng Redis thì dừng trước khi tải Silver

    minio = MinioConfig.from_env()
    storage = MinioStorageClient(endpoint=minio.endpoint, access_key=minio.access_key,
                                 secret_key=minio.secret_key, secure=minio.secure)
    bucket = os.getenv("MINIO_SILVER_BUCKET", "silver")
    root = os.getenv("MINIO_SILVER_PREFIX", "").strip("/")
    prefix = os.getenv("MINIO_RECOMMENDATION_PREFIX") or f"{root + '/' if root else ''}fact_listen"
    started = time.time()
    log(f"đọc Silver {bucket}/{prefix} từ {minio.endpoint}")
    table = read_silver_table_from_minio(minio, bucket=bucket, prefix=prefix,
                                         columns=sorted(set(MATRIX_COLUMNS) | set(METADATA_COLUMNS)),
                                         storage=storage)
    matrix = build_interaction_matrix_from_arrow(table, weight_mode=os.getenv("RECOMMENDATION_WEIGHT_MODE", "log1p"))
    log(f"{table.num_rows} lượt nghe, {matrix.num_users} user x {matrix.num_items} bài ({time.time() - started:.0f}s)")
    if not matrix.num_users or not matrix.num_items:
        raise RuntimeError("Silver chưa có interaction hợp lệ để train")

    summary: dict = {"users": matrix.num_users, "items": matrix.num_items, "listens": table.num_rows, "models": []}
    recommended: set[str] = set()
    for name in models:
        params = model_params_from_env(name)
        started = time.time()
        _, rows = train_model(matrix, model_name=name, top_n=top_n,
                              num_threads=int(os.getenv("RECOMMENDATION_THREADS", "4")), **params)
        written = store_model_scores(client, rows, model=name, ttl_seconds=ttl_days * 86400)
        recommended.update(row["track_id"] for row in rows)
        log(f"{name}: ghi {written} điểm ({time.time() - started:.0f}s)")
        summary["models"].append({"model": name, **params, "rows": written})
    summary["metadata_written"] = store_track_metadata(client, track_metadata_from_arrow(table, recommended))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--redis-url", default=default_redis_url())
    parser.add_argument("--models", nargs="+", choices=("als", "bpr"), default=["als", "bpr"])
    parser.add_argument("--top-n", type=int, default=int(os.getenv("RECOMMENDATION_TOP_N", "50")))
    parser.add_argument("--ttl-days", type=int, default=7)
    args = parser.parse_args()
    summary = train(args.redis_url, tuple(args.models), args.top_n, args.ttl_days)
    log("xong")
    print(json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()

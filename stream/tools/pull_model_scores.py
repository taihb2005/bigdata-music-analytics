"""Kéo điểm ALS/BPR mới nhất mà batch đã train từ MinIO của batch và nạp vào redis-speed.

Batch (Airflow) train ALS/BPR hằng ngày và xuất mỗi lần chạy vào
`gold/<RECOMMENDATION_GOLD_PREFIX>/<als|bpr>/<epoch>/` (`<model>_recommendations.parquet`, `_manifest.json`
ghi cuối cùng nên có manifest là lần chạy đã xong). Speed chỉ ĐỌC MinIO của batch (qua Tailscale), nên batch
không cần mật khẩu hay cổng Redis của speed. Chạy hằng ngày sau giờ batch train (Task Scheduler/cron):

  python -m stream.tools.pull_model_scores
  python -m stream.tools.pull_model_scores --models bpr --redis-url redis://localhost:6380/0

TTL điểm tính từ lúc batch train (mặc định 7 ngày), không phải lúc kéo: batch ngừng train thì điểm cũ vẫn hết
hạn đúng hẹn và API tự lùi về điểm realtime. Lần chạy quá cũ (đã hết hạn) thì bỏ qua.
Redis mặc định: SPEED_REDIS_URL, nếu không có thì redis://<REDIS_SPEED_BIND_IP>:<REDIS_SPEED_HOST_PORT>/0.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.env import load_env  # noqa: E402
from stream.tools.train_model_scores import default_redis_url, log  # noqa: E402

load_env()

MANIFEST = "_manifest.json"


def latest_run(object_names, prefix: str) -> str | None:
    """Thư mục `<prefix>/<epoch>` mới nhất đã có _manifest.json (lần chạy hoàn tất), hoặc None."""
    epochs = []
    for name in object_names:
        rest = name[len(prefix):].strip("/").split("/")
        if len(rest) == 2 and rest[1] == MANIFEST and rest[0].isdigit():
            epochs.append(int(rest[0]))
    return f"{prefix.rstrip('/')}/{max(epochs)}" if epochs else None


def pull_model(storage, redis_client, *, bucket: str, prefix: str, model: str, ttl_days: int,
               now: float | None = None) -> dict:
    from stream.processing.model_scores import store_model_scores, store_track_metadata

    import pyarrow.parquet as pq

    model_prefix = f"{prefix.strip('/')}/{model}"
    run = latest_run((obj.object_name for obj in storage.list_objects(bucket, model_prefix + "/")), model_prefix)
    if run is None:
        return {"model": model, "status": "missing", "prefix": f"{bucket}/{model_prefix}"}
    epoch = int(run.rsplit("/", 1)[1])
    ttl = int(epoch + ttl_days * 86400 - (time.time() if now is None else now))
    if ttl <= 0:
        return {"model": model, "status": "expired", "run": run}
    manifest = json.loads(storage.get_object_bytes(bucket, f"{run}/{MANIFEST}"))
    data_name = manifest.get("recommendations") or f"{model}_recommendations.parquet"
    rows = pq.read_table(io.BytesIO(storage.get_object_bytes(bucket, f"{run}/{data_name}"))).to_pylist()
    if not rows:
        return {"model": model, "status": "empty", "run": run}
    # Metadata trước, điểm sau: API bỏ bài thiếu rec:track. Bản xuất cũ chưa có cột track/artist thì bỏ qua.
    metadata_written = store_track_metadata(redis_client, {row["track_id"]: row for row in rows})
    # replace_all: user không còn trong lần train mới thì xóa điểm cũ của họ (không để lẫn hai lần chạy).
    written = store_model_scores(redis_client, rows, model=model, ttl_seconds=ttl, replace_all=True)
    return {"model": model, "status": "loaded", "run": run, "rows": written, "users": manifest.get("users"),
            "ttl_hours": round(ttl / 3600, 1), "metadata_written": metadata_written}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--redis-url", default=default_redis_url())
    parser.add_argument("--models", nargs="+", choices=("als", "bpr"), default=["als", "bpr"])
    parser.add_argument("--ttl-days", type=int, default=7)
    args = parser.parse_args()

    from redis import Redis

    from batch.common.config import MinioConfig
    from batch.datalake.storage import MinioStorageClient
    from stream.storage.redis_utils import redis_password

    redis_client = Redis.from_url(args.redis_url, password=redis_password(), decode_responses=True)
    redis_client.ping()
    minio = MinioConfig.from_env()
    storage = MinioStorageClient(endpoint=minio.endpoint, access_key=minio.access_key,
                                 secret_key=minio.secret_key, secure=minio.secure)
    bucket = os.getenv("MINIO_GOLD_BUCKET", "gold")
    prefix = os.getenv("RECOMMENDATION_GOLD_PREFIX", "recommendation")
    log(f"đọc {bucket}/{prefix} từ {minio.endpoint}")
    results = []
    for model in args.models:
        started = time.time()
        result = pull_model(storage, redis_client, bucket=bucket, prefix=prefix, model=model, ttl_days=args.ttl_days)
        log(f"{model}: {result['status']} {result.get('run', '')} ({time.time() - started:.0f}s)")
        results.append(result)
    print(json.dumps(results, ensure_ascii=False), flush=True)
    # Báo lỗi (mã thoát khác 0) để Task Scheduler ghi nhận khi không nạp được model nào.
    if not any(result["status"] == "loaded" for result in results):
        sys.exit(1)


if __name__ == "__main__":
    main()

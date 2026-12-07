"""Load ALS/BPR Top-N Parquet rows into the speed Redis instance.

  python -m stream.tools.load_model_scores --file data/gold/als/als_recommendations.parquet --model als
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.processing.model_scores import store_model_scores  # noqa: E402
from stream.storage.redis_utils import redis_password  # noqa: E402


def read_rows(path: Path) -> list[dict[str, object]]:
    try:
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("Cần cài pyarrow để đọc recommendation artifact") from exc
    return pq.read_table(path).to_pylist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path, required=True, help="Parquet do batch recommendation xuất")
    parser.add_argument("--model", choices=("als", "bpr"), default="als")
    parser.add_argument("--redis-url", default=os.getenv("SPEED_REDIS_URL", "redis://localhost:6380/0"))
    parser.add_argument("--ttl-days", type=int, default=7)
    args = parser.parse_args()

    from redis import Redis

    client = Redis.from_url(args.redis_url, password=redis_password(), decode_responses=True)
    client.ping()
    rows = read_rows(args.file)
    count = store_model_scores(client, rows, model=args.model, ttl_seconds=args.ttl_days * 86400)
    print(f"Đã nạp {count} score {args.model.upper()} vào Redis", flush=True)


if __name__ == "__main__":
    main()

"""Nạp bù trạng thái gợi ý (đồ thị "nghe cùng nhau") từ lịch sử, thẳng vào Redis của speed.

Dùng khi Spark đã xử lý dữ liệu TRƯỚC khi có phần gợi ý, hoặc sau khi xóa Redis. Đọc cùng định dạng với
replay (file JSONL, hoặc thư mục các lần chạy của producer). Khử trùng bằng rec:seen:<event_id>, nên chạy
lại hay chạy song song với Spark không đếm dôi.

  python -m stream.tools.backfill_recs --file data/replay/bronze_team.jsonl
  python -m stream.tools.backfill_recs --file data/producer/runs --redis-url redis://localhost:6380/0
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.common.bronze_event import adapt_event  # noqa: E402
from stream.processing.realtime_store import analytics_values  # noqa: E402
from stream.processing.recommend_store import refresh_popular, update_recommendation_state  # noqa: E402
from stream.producer.replay_scrobbles import iter_events  # noqa: E402
from stream.storage.redis_utils import redis_password  # noqa: E402


def backfill(client, paths: list[Path], progress_every: int = 20000) -> dict[str, int]:
    stats = {"events": 0, "updated": 0, "skipped": 0}
    started = time.monotonic()
    for path in paths:
        for event in iter_events(path):
            stats["events"] += 1
            try:
                values = analytics_values(adapt_event(event))
            except (KeyError, TypeError, ValueError):
                stats["skipped"] += 1
                continue
            if update_recommendation_state(client, values):
                stats["updated"] += 1
            else:
                stats["skipped"] += 1
            if progress_every and stats["events"] % progress_every == 0:
                rate = stats["events"] / max(time.monotonic() - started, 1e-9)
                print(f"  {stats['events']} event ({rate:.0f}/giây), cập nhật {stats['updated']}", flush=True)
    refresh_popular(client, min_interval=0)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", type=Path, action="append", required=True,
                        help="file JSONL hoặc thư mục các lần chạy (dùng nhiều lần được)")
    parser.add_argument("--redis-url", default=os.getenv("SPEED_REDIS_URL", "redis://localhost:6380/0"))
    args = parser.parse_args()
    from redis import Redis

    client = Redis.from_url(args.redis_url, password=redis_password(), decode_responses=True)
    client.ping()
    stats = backfill(client, args.file)
    print(f"Xong: {stats['events']} event, cập nhật {stats['updated']}, bỏ qua {stats['skipped']} "
          "(trùng hoặc thiếu tên bài)", flush=True)


if __name__ == "__main__":
    main()

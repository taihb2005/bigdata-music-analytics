"""Tải tầng Bronze từ MinIO chung của nhóm về máy, gom thành một file JSONL để speed replay lịch sử.

Chỉ ĐỌC MinIO (list + get), không ghi gì lên đó. Kết nối lấy từ .env: MINIO_ENDPOINT, MINIO_ACCESS_KEY,
MINIO_SECRET_KEY, MINIO_SECURE (nên dùng tài khoản chỉ đọc).

Các bước:
  1. Liệt kê object `bronze/events/*.jsonl.gz` (lọc theo ngày ghi nếu có --since).
  2. Tải từng file về thư mục cache (bỏ qua file đã có đúng kích thước, nên chạy lại là tải tiếp phần còn thiếu).
  3. Đọc các file, chỉ giữ message schema "1.0", thu gọn còn các trường speed dùng (slim_event),
     khử trùng theo event_id (Bronze là at-least-once nên có bản trùng), xếp theo lúc nghe.
  4. Ghi ra một file JSONL; replay_scrobbles.py phát lại file này vào topic demo.

  python -m stream.tools.fetch_bronze                       # mặc định: data/replay/bronze_team.jsonl
  python -m stream.tools.fetch_bronze --since 2026-11-23 --max-files 50
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.common.bronze_event import is_bronze_event, slim_event  # noqa: E402
from stream.common.lastfm_client import load_dotenv  # noqa: E402


def iter_gz_events(paths: Iterable[Path]) -> Iterator[dict]:
    """Message trong các file .jsonl.gz; dòng hỏng thì bỏ qua (đã có DLQ ở batch)."""
    for path in paths:
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    continue


def build_replay_file(paths: Iterable[Path], out: Path) -> dict[str, int]:
    """Khử trùng theo event_id, thu gọn, xếp theo date.uts rồi ghi JSONL. Trả về thống kê."""
    kept: dict[str, tuple[int, str]] = {}
    total = skipped = 0
    for event in iter_gz_events(paths):
        total += 1
        try:
            uts = int(event["scrobble_event"]["date"]["uts"])
        except (KeyError, TypeError, ValueError):
            skipped += 1
            continue
        event_id = str(event.get("event_id") or "")
        if not is_bronze_event(event) or not event_id:
            skipped += 1
            continue
        if event_id not in kept:
            kept[event_id] = (uts, json.dumps(slim_event(event), ensure_ascii=False, separators=(",", ":")))
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as handle:
        for _uts, line in sorted(kept.values(), key=lambda item: item[0]):
            handle.write(line + "\n")
    tmp.replace(out)
    return {"messages": total, "unique": len(kept), "duplicates": total - skipped - len(kept), "skipped": skipped}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bucket", default=os.getenv("MINIO_BUCKET", "bronze"))
    parser.add_argument("--prefix", default="events/")
    parser.add_argument("--cache", type=Path, default=PROJECT_ROOT / "data" / "bronze_mirror")
    parser.add_argument("--out", type=Path, default=PROJECT_ROOT / "data" / "replay" / "bronze_team.jsonl")
    parser.add_argument("--since", help="chỉ lấy object ghi từ ngày này (YYYY-MM-DD, UTC)")
    parser.add_argument("--max-files", type=int, default=0, help="giới hạn số file (0 = tất cả)")
    parser.add_argument("--skip-download", action="store_true", help="chỉ dựng lại file JSONL từ cache")
    return parser.parse_args()


def main() -> None:
    load_dotenv()
    args = parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    if not args.skip_download:
        from minio import Minio

        client = Minio(
            os.environ["MINIO_ENDPOINT"],
            access_key=os.environ["MINIO_ACCESS_KEY"],
            secret_key=os.environ["MINIO_SECRET_KEY"],
            secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
        )
        since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc) if args.since else None
        objects = [
            obj for obj in client.list_objects(args.bucket, prefix=args.prefix, recursive=True)
            if obj.object_name.endswith(".jsonl.gz") and (since is None or obj.last_modified >= since)
        ]
        objects.sort(key=lambda obj: obj.last_modified)
        if args.max_files:
            objects = objects[: args.max_files]
        total_mb = sum(obj.size or 0 for obj in objects) / 1e6
        print(f"{len(objects)} file Bronze, {total_mb:.0f} MB (đã nén)", flush=True)
        started, done_mb = time.monotonic(), 0.0
        for index, obj in enumerate(objects, 1):
            target = args.cache / Path(obj.object_name).name
            if not (target.exists() and target.stat().st_size == obj.size):
                # Kết nối qua Tailscale relay đôi khi bị ngắt giữa chừng: thử lại vài lần rồi mới bỏ cuộc.
                for attempt in range(1, 6):
                    try:
                        client.fget_object(args.bucket, obj.object_name, str(target))
                        break
                    except Exception as exc:  # noqa: BLE001 - lỗi mạng của urllib3/minio có nhiều kiểu
                        if attempt == 5:
                            raise
                        wait = 5 * attempt
                        print(f"  lỗi tải {obj.object_name} ({type(exc).__name__}), thử lại sau {wait}s", flush=True)
                        time.sleep(wait)
                done_mb += (obj.size or 0) / 1e6
            if index % 25 == 0 or index == len(objects):
                rate = done_mb / max(time.monotonic() - started, 1e-9)
                print(f"  {index}/{len(objects)} file, tải mới {done_mb:.0f} MB ({rate * 1000:.0f} KB/s)", flush=True)
        paths = [args.cache / Path(obj.object_name).name for obj in objects]
    else:
        paths = sorted(args.cache.glob("*.jsonl.gz"))
    stats = build_replay_file(paths, args.out)
    size_mb = args.out.stat().st_size / 1e6
    print(f"Xong: {stats['unique']} lượt nghe (bỏ {stats['duplicates']} bản trùng, {stats['skipped']} dòng lỗi) "
          f"-> {args.out} ({size_mb:.0f} MB)", flush=True)


if __name__ == "__main__":
    main()

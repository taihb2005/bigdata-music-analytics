"""Sinh dữ liệu scrobble giả theo đúng schema "1.0" của producer batch, để thử nghiệm và đo tải.

Poll Last.fm thật chỉ cho khoảng 1 event mỗi giây hoặc ít hơn, không đủ để chứng minh thông lượng. Công cụ
này tạo log nhiều ngày, mỗi user có thể loại ưa thích RIÊNG cho từng thứ trong tuần, rồi dùng
stream/producer/replay_scrobbles.py để phát lại vào Kafka (topic events.demo.lastfm) với tốc độ tuỳ chọn.

Message giống hệt message producer batch gửi (batch/bronze/producer/schema.py): `source = "demo"`, có
`trigger_time` là giờ tròn ngay sau lúc nghe (cửa sổ một giờ của producer), kèm thời lượng bài và tag
(tag = thể loại), nên speed xử lý y như dữ liệu thật mà không gọi Last.fm.

  python -m stream.tools.gen_sample_events --users 30 --events 3000 --days 14
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.common.bronze_event import BRONZE_SCHEMA_VERSION, bronze_event_id  # noqa: E402

GENRES = ["rock", "pop", "jazz", "metal", "electronic", "hiphop", "classical", "folk"]


def build_catalog(rng: random.Random) -> dict[str, list[dict]]:
    """Mỗi thể loại có 6 nghệ sĩ, mỗi nghệ sĩ 2 album và 5 bài."""
    catalog: dict[str, list[dict]] = {}
    for genre in GENRES:
        entries = []
        for a in range(6):
            artist = f"{genre.title()} Artist {a}"
            for t in range(5):
                entries.append({"artist": artist, "album": f"{artist} Album {t % 2}", "track": f"{genre.title()} Song {a}-{t}",
                                "duration_ms": rng.randint(150, 330) * 1000})
        rng.shuffle(entries)
        catalog[genre] = entries
    return catalog


def _iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def make_event(name: str, entry: dict, genre: str, ts: int, rng: random.Random) -> dict:
    """Một message theo schema "1.0" của producer batch."""
    scrobble = {
        "name": entry["track"], "mbid": None, "loved": "1" if rng.random() < 0.05 else "0",
        "date": {"uts": str(ts), "text": datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%d %b %Y, %H:%M")},
        "image": [],
        "artist": {"name": entry["artist"], "mbid": None},
        "album": {"name": entry["album"], "mbid": None},
    }
    trigger = (ts // 3600 + 1) * 3600  # producer lấy trọn giờ [trigger − 3600, trigger)
    return {
        "schema_version": BRONZE_SCHEMA_VERSION,
        "event_id": bronze_event_id(name, scrobble),
        "source": "demo",
        "trigger_time": trigger,
        # Producer gửi vài phút sau khi cửa sổ đóng.
        "ingested_at": _iso(trigger + rng.randint(30, 400)),
        "metadata_errors": [],
        "scrobble_event": scrobble,
        "user_profile": {
            "id": None, "name": name, "realname": None, "country": None, "playcount": None,
            "artist_count": None, "track_count": None, "registered": None,
        },
        "track_metadata": {
            "duration": str(entry["duration_ms"]), "listeners": None, "playcount": None, "userplaycount": None,
            "toptags": {"tag": [{"name": genre}]}, "wiki": None,
        },
        "artist_metadata": {
            "stats": {"userplaycount": None}, "similar": {"artist": []},
            "tags": {"tag": [{"name": genre}]}, "bio": None,
        },
        "album_metadata": {"playcount": None, "userplaycount": None, "tracks": {"track": []}, "wiki": None},
    }


def generate(users: int, events: int, days: int, seed: int, end_ts: int | None = None) -> list[dict]:
    rng = random.Random(seed)
    catalog = build_catalog(rng)
    names = [f"user{index:03d}" for index in range(users)]
    favorite = {(name, dow): rng.choice(GENRES) for name in names for dow in range(1, 8)}
    end = int(end_ts if end_ts is not None else time.time())
    window = max(1, days) * 86400
    rows = []
    for _ in range(events):
        name = rng.choice(names)
        ts = end - rng.randint(60, window)
        dow = datetime.fromtimestamp(ts, tz=timezone.utc).isoweekday()
        genre = favorite[(name, dow)] if rng.random() < 0.7 else rng.choice(GENRES)
        rows.append(make_event(name, rng.choice(catalog[genre]), genre, ts, rng))
    rows.sort(key=lambda event: int(event["scrobble_event"]["date"]["uts"]))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--users", type=int, default=30)
    parser.add_argument("--events", type=int, default=3000)
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", type=Path, default=PROJECT_ROOT / "dataset" / "sample" / "scrobbles.jsonl")
    args = parser.parse_args()
    rows = generate(args.users, args.events, args.days, args.seed)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"Đã ghi {len(rows)} event của {args.users} user vào {args.out}")


if __name__ == "__main__":
    main()

"""Phát lại log scrobble (JSONL) vào Kafka với tốc độ tuỳ chọn, để demo và đo thông lượng/độ trễ.

Khác poll thật: không gọi Last.fm nên không bị giới hạn tốc độ API.

Topic mặc định: events.demo.lastfm. Spark speed layer đọc cả topic này, còn batch consumer thì không,
nên dữ liệu giả không lẫn vào tầng Bronze của batch. Đọc được cả message schema "1.0" của batch (do
stream/tools/gen_sample_events.py sinh ra) lẫn event định dạng cũ của speed.

Thời gian:
  - Mặc định giữ nguyên `date.uts` và `ingested_at` trong file (bộ sinh dữ liệu đã đặt độ trễ scrobble
    30–400 giây). Bản trước đặt ingested_at = lúc gửi, nên với log 14 ngày MỌI event đều bị coi là đến muộn.
  - --shift-to-now: dời cả log để event cuối rơi vào hiện tại (giữ khoảng cách giữa các event và độ trễ
    của từng event), rồi tính lại event_id. Dùng khi muốn xem top "5 phút/1 giờ gần nhất" như đang chạy thật.
    Với message batch, `trigger_time` được đặt lại về giờ tròn sau lúc nghe mới, và event_id tính theo
    công thức của producer batch (stream/common/bronze_event.py: bronze_event_id).

Nguồn: `source` được đặt thành "replay" (đổi bằng --source), nên Spark KHÔNG gửi yêu cầu metadata cho dữ
liệu giả (chỉ event source=lastfm mới cần). Phát lại log thật muốn có metadata thì dùng --source lastfm.

  python -m stream.tools.gen_sample_events --out dataset/sample/scrobbles.jsonl
  python stream/producer/replay_scrobbles.py --file dataset/sample/scrobbles.jsonl --rate 200 --shift-to-now

Demo bằng dữ liệu THẬT: --file trỏ vào thư mục data/producer/runs/ (producer batch lưu bản sao mỗi lần chạy).
Bài, nghệ sĩ, thời lượng, tag là thật; chỉ thời điểm được dời về hiện tại.

  python stream/producer/replay_scrobbles.py --file data/producer/runs --rate 5 --shift-to-now

Demo trực tiếp (--live): lấy N phút cuối của log và gửi đúng nhịp lúc nghe, lúc nghe = lúc gửi, nên tab
Thịnh hành 5 phút có dữ liệu ngay. 60 phút cuối của data/producer/runs ≈ 3.700 lượt, ~1 lượt/giây.

  python stream/producer/replay_scrobbles.py --file data/producer/runs --live --last-minutes 60
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from common.bronze_event import DEMO_TOPIC, bronze_event_id, event_username, is_bronze_event  # noqa: E402
from common.ids import make_event_id, make_track_id, normalize_text  # noqa: E402


def _parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def prepare_event(event: dict, offset_seconds: int = 0, source: str | None = "replay") -> dict:
    """Chuẩn bị một event để gửi lại.

    offset_seconds != 0: dời thời điểm nghe và ingested_at cùng một khoảng (giữ độ trễ), tính lại event_id
    theo cùng công thức với producer. source: ghi đè trường source (None/"" = giữ nguyên).
    """
    prepared = json.loads(json.dumps(event))  # bản sao sâu, không sửa event gốc
    if source:
        prepared["source"] = source
    if offset_seconds:
        scrobble = prepared.get("scrobble_event") or {}
        date = scrobble.get("date") or {}
        uts = int(date.get("uts")) + int(offset_seconds)
        date["uts"], date["text"] = str(uts), ""
        if is_bronze_event(prepared):
            _shift_bronze(prepared, scrobble, uts)
        else:
            if prepared.get("ingested_at"):
                moved = _parse_time(prepared["ingested_at"]).timestamp() + int(offset_seconds)
                prepared["ingested_at"] = datetime.fromtimestamp(moved, tz=timezone.utc).isoformat()
            track_id = make_track_id(
                normalize_text((scrobble.get("artist") or {}).get("name", "")), normalize_text(scrobble.get("name", ""))
            )
            prepared["event_id"] = make_event_id(str(prepared.get("user", "")).lower(), uts, track_id)
    if not prepared.get("ingested_at"):
        prepared["ingested_at"] = datetime.now(timezone.utc).isoformat()
    return prepared


def _shift_bronze(prepared: dict, scrobble: dict, uts: int) -> None:
    """Message batch sau khi dời lúc nghe: trigger_time = giờ tròn kế tiếp, giữ độ trễ ingested_at − trigger_time."""
    old_trigger = prepared.get("trigger_time")
    new_trigger = (uts // 3600 + 1) * 3600
    if prepared.get("ingested_at") and old_trigger is not None:
        delay = _parse_time(prepared["ingested_at"]).timestamp() - int(old_trigger)
        prepared["ingested_at"] = datetime.fromtimestamp(new_trigger + delay, tz=timezone.utc).isoformat()
    prepared["trigger_time"] = new_trigger
    prepared["event_id"] = bronze_event_id(event_username(prepared), scrobble)


def shift_to_now_offset(path: Path, now: float | None = None, limit: int = 0) -> int:
    """Khoảng dời (giây) để event có date.uts lớn nhất rơi vào lúc `now`."""
    latest = max((int(event["scrobble_event"]["date"]["uts"]) for event in iter_events(path, limit)), default=None)
    if latest is None:
        return 0
    return int(now if now is not None else time.time()) - latest


def _run_events(directory: Path) -> list[dict]:
    """Gộp mọi `events.jsonl` dưới thư mục (bản lưu các lần chạy của producer batch, data/producer/runs/).

    Bỏ `dead_letter.jsonl`. Các lần chạy có thể chồng nhau (chạy lại cùng một giờ), nên khử trùng theo
    event_id, rồi xếp theo lúc nghe để phát lại đúng thứ tự thời gian.
    """
    seen: dict[str, dict] = {}
    for file in sorted(directory.rglob("events.jsonl")):
        with file.open(encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    event = json.loads(line)
                    seen.setdefault(str(event.get("event_id") or len(seen)), event)
    return sorted(seen.values(), key=lambda event: int(event["scrobble_event"]["date"]["uts"]))


def iter_events(path: Path, limit: int = 0) -> Iterator[dict]:
    """Event từ một file JSONL, hoặc từ cả thư mục các lần chạy của producer batch."""
    if path.is_dir():
        events = _run_events(path)
        yield from (events[:limit] if limit else events)
        return
    with path.open(encoding="utf-8") as handle:
        for index, line in enumerate(handle):
            if limit and index >= limit:
                return
            if line.strip():
                yield json.loads(line)


def _uts(event: dict) -> int:
    return int(event["scrobble_event"]["date"]["uts"])


def last_minutes(events: list[dict], minutes: float) -> list[dict]:
    """Giữ các event trong `minutes` phút cuối của log (tính theo lúc nghe), xếp theo lúc nghe."""
    events = sorted(events, key=_uts)
    if not events or minutes <= 0:
        return events
    cutoff = _uts(events[-1]) - minutes * 60
    return [event for event in events if _uts(event) > cutoff]


def live_schedule(events: list[dict], start: float, speed: float = 1.0) -> Iterator[tuple[dict, int, float]]:
    """Chế độ live: event đầu rơi vào `start`, các event sau giữ khoảng cách gốc (chia cho `speed`).

    Trả về (event, offset_seconds để dời lúc nghe, thời điểm cần gửi). Gửi đúng lúc đó thì lúc nghe ≈ lúc
    gửi, nên cửa sổ 5 phút/1 giờ có dữ liệu ngay và tăng dần như đang chạy thật.
    """
    if not events:
        return
    first = _uts(events[0])
    for event in events:
        send_at = start + (_uts(event) - first) / speed
        yield event, int(send_at) - _uts(event), send_at


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", type=Path, default=PROJECT_ROOT / "dataset" / "sample" / "scrobbles.jsonl",
                        help="file JSONL, hoặc thư mục data/producer/runs/ (gộp các lần chạy thật của producer)")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    # Không lấy KAFKA_TOPIC từ .env: biến đó là topic thật của batch, ghi dữ liệu giả vào đó sẽ lẫn vào Bronze.
    parser.add_argument("--topic", default=DEMO_TOPIC)
    parser.add_argument("--rate", type=float, default=50.0, help="event/giây (0 = nhanh nhất có thể)")
    parser.add_argument("--limit", type=int, default=0, help="chỉ gửi N event đầu (0 = tất cả)")
    parser.add_argument("--shift-to-now", action="store_true",
                        help="dời cả log để event cuối rơi vào hiện tại (tính lại event_id)")
    parser.add_argument("--source", default="replay",
                        help="giá trị trường source (mặc định replay: không gọi metadata); rỗng = giữ nguyên")
    parser.add_argument("--live", action="store_true",
                        help="gửi theo đúng nhịp lúc nghe, lúc nghe = lúc gửi (bỏ qua --rate, --shift-to-now)")
    parser.add_argument("--last-minutes", type=float, default=0,
                        help="chỉ phát lại N phút cuối của log (0 = tất cả)")
    parser.add_argument("--speed", type=float, default=1.0, help="chế độ live: tua nhanh N lần (mặc định 1)")
    parser.add_argument("--save", type=Path,
                        help="ghi các event đã chọn (--last-minutes) ra file JSONL rồi thoát, không gửi Kafka")
    return parser.parse_args()


def save_events(args) -> None:
    events = last_minutes(list(iter_events(args.file, args.limit)), args.last_minutes)
    args.save.parent.mkdir(parents=True, exist_ok=True)
    with args.save.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False) + "\n")
    print(f"Đã ghi {len(events)} event vào {args.save}")


def _send_live(producer, args) -> int:
    events = last_minutes(list(iter_events(args.file, args.limit)), args.last_minutes)
    if not events:
        print("Không có event để phát lại")
        return 0
    span = (_uts(events[-1]) - _uts(events[0])) / max(args.speed, 1e-9)
    print(f"Live: {len(events)} event, kéo dài ~{span / 60:.0f} phút (x{args.speed:g}). Ctrl+C để dừng.", flush=True)
    sent = 0
    for event, offset, send_at in live_schedule(events, time.time(), max(args.speed, 1e-9)):
        delay = send_at - time.time()
        if delay > 0:
            time.sleep(delay)
        prepared = prepare_event(event, offset, args.source or None)
        prepared["ingested_at"] = datetime.now(timezone.utc).isoformat()
        producer.send(args.topic, key=event_username(event), value=prepared)
        sent += 1
        if sent % 100 == 0:
            print(f"đã gửi {sent}/{len(events)} event", flush=True)
    return sent


def main() -> None:
    args = parse_args()
    if args.save:
        save_events(args)
        return
    if args.live:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=[item.strip() for item in args.bootstrap_servers.split(",")],
            acks="all", linger_ms=20,
            key_serializer=lambda value: value.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        )
        try:
            sent = _send_live(producer, args)
            producer.flush(timeout=60)
            print(f"Xong: {sent} event")
        except KeyboardInterrupt:
            print("Đã dừng.")
        finally:
            try:
                producer.close(timeout=10)
            except KeyboardInterrupt:
                pass
        return
    offset = shift_to_now_offset(args.file, limit=args.limit) if args.shift_to_now else 0
    if offset:
        print(f"Dời log {offset / 86400:.2f} ngày để event cuối rơi vào hiện tại")
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=[item.strip() for item in args.bootstrap_servers.split(",")],
        acks="all",
        linger_ms=20,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
    )
    started = time.monotonic()
    sent = 0
    try:
        for event in iter_events(args.file, args.limit):
            producer.send(args.topic, key=event_username(event), value=prepare_event(event, offset, args.source or None))
            sent += 1
            if args.rate > 0:
                delay = started + sent / args.rate - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            if sent % 1000 == 0:
                print(f"đã gửi {sent} event ({sent / max(time.monotonic() - started, 1e-9):.0f}/giây)", flush=True)
        producer.flush(timeout=60)
    finally:
        producer.close(timeout=10)
    elapsed = max(time.monotonic() - started, 1e-9)
    print(f"Xong: {sent} event trong {elapsed:.1f}s ({sent / elapsed:.0f} event/giây)")


if __name__ == "__main__":
    main()

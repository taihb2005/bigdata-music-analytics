"""Đánh giá gợi ý thời gian thực: đoán bài user nghe TIẾP THEO (next-track prediction).

Giả lập đúng lúc chạy thật (prequential), không để dữ liệu tương lai lọt vào:
  1. Xếp mọi lượt nghe theo thời gian. Phần đầu (--train-ratio) chỉ nạp vào trạng thái gợi ý.
  2. Phần sau: trước mỗi lượt nghe, hỏi gợi ý top-k cho user đó bằng trạng thái HIỆN CÓ, xem bài user
     thật sự nghe có nằm trong top-k không; rồi mới nạp lượt nghe đó (như Spark làm).
  3. Chỉ chấm lượt nghe "đoán được": user đã có ít nhất một bài trong phiên, và bài sắp nghe KHÔNG nằm
     trong 50 bài user vừa nghe (gợi ý luôn bỏ bài vừa nghe, nên nghe lại không tính).

So sánh các cách tính điểm (cùng một trạng thái):
  popularity   chỉ bài thịnh hành 24 giờ (baseline)
  same_artist  chỉ bài của nghệ sĩ vừa nghe
  co_listen    chỉ đồ thị "nghe cùng nhau"
  blend        công thức đang dùng ở API

Chạy trên một database Redis RIÊNG (mặc định db 14 của redis-speed), xóa sạch db đó trước khi chạy,
không đụng dữ liệu API đang phục vụ (db 0).

  python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --max-evals 4000
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.common.bronze_event import adapt_event  # noqa: E402
from stream.processing.realtime_store import analytics_values  # noqa: E402
from stream.processing.recommend_store import (  # noqa: E402
    SESSION_MAX,
    item_ids,
    recommend,
    session_key,
    update_recommendation_state,
)
from stream.producer.replay_scrobbles import iter_events  # noqa: E402
from stream.storage.redis_utils import redis_password  # noqa: E402

METHODS = {
    "popularity": {"co": 0.0, "artist": 0.0, "pop": 1.0},
    "same_artist": {"co": 0.0, "artist": 1.0, "pop": 0.0},
    "co_listen": {"co": 1.0, "artist": 0.0, "pop": 0.0},
    "blend": {},
}


def grid_methods(artists=(0.0, 0.1, 0.3, 0.6), pops=(0.0, 0.05, 0.1, 0.3)) -> dict[str, dict[str, float]]:
    """Các baseline cộng mọi bộ trọng số kết hợp (co = 1) để dò trọng số tốt nhất."""
    methods = {name: weights for name, weights in METHODS.items() if name != "blend"}
    for artist in artists:
        for pop in pops:
            methods[f"blend_a{artist:g}_p{pop:g}"] = {"co": 1.0, "artist": artist, "pop": pop}
    return methods


def load_sorted(paths: list[Path]) -> list[dict[str, str]]:
    """Mọi lượt nghe (đã khử trùng theo event_id) dưới dạng analytics_values, xếp theo lúc nghe."""
    seen: dict[str, dict[str, str]] = {}
    for path in paths:
        for event in iter_events(path):
            try:
                values = analytics_values(adapt_event(event))
            except (KeyError, TypeError, ValueError):
                continue
            if values["event_id"] and values["username"] and item_ids(values):
                seen.setdefault(values["event_id"], values)
    return sorted(seen.values(), key=lambda v: (int(v["played_epoch"]), v["event_id"]))


def evaluate(client, rows: list[dict[str, str]], train_ratio: float = 0.8, k: int = 10,
             max_evals: int = 4000, progress_every: int = 500,
             methods: dict[str, dict[str, float]] | None = None) -> dict:
    methods = methods or METHODS
    split = int(len(rows) * train_ratio)
    for values in rows[:split]:
        update_recommendation_state(client, values)
    test = rows[split:]
    # Lấy mẫu đều trong phần test để giới hạn số lần chấm, nhưng VẪN nạp mọi lượt nghe.
    step = max(1, len(test) // max(1, max_evals * 3))
    totals = {name: {"hit@5": 0, "hit@10": 0, "mrr@10": 0.0, "ms": 0.0} for name in methods}
    evaluated = skipped_cold = skipped_repeat = 0
    for index, values in enumerate(test):
        if index % step == 0 and evaluated < max_evals:
            target = item_ids(values)[0]
            session = client.zrevrange(session_key(values["username"]), 0, SESSION_MAX - 1)
            if not session:
                skipped_cold += 1
            elif target in session:
                skipped_repeat += 1
            else:
                evaluated += 1
                for name, weights in methods.items():
                    started = time.perf_counter()
                    ranked = [item["track_id"] for item in
                              recommend(client, values["username"], k=k, weights=weights)["items"]]
                    totals[name]["ms"] += (time.perf_counter() - started) * 1000
                    if target in ranked:
                        rank = ranked.index(target) + 1
                        totals[name]["hit@10"] += 1
                        totals[name]["hit@5"] += rank <= 5
                        totals[name]["mrr@10"] += 1.0 / rank
                if progress_every and evaluated % progress_every == 0:
                    print(f"  đã chấm {evaluated} lượt nghe", flush=True)
        update_recommendation_state(client, values)
    results = {
        name: {
            "hit@5": round(t["hit@5"] / evaluated, 4) if evaluated else 0.0,
            "hit@10": round(t["hit@10"] / evaluated, 4) if evaluated else 0.0,
            "mrr@10": round(t["mrr@10"] / evaluated, 4) if evaluated else 0.0,
            "ms_per_request": round(t["ms"] / evaluated, 1) if evaluated else 0.0,
        }
        for name, t in totals.items()
    }
    return {
        "listens": len(rows), "train": split, "test": len(test), "evaluated": evaluated,
        "skipped_cold_start": skipped_cold, "skipped_repeat": skipped_repeat, "k": k,
        "test_from": datetime.fromtimestamp(int(test[0]["played_epoch"]), timezone.utc).isoformat() if test else None,
        "results": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", type=Path, action="append", required=True)
    parser.add_argument("--redis-url", default="redis://localhost:6380/14",
                        help="database RIÊNG cho đánh giá (sẽ bị xóa sạch); không dùng db 0")
    parser.add_argument("--train-ratio", type=float, default=0.8)
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--max-evals", type=int, default=4000)
    parser.add_argument("--out", type=Path, default=PROJECT_ROOT / "data" / "eval" / "recs.json")
    parser.add_argument("--keep", action="store_true", help="giữ lại dữ liệu trong db đánh giá")
    parser.add_argument("--grid", action="store_true", help="dò trọng số: chấm thêm nhiều bộ trọng số kết hợp")
    args = parser.parse_args()
    if args.redis_url.rstrip("/").endswith("/0") or args.redis_url.rstrip("/").count("/") < 3:
        raise SystemExit("Hãy chỉ định một database riêng, ví dụ redis://localhost:6380/14 (không dùng db 0)")
    from redis import Redis

    client = Redis.from_url(args.redis_url, password=redis_password(), decode_responses=True)
    client.flushdb()
    rows = load_sorted(args.file)
    print(f"{len(rows)} lượt nghe, nạp {int(len(rows) * args.train_ratio)} lượt đầu rồi chấm phần còn lại", flush=True)
    try:
        report = evaluate(client, rows, train_ratio=args.train_ratio, k=args.k, max_evals=args.max_evals,
                          methods=grid_methods() if args.grid else None)
    finally:
        if not args.keep:
            client.flushdb()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nChấm {report['evaluated']} lượt nghe (bỏ {report['skipped_cold_start']} chưa có phiên, "
          f"{report['skipped_repeat']} nghe lại), top-{report['k']}:")
    print(f"| Cách | Hit@5 | Hit@{report['k']} | MRR@{report['k']} | ms/lần |\n|---|---|---|---|---|")
    for name, r in sorted(report["results"].items(), key=lambda kv: (-kv[1]["mrr@10"], kv[0])):
        print(f"| {name} | {r['hit@5']:.1%} | {r['hit@10']:.1%} | {r['mrr@10']:.3f} | {r['ms_per_request']} |")
    print(f"\nKết quả: {args.out}")


if __name__ == "__main__":
    main()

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

Thước đo dài hạn (--horizon-days, mặc định 7; 0 = tắt): cùng thời điểm đó hỏi thêm top-`--long-k` (50), chấm
trên MỌI bài user thật sự nghe trong N ngày sau (trừ bài đang trong phiên, vì gợi ý luôn bỏ chúng):
  hit@50_7d     có ít nhất một bài gợi ý được user nghe trong N ngày sau
  recall@50_7d  tỷ lệ bài-sẽ-nghe nằm trong top-50 (mẫu số = min(50, số bài sẽ nghe))
Chỉ chấm lượt nghe còn đủ N ngày dữ liệu phía sau. Thước đo này đo "gu" (nơi model ALS/BPR có ích), còn
hit@10 đo "bài nghe ngay tiếp theo" (nơi đồ thị nghe-cùng-nhau mạnh); dùng cả hai để chọn rerank_weight.

Với --models: train ALS/BPR (batch/gold/recommendation) CHỈ trên phần nạp trước, nạp điểm vào db đánh giá
như batch làm hằng ngày, rồi so thêm: realtime+model (rerank=none), model thuần, và rerank BPR/ALS với
nhiều rerank_weight. Dùng để chọn rerank_weight mặc định của API.

Chạy trên một database Redis RIÊNG (mặc định db 14 của redis-speed), xóa sạch db đó trước khi chạy,
không đụng dữ liệu API đang phục vụ (db 0).

  python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --max-evals 4000
  python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --models --max-evals 2000
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from bisect import bisect_right
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.common.bronze_event import adapt_event  # noqa: E402
from stream.processing.realtime_store import analytics_values  # noqa: E402
from stream.processing.recommend_store import (  # noqa: E402
    POP_BUCKET,
    SESSION_MAX,
    item_ids,
    recommend,
    refresh_popular,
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


def model_methods(weights=(0.3, 0.5, 0.7)) -> dict[str, dict]:
    """Các cách dùng model của batch để so với realtime thuần (cần --models để có điểm model)."""
    methods: dict[str, dict] = {
        "realtime": {"rerank": None, "factor_scores": {}},
        "realtime+model (rerank=none)": {"rerank": None},
        "bpr_only": {"rerank": "bpr", "rerank_weight": 1.0},
        "als_only": {"rerank": "als", "rerank_weight": 1.0},
    }
    for model in ("bpr", "als"):
        for weight in weights:
            methods[f"{model}_w{weight:g}"] = {"rerank": model, "rerank_weight": weight}
    return methods


def _spec(method: dict) -> dict:
    """Chuẩn hóa một cách tính: dict trọng số cũ (co/artist/pop) -> realtime thuần, không model."""
    if "rerank" in method or "weights" in method:
        return method
    return {"weights": method, "rerank": None, "factor_scores": {}}


def train_model_scores(client, rows: list[dict[str, str]], models=("als", "bpr"), top_n: int = 50) -> dict:
    """Train ALS/BPR trên `rows` (phần quá khứ) và nạp Top-N vào Redis như task batch hằng ngày."""
    from batch.gold.recommendation.interactions import build_interaction_matrix
    from batch.gold.recommendation.trainer import model_params_from_env, train_model
    from stream.processing.model_scores import store_model_scores

    matrix = build_interaction_matrix(
        {"user_id": values["username"], "track_id": item_ids(values)[0]} for values in rows)
    summary = {"users": matrix.num_users, "items": matrix.num_items}
    for model in models:
        # Cùng tham số (env RECOMMENDATION_*) với task train_models, để đánh giá đúng model đang chạy.
        params = model_params_from_env(model)
        _, output = train_model(matrix, model_name=model, top_n=top_n, **params)
        summary[model] = {"params": params, "stored": store_model_scores(client, output, model=model)}
    return summary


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


class FutureListens:
    """Tra nhanh các bài một user nghe trong (t, t + horizon] sau một lượt nghe (dữ liệu đã xếp theo thời gian)."""

    def __init__(self, rows: list[dict[str, str]]) -> None:
        self.epochs: dict[str, list[int]] = {}
        self.tracks: dict[str, list[str]] = {}
        self.position: list[int] = []
        for values in rows:
            user = values["username"]
            self.position.append(len(self.epochs.setdefault(user, [])))
            self.epochs[user].append(int(values["played_epoch"]))
            self.tracks.setdefault(user, []).append(item_ids(values)[0])
        self.last_epoch = max((int(values["played_epoch"]) for values in rows), default=0)

    def tracks_after(self, row_index: int, username: str, horizon_seconds: int) -> set[str] | None:
        """Bài user nghe sau lượt thứ `row_index` trong `horizon_seconds`; None nếu dữ liệu không phủ đủ."""
        epochs = self.epochs[username]
        start = self.position[row_index]
        end_epoch = epochs[start] + horizon_seconds
        if end_epoch > self.last_epoch:
            return None
        stop = bisect_right(epochs, end_epoch, lo=start + 1)
        return set(self.tracks[username][start + 1:stop])


def evaluate(client, rows: list[dict[str, str]], train_ratio: float = 0.8, k: int = 10,
             max_evals: int = 4000, progress_every: int = 500,
             methods: dict[str, dict] | None = None, with_models: bool = False,
             horizon_days: float = 7.0, long_k: int = 50) -> dict:
    methods = {name: _spec(method) for name, method in (methods or METHODS).items()}
    split = int(len(rows) * train_ratio)
    future = FutureListens(rows) if horizon_days > 0 else None
    horizon_seconds = int(horizon_days * 86400)
    long_name = f"{long_k}_{horizon_days:g}d"
    for values in rows[:split]:
        update_recommendation_state(client, values)
    refresh_popular(client, min_interval=0)
    pop_hour = None
    models = train_model_scores(client, rows[:split]) if with_models else None
    test = rows[split:]
    # Lấy mẫu đều trong phần test để giới hạn số lần chấm, nhưng VẪN nạp mọi lượt nghe.
    step = max(1, len(test) // max(1, max_evals * 3))
    totals = {name: {"hit@5": 0, "hit@10": 0, "mrr@10": 0.0, "ms": 0.0, "long_hit": 0, "long_recall": 0.0}
              for name in methods}
    evaluated = skipped_cold = skipped_repeat = long_evaluated = long_skipped = long_nothing_new = 0

    def ask(username: str, weights: dict, size: int) -> list[str]:
        return [item["track_id"] for item in recommend(
            client, username, k=size, weights=weights.get("weights"),
            rerank_model=weights.get("rerank"), rerank_weight=weights.get("rerank_weight", 0.7),
            factor_scores=weights.get("factor_scores"), apply_penalties=False)["items"]]

    for index, values in enumerate(test):
        # Như Spark: bảng thịnh hành tính lại theo dữ liệu đã nạp (ở đây mỗi khi sang giờ mới).
        hour = int(values["played_epoch"]) // POP_BUCKET
        if hour != pop_hour:
            refresh_popular(client, min_interval=0)
            pop_hour = hour
        if index % step == 0 and evaluated < max_evals:
            username = values["username"]
            target = item_ids(values)[0]
            session = client.zrevrange(session_key(username), 0, SESSION_MAX - 1)
            if not session:
                skipped_cold += 1
            elif target in session:
                skipped_repeat += 1
            else:
                evaluated += 1
                upcoming = None
                if future is not None:
                    # Bài sẽ nghe trong N ngày tới, tính cả bài nghe ngay bây giờ; bỏ bài đang trong phiên
                    # (gợi ý luôn loại chúng nên không thể trúng).
                    later = future.tracks_after(split + index, username, horizon_seconds)
                    upcoming = None if later is None else ({target} | later) - set(session)
                    if later is None:
                        long_skipped += 1
                    elif not upcoming:
                        long_nothing_new += 1
                    else:
                        long_evaluated += 1
                for name, weights in methods.items():
                    started = time.perf_counter()
                    ranked = ask(username, weights, k)
                    totals[name]["ms"] += (time.perf_counter() - started) * 1000
                    if target in ranked:
                        rank = ranked.index(target) + 1
                        totals[name]["hit@10"] += 1
                        totals[name]["hit@5"] += rank <= 5
                        totals[name]["mrr@10"] += 1.0 / rank
                    if upcoming:
                        found = len(upcoming.intersection(ask(username, weights, long_k)))
                        totals[name]["long_hit"] += found > 0
                        totals[name]["long_recall"] += found / min(long_k, len(upcoming))
                if progress_every and evaluated % progress_every == 0:
                    print(f"  đã chấm {evaluated} lượt nghe", flush=True)
        update_recommendation_state(client, values)
    results = {
        name: {
            "hit@5": round(t["hit@5"] / evaluated, 4) if evaluated else 0.0,
            "hit@10": round(t["hit@10"] / evaluated, 4) if evaluated else 0.0,
            "mrr@10": round(t["mrr@10"] / evaluated, 4) if evaluated else 0.0,
            "ms_per_request": round(t["ms"] / evaluated, 1) if evaluated else 0.0,
            **({f"hit@{long_name}": round(t["long_hit"] / long_evaluated, 4) if long_evaluated else 0.0,
                f"recall@{long_name}": round(t["long_recall"] / long_evaluated, 4) if long_evaluated else 0.0}
               if future is not None else {}),
        }
        for name, t in totals.items()
    }
    return {
        "listens": len(rows), "train": split, "test": len(test), "evaluated": evaluated,
        "skipped_cold_start": skipped_cold, "skipped_repeat": skipped_repeat, "k": k,
        "long_term": ({"k": long_k, "horizon_days": horizon_days, "evaluated": long_evaluated,
                       "skipped_no_horizon": long_skipped, "skipped_nothing_new": long_nothing_new}
                      if future is not None else None),
        "models": models,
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
    parser.add_argument("--horizon-days", type=float, default=7.0,
                        help="thước đo dài hạn: chấm trên bài user nghe trong N ngày sau (0 = tắt)")
    parser.add_argument("--long-k", type=int, default=50, help="số gợi ý cho thước đo dài hạn")
    parser.add_argument("--models", action="store_true",
                        help="train ALS/BPR trên phần quá khứ rồi so các cách dùng model (chọn rerank_weight)")
    args = parser.parse_args()
    if args.redis_url.rstrip("/").endswith("/0") or args.redis_url.rstrip("/").count("/") < 3:
        raise SystemExit("Hãy chỉ định một database riêng, ví dụ redis://localhost:6380/14 (không dùng db 0)")
    from redis import Redis

    client = Redis.from_url(args.redis_url, password=redis_password(), decode_responses=True)
    client.flushdb()
    rows = load_sorted(args.file)
    print(f"{len(rows)} lượt nghe, nạp {int(len(rows) * args.train_ratio)} lượt đầu rồi chấm phần còn lại", flush=True)
    try:
        methods = grid_methods() if args.grid else dict(METHODS)
        if args.models:
            methods.update(model_methods())
        report = evaluate(client, rows, train_ratio=args.train_ratio, k=args.k, max_evals=args.max_evals,
                          methods=methods, with_models=args.models,
                          horizon_days=args.horizon_days, long_k=args.long_k)
    finally:
        if not args.keep:
            client.flushdb()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nChấm {report['evaluated']} lượt nghe (bỏ {report['skipped_cold_start']} chưa có phiên, "
          f"{report['skipped_repeat']} nghe lại), top-{report['k']}:")
    long = report["long_term"]
    long_name = f"{long['k']}_{long['horizon_days']:g}d" if long else ""
    long_head = (f" Hit@{long['k']} {long['horizon_days']:g} ngày | Recall@{long['k']} {long['horizon_days']:g} ngày |"
                 if long else "")
    print(f"| Cách | Hit@5 | Hit@{report['k']} | MRR@{report['k']} |{long_head} ms/lần |\n"
          f"|---|---|---|---|{'---|---|' if long else ''}---|")
    for name, r in sorted(report["results"].items(), key=lambda kv: (-kv[1]["mrr@10"], kv[0])):
        long_cells = f" {r[f'hit@{long_name}']:.1%} | {r[f'recall@{long_name}']:.1%} |" if long else ""
        print(f"| {name} | {r['hit@5']:.1%} | {r['hit@10']:.1%} | {r['mrr@10']:.3f} |{long_cells} "
              f"{r['ms_per_request']} |")
    if long:
        print(f"\nDài hạn: chấm {long['evaluated']} lượt (bỏ {long['skipped_no_horizon']} không đủ "
              f"{long['horizon_days']:g} ngày dữ liệu phía sau, {long['skipped_nothing_new']} chỉ nghe lại bài "
              f"trong phiên).")
    print(f"\nKết quả: {args.out}")


if __name__ == "__main__":
    main()

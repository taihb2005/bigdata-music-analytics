"""Dò tham số ALS/BPR: chấm model THUẦN trên bài MỚI user nghe trong N ngày sau mốc cắt (không cần Redis).

Cách chấm: xếp lượt nghe theo thời gian, train trên --train-ratio đầu (như batch hằng ngày). Với mỗi user,
đích = các bài user nghe trong --horizon-days sau mốc cắt mà CHƯA nghe trong phần train và model biết
(bài hoàn toàn mới thì không model nào gợi ý được, chỉ đếm riêng). Chấm top-K (lọc bài đã nghe):
  hit@K     có ít nhất một bài đích trong top-K
  recall@K  số bài đích trong top-K / min(K, số bài đích)
Kèm baseline "phổ biến" (bài nhiều user nghe nhất) để đối chiếu.

  python -m stream.tools.sweep_models --file data/replay/bronze_team.jsonl
  python -m stream.tools.sweep_models --file data/replay/bronze_team.jsonl --model bpr --factors 64 128 \
      --regularization 0.01 --learning-rate 0.01 0.05 --iterations 100 300
"""
from __future__ import annotations

import argparse
import itertools
import json
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from stream.processing.recommend_store import item_ids  # noqa: E402
from stream.tools.evaluate_recs import load_sorted  # noqa: E402


def holdout_targets(rows, train_ratio: float, horizon_seconds: int):
    """(train rows, đã nghe theo user, đích theo user, số lượt đích model biết, số lượt bài mới hoàn toàn, số giờ phủ)."""
    split = int(len(rows) * train_ratio)
    train, test = rows[:split], rows[split:]
    cut = int(train[-1]["played_epoch"])
    covered_hours = (min(cut + horizon_seconds, int(rows[-1]["played_epoch"])) - cut) / 3600
    seen: dict[str, set[str]] = {}
    known_items: set[str] = set()
    for values in train:
        track = item_ids(values)[0]
        seen.setdefault(values["username"], set()).add(track)
        known_items.add(track)
    targets: dict[str, set[str]] = {}
    known = cold = 0
    for values in test:
        if int(values["played_epoch"]) > cut + horizon_seconds:
            break
        user, track = values["username"], item_ids(values)[0]
        if user not in seen or track in seen[user]:
            continue
        if track in known_items:
            targets.setdefault(user, set()).add(track)
            known += 1
        else:
            cold += 1
    return train, seen, targets, known, cold, covered_hours


def score(targets: dict[str, set[str]], recs: dict[str, list[str]], k: int) -> dict[str, float]:
    hits = recall = 0.0
    for user, wanted in targets.items():
        got = len(wanted.intersection(recs.get(user, [])[:k]))
        hits += got > 0
        recall += got / min(k, len(wanted))
    n = max(len(targets), 1)
    return {f"hit@{k}": round(hits / n, 4), f"recall@{k}": round(recall / n, 4)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", type=Path, action="append", required=True)
    parser.add_argument("--train-ratio", type=float, default=0.8)
    parser.add_argument("--horizon-days", type=float, default=7.0)
    parser.add_argument("--k", type=int, default=50)
    parser.add_argument("--model", choices=("als", "bpr"), action="append",
                        help="mặc định cả hai; lặp lại để chọn nhiều")
    parser.add_argument("--factors", type=int, nargs="+", default=[16, 32, 64, 128])
    parser.add_argument("--regularization", type=float, nargs="+", default=[0.01, 0.1, 1.0])
    parser.add_argument("--learning-rate", type=float, nargs="+", default=[0.01, 0.05], help="chỉ BPR")
    parser.add_argument("--iterations", type=int, nargs="+", help="mặc định ALS 20, BPR 100")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--out", type=Path, default=PROJECT_ROOT / "data" / "eval" / "sweep_models.json")
    args = parser.parse_args()

    import numpy as np
    from implicit.als import AlternatingLeastSquares
    from implicit.bpr import BayesianPersonalizedRanking

    from batch.gold.recommendation.interactions import build_interaction_matrix

    rows = load_sorted(args.file)
    train, seen, targets, known, cold, covered_hours = holdout_targets(
        rows, args.train_ratio, int(args.horizon_days * 86400))
    if covered_hours < args.horizon_days * 24:
        print(f"CẢNH BÁO: dữ liệu chỉ phủ {covered_hours:.1f} giờ sau mốc cắt (yêu cầu {args.horizon_days:g} ngày); "
              "giảm --train-ratio hoặc --horizon-days", flush=True)
    matrix = build_interaction_matrix({"user_id": v["username"], "track_id": item_ids(v)[0]} for v in train)
    user_index = {user: i for i, user in enumerate(matrix.user_ids)}
    users = np.array([user_index[user] for user in targets])
    print(f"{matrix.num_users} user x {matrix.num_items} bài; chấm {len(targets)} user, "
          f"{known} lượt đích (bỏ {cold} lượt bài mới hoàn toàn)", flush=True)

    popular = np.argsort(-np.asarray((matrix.matrix > 0).sum(axis=0)).ravel())
    popular_ids = [matrix.item_ids[i] for i in popular[:args.k + 5000]]
    results = [{"model": "popularity",
                **score(targets, {u: [t for t in popular_ids if t not in seen[u]] for u in targets}, args.k)}]
    print(results[-1], flush=True)

    for name in args.model or ["als", "bpr"]:
        iterations = args.iterations or [20 if name == "als" else 100]
        rates = args.learning_rate if name == "bpr" else [None]
        for factors, reg, rate, iters in itertools.product(args.factors, args.regularization, rates, iterations):
            params = {"factors": factors, "regularization": reg, "iterations": iters}
            if name == "bpr":
                params["learning_rate"] = rate
            cls = AlternatingLeastSquares if name == "als" else BayesianPersonalizedRanking
            started = time.time()
            model = cls(num_threads=args.threads, random_state=42, **params)
            model.fit(matrix.matrix, show_progress=False)
            ids, _ = model.recommend(users, matrix.matrix[users], N=args.k, filter_already_liked_items=True)
            recs = {matrix.user_ids[u]: [matrix.item_ids[i] for i in row] for u, row in zip(users, ids)}
            results.append({"model": name, **params, **score(targets, recs, args.k),
                            "secs": round(time.time() - started, 1)})
            print(results[-1], flush=True)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps({"train_ratio": args.train_ratio, "horizon_days": args.horizon_days,
                                    "covered_hours": round(covered_hours, 1), "users": len(targets),
                                    "known_targets": known, "cold_targets": cold, "results": results}, indent=1), encoding="utf-8")
    print(f"Đã ghi {args.out}")


if __name__ == "__main__":
    main()

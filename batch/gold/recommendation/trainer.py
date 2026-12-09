"""CPU ALS/BPR training and Top-N artifact generation."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Mapping

from .interactions import InteractionMatrix

# Mặc định cho từng model; đổi qua env (xem model_params_from_env).
DEFAULT_PARAMS: dict[str, dict[str, float]] = {
    "als": {"factors": 64, "iterations": 20, "regularization": 0.01},
    "bpr": {"factors": 64, "iterations": 100, "regularization": 0.01, "learning_rate": 0.01},
}


def model_params_from_env(model_name: str, env: Mapping[str, str] | None = None) -> dict[str, float]:
    """Tham số train của một model: RECOMMENDATION_<MODEL>_<THAM_SỐ>, rồi RECOMMENDATION_<THAM_SỐ>, rồi mặc định.

    Ví dụ RECOMMENDATION_BPR_FACTORS, RECOMMENDATION_FACTORS. learning_rate chỉ áp dụng cho BPR.
    """
    env = os.environ if env is None else env
    name = model_name.strip().lower()
    if name not in DEFAULT_PARAMS:
        raise ValueError("model_name phải là 'als' hoặc 'bpr'")
    params: dict[str, float] = {}
    for key, default in DEFAULT_PARAMS[name].items():
        raw = env.get(f"RECOMMENDATION_{name.upper()}_{key.upper()}") or env.get(f"RECOMMENDATION_{key.upper()}")
        cast = int if key in ("factors", "iterations") else float
        params[key] = cast(raw) if raw not in (None, "") else default
    return params


def train_model(
    interactions: InteractionMatrix,
    *,
    model_name: str,
    factors: int = 64,
    iterations: int = 20,
    regularization: float = 0.01,
    learning_rate: float = 0.01,
    top_n: int = 50,
    num_threads: int = 4,
) -> tuple[Any, list[dict[str, Any]]]:
    """Train implicit-feedback ALS or BPR on CPU and return Top-N rows."""
    try:
        from implicit.als import AlternatingLeastSquares
        from implicit.bpr import BayesianPersonalizedRanking
    except ImportError as exc:  # pragma: no cover - environment setup
        raise RuntimeError("Cần cài implicit để train ALS/BPR: pip install implicit") from exc

    name = model_name.strip().lower()
    if name == "als":
        model = AlternatingLeastSquares(
            factors=factors, regularization=regularization, iterations=iterations,
            num_threads=num_threads, random_state=42,
        )
    elif name == "bpr":
        model = BayesianPersonalizedRanking(
            factors=factors, learning_rate=learning_rate, regularization=regularization,
            iterations=iterations, num_threads=num_threads, random_state=42,
        )
    else:
        raise ValueError("model_name phải là 'als' hoặc 'bpr'")

    # implicit's CPU models use the user x item matrix for fit/recommend.
    model.fit(interactions.matrix)
    trained_at = int(time.time())
    result: list[dict[str, Any]] = []
    for user_index, user_id in enumerate(interactions.user_ids):
        history = interactions.matrix[user_index]
        limit = min(top_n, interactions.num_items - history.nnz)
        if limit <= 0:
            continue
        ids, scores = model.recommend(
            user_index,
            history,
            N=limit,
            filter_already_liked_items=True,
        )
        for rank, (item_index, score) in enumerate(zip(ids, scores), start=1):
            result.append({
                "user_id": user_id,
                "track_id": interactions.item_ids[int(item_index)],
                "score": float(score),
                "rank": rank,
                "model": name,
                "trained_at": trained_at,
            })
    return model, result


def write_artifact(rows: list[dict[str, Any]], output_dir: str | Path, *, model_name: str, interactions: InteractionMatrix) -> Path:
    """Write Top-N Parquet plus mappings and a manifest atomically enough for a local job."""
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    data_path = output / f"{model_name}_recommendations.parquet"
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
        pq.write_table(pa.Table.from_pylist(rows), data_path)
    except ImportError as exc:
        raise RuntimeError("Cần cài pyarrow để ghi recommendation artifact") from exc

    (output / "user_mapping.json").write_text(json.dumps(list(interactions.user_ids), ensure_ascii=False), encoding="utf-8")
    (output / "track_mapping.json").write_text(json.dumps(list(interactions.item_ids), ensure_ascii=False), encoding="utf-8")
    manifest = {
        "model": model_name,
        "recommendations": data_path.name,
        "users": interactions.num_users,
        "items": interactions.num_items,
        "rows": len(rows),
    }
    (output / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return data_path

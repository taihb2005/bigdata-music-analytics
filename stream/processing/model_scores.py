"""Redis storage for offline ALS/BPR Top-N scores."""
from __future__ import annotations

from typing import Iterable, Mapping

from stream.common.ids import user_key
from stream.processing.realtime_store import PREFIX

REC = f"{PREFIX}:rec"


def model_scores_key(username: str, model: str = "als") -> str:
    return f"{REC}:model:{model.lower()}:user:{user_key(username)}"


def store_model_scores(client, rows: Iterable[Mapping[str, object]], *, model: str = "als", ttl_seconds: int = 7 * 86400) -> int:
    """Store exported Top-N rows in Redis sorted sets, replacing the prior model run."""
    grouped: dict[str, dict[str, float]] = {}
    for row in rows:
        user = str(row.get("user_id", "")).strip()
        track = str(row.get("track_id", "")).strip()
        if user and track:
            grouped.setdefault(user, {})[track] = float(row.get("score", 0.0))
    pipe = client.pipeline(transaction=False)
    for user, scores in grouped.items():
        key = model_scores_key(user, model)
        pipe.delete(key)
        pipe.zadd(key, scores)
        pipe.expire(key, ttl_seconds)
    pipe.execute()
    return sum(len(scores) for scores in grouped.values())


def load_model_scores(client, username: str, *, model: str = "als", limit: int = 100) -> dict[str, float]:
    rows = client.zrevrange(model_scores_key(username, model), 0, max(0, limit - 1), withscores=True)
    return {str(track): float(score) for track, score in rows}


def load_blended_model_scores(client, username: str, *, limit: int = 100) -> dict[str, float]:
    """Load ALS/BPR scores and average each model after per-model normalization."""
    by_model = [load_model_scores(client, username, model=model, limit=limit) for model in ("als", "bpr")]
    normalized: list[dict[str, float]] = []
    for scores in by_model:
        top = max(scores.values(), default=0.0)
        normalized.append({track: score / top for track, score in scores.items()} if top > 0 else {})
    combined: dict[str, list[float]] = {}
    for scores in normalized:
        for track, score in scores.items():
            combined.setdefault(track, []).append(score)
    return {track: sum(values) / len(values) for track, values in combined.items()}

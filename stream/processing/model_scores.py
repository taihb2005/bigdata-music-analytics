"""Redis storage for offline ALS/BPR Top-N scores."""
from __future__ import annotations

from typing import Iterable, Mapping

from stream.common.ids import user_key
from stream.processing.realtime_store import PREFIX

REC = f"{PREFIX}:rec"


def model_scores_key(username: str, model: str = "als") -> str:
    return f"{REC}:model:{model.lower()}:user:{user_key(username)}"


def store_model_scores(client, rows: Iterable[Mapping[str, object]], *, model: str = "als",
                       ttl_seconds: int = 7 * 86400, replace_all: bool = False) -> int:
    """Store exported Top-N rows in Redis sorted sets, replacing the prior model run."""
    grouped: dict[str, dict[str, float]] = {}
    for row in rows:
        user = str(row.get("user_id", "")).strip()
        track = str(row.get("track_id", "")).strip()
        if user and track:
            grouped.setdefault(user, {})[track] = float(row.get("score", 0.0))
    pipe = client.pipeline(transaction=replace_all)
    if replace_all:
        current = {model_scores_key(user, model) for user in grouped}
        stale = set(client.scan_iter(match=model_scores_key("*", model), count=1000)) - current
        if stale:
            pipe.delete(*stale)
    for user, scores in grouped.items():
        key = model_scores_key(user, model)
        pipe.delete(key)
        pipe.zadd(key, scores)
        pipe.expire(key, ttl_seconds)
    pipe.execute()
    return sum(len(scores) for scores in grouped.values())


def store_track_metadata(client, metadata: Mapping[str, Mapping[str, str]], *, ttl_seconds: int | None = None) -> int:
    """Ghi rec:track:<id> cho các bài model gợi ý mà speed chưa có metadata (API bỏ bài thiếu metadata).

    Không ghi đè bài đã có: metadata realtime mới hơn và đang được speed tự gia hạn TTL.
    """
    from stream.processing.recommend_store import STATE_TTL, track_key  # import muộn: tránh vòng import

    ids = [track_id for track_id, meta in metadata.items() if meta.get("track") and meta.get("artist")]
    if not ids:
        return 0
    pipe = client.pipeline(transaction=False)
    for track_id in ids:
        pipe.exists(track_key(track_id))
    missing = [track_id for track_id, exists in zip(ids, pipe.execute()) if not exists]
    pipe = client.pipeline(transaction=False)
    for track_id in missing:
        meta = metadata[track_id]
        pipe.hset(track_key(track_id), mapping={
            "track": meta.get("track", ""), "artist": meta.get("artist", ""),
            "album": meta.get("album", ""), "artist_id": meta.get("artist_id", ""),
        })
        pipe.expire(track_key(track_id), ttl_seconds or STATE_TTL)
    pipe.execute()
    return len(missing)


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

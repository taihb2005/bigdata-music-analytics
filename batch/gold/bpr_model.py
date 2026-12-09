"""Inference contract of the standalone Colab listening_bpr.npz export."""
import json

import numpy as np
import pandas as pd


def load_bpr(path):
    with np.load(path, allow_pickle=False) as saved:
        model = dict(saved)
    for field in ("artist_names", "track_names"):
        model[field] = np.asarray(json.loads(model[field].tobytes()), dtype=object)
    return model


def top_unheard(scores, seen, k):
    if k < 1:
        raise ValueError("k phải lớn hơn 0.")
    scores = np.array(scores, dtype=np.float32, copy=True)
    scores[seen] = -np.inf
    limit = min(k, len(scores) - len(seen))
    if not limit:
        return np.empty(0, dtype=np.intp)
    threshold = np.partition(scores, -limit)[-limit]
    higher = np.flatnonzero(scores > threshold)
    tied = np.flatnonzero(scores == threshold)[:limit - len(higher)]
    top = np.concatenate([higher, tied])
    return top[np.argsort(-scores[top], kind="stable")]


def recommend_bpr(model, user_id, k=10):
    ids = model["user_ids"]
    u = np.searchsorted(ids, user_id)
    if u < len(ids) and ids[u] == user_id:
        start, stop = model["seen_offsets"][u:u + 2]
        seen = model["seen_indices"][start:stop]
        scores = model["item_factors"] @ model["user_factors"][u]
    else:
        seen = np.empty(0, dtype=np.intp)
        scores = model["popularity"]
    top = top_unheard(scores, seen, k)
    return pd.DataFrame({
        "track_id": model["track_ids"][top], "artist_name": model["artist_names"][top],
        "track_name": model["track_names"][top], "score": scores[top],
    })

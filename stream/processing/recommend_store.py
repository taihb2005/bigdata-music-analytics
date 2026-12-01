"""Gợi ý bài nghe tiếp theo thời gian thực, dựa vào những bài user vừa nghe.

Speed không train ALS/BPR (việc của batch, trên toàn bộ lịch sử). Phần này là thành phần THỜI GIAN THỰC:
một đồ thị "nghe cùng nhau" (co-visitation) cập nhật ở mỗi micro-batch, nên bắt được bài/xu hướng mới
trước khi batch kịp train lại. Khi batch xuất item factors của BPR/ALS, điểm của mô hình được cộng vào
cùng công thức (tham số `factor_scores` của `recommend`).

Trạng thái trên Redis (mọi khóa có TTL, vì Redis chạy noeviction):
  rec:user:<u>:session   ZSET track_id -> lúc nghe (epoch)      50 bài gần nhất của user
  rec:co:<track_id>      ZSET track_id -> số lần nghe gần nhau  tối đa CO_MAX láng giềng
  rec:artist:<artist_id> ZSET track_id -> lượt nghe             bài được nghe nhiều của nghệ sĩ
  rec:pop:<giờ>          ZSET track_id -> lượt nghe             độ phổ biến theo giờ (theo lúc nghe)
  rec:track:<track_id>   HASH track, artist, album, artist_id   để hiển thị
  rec:seen:<event_id>    khóa khử trùng riêng, để nạp bù/chạy lại không đếm dôi

Hai bài "nghe cùng nhau" khi cùng một user nghe cách nhau không quá CO_WINDOW_SECONDS (theo lúc nghe,
không theo thứ tự message đến), nên event đến muộn hay lệch thứ tự vẫn ghép đúng.
"""
from __future__ import annotations

import time
from typing import Any

from stream.common.ids import make_artist_id, make_track_id, normalize_text, user_key
from stream.processing.realtime_store import PREFIX
from stream.processing.model_scores import load_blended_model_scores, load_model_scores

REC = f"{PREFIX}:rec"
CO_WINDOW_SECONDS = 30 * 60
CO_MAX = 50              # số láng giềng giữ lại cho mỗi bài (bỏ các cặp ít gặp nhất)
SESSION_MAX = 50
ARTIST_MAX = 50
STATE_TTL = 30 * 86400   # bằng thời gian giữ thống kê theo ngày
SEEN_TTL = 7 * 86400     # bằng TTL khử trùng của speed
POP_BUCKET = 3600
POP_TTL = 3 * 86400
POP_HOURS = 24

# Trọng số các nguồn ứng viên (đã chuẩn hóa về [0, 1] trong từng nguồn).
W_CO = 1.0
W_ARTIST = 0.3
W_POP = 0.1
W_FACTOR = 1.0
DEFAULT_WEIGHTS = {"co": W_CO, "artist": W_ARTIST, "pop": W_POP, "factor": W_FACTOR}
ANCHOR_DECAY = 0.5       # bài nghe gần nhất trọng số 1, bài trước 0.5, trước nữa 0.25...


def session_key(username: str) -> str:
    return f"{REC}:user:{user_key(username)}:session"


def co_key(track_id: str) -> str:
    return f"{REC}:co:{track_id}"


def artist_key(artist_id: str) -> str:
    return f"{REC}:artist:{artist_id}"


def pop_key(bucket_start: int) -> str:
    return f"{REC}:pop:{bucket_start}"


def track_key(track_id: str) -> str:
    return f"{REC}:track:{track_id}"


POP_LATEST_KEY = f"{REC}:pop:latest"


def item_ids(values: dict[str, str]) -> tuple[str, str] | None:
    """(track_id, artist_id) theo đúng công thức chung (stream/common/ids.py, khớp batch); None nếu thiếu tên."""
    artist_norm, track_norm = normalize_text(values.get("artist", "")), normalize_text(values.get("track", ""))
    if not artist_norm or not track_norm:
        return None
    return make_track_id(artist_norm, track_norm), make_artist_id(artist_norm)


def update_recommendation_state(client, values: dict[str, str]) -> bool:
    """Cập nhật đồ thị nghe cùng nhau và các bảng phụ cho MỘT lượt nghe. Trả về False nếu bỏ qua.

    `values` là kết quả analytics_values(). Khử trùng bằng rec:seen:<event_id>, nên gọi lại với cùng
    lượt nghe (nạp bù lịch sử, micro-batch chạy lại) không cộng hai lần.
    """
    ids = item_ids(values)
    event_id = values.get("event_id", "")
    if ids is None or not event_id or not values.get("username"):
        return False
    if not client.set(f"{REC}:seen:{event_id}", "1", nx=True, ex=SEEN_TTL):
        return False
    track_id, artist_id = ids
    played = int(values["played_epoch"])
    session = session_key(values["username"])

    neighbors = [
        member for member in client.zrangebyscore(session, played - CO_WINDOW_SECONDS, played + CO_WINDOW_SECONDS)
        if member != track_id
    ]
    pipe = client.pipeline(transaction=False)
    for other in neighbors:
        for a, b in ((track_id, other), (other, track_id)):
            pipe.zincrby(co_key(a), 1, b)
            pipe.zremrangebyrank(co_key(a), 0, -(CO_MAX + 1))
            pipe.expire(co_key(a), STATE_TTL)
    pipe.zadd(session, {track_id: played})
    pipe.zremrangebyrank(session, 0, -(SESSION_MAX + 1))
    pipe.expire(session, STATE_TTL)
    pipe.zincrby(artist_key(artist_id), 1, track_id)
    pipe.zremrangebyrank(artist_key(artist_id), 0, -(ARTIST_MAX + 1))
    pipe.expire(artist_key(artist_id), STATE_TTL)
    bucket = played - played % POP_BUCKET
    pipe.zincrby(pop_key(bucket), 1, track_id)
    pipe.expire(pop_key(bucket), POP_TTL)
    pipe.zadd(POP_LATEST_KEY, {"latest": bucket}, gt=True)
    pipe.expire(POP_LATEST_KEY, POP_TTL)
    pipe.hset(track_key(track_id), mapping={
        "track": values.get("track", ""), "artist": values.get("artist", ""),
        "album": values.get("album", ""), "artist_id": artist_id,
    })
    pipe.expire(track_key(track_id), STATE_TTL)
    pipe.execute()
    return True


def _normalized(items: list[tuple[str, float]]) -> list[tuple[str, float]]:
    top = max((float(score) for _, score in items), default=0.0)
    return [(member, float(score) / top) for member, score in items] if top > 0 else []


POP_CACHE_KEY = f"{REC}:pop:24h"
POP_CACHE_SECONDS = 60


def _popular(client, hours: int = POP_HOURS, per_bucket: int = 100) -> list[tuple[str, float]]:
    """Bài thịnh hành `hours` giờ gần nhất (theo lúc nghe), đọc từ bảng tổng đã cache trên Redis.

    Cộng 24 bucket giờ ngay trên Redis (ZUNIONSTORE) rồi giữ POP_CACHE_SECONDS; tính lại khi hết hạn hoặc
    khi có giờ mới. Trước đây mỗi request đọc 24 bucket (~70 ms); nay chỉ một lệnh đọc.
    """
    latest = client.zscore(POP_LATEST_KEY, "latest")
    if latest is None:
        return []
    marker = f"{POP_CACHE_KEY}:latest"
    if client.get(marker) != str(int(latest)):
        client.zunionstore(POP_CACHE_KEY, [pop_key(int(latest) - index * POP_BUCKET) for index in range(hours)])
        client.expire(POP_CACHE_KEY, POP_CACHE_SECONDS * 2)
        client.set(marker, str(int(latest)), ex=POP_CACHE_SECONDS)
    return [(member, float(score)) for member, score in
            client.zrevrange(POP_CACHE_KEY, 0, per_bucket - 1, withscores=True)]


def recommend(
    client,
    username: str,
    k: int = 10,
    anchors: int = 5,
    per_artist: int = 2,
    factor_scores: dict[str, float] | None = None,
    weights: dict[str, float] | None = None,
    rerank_model: str | None = "bpr",
    rerank_weight: float = 0.7,
) -> dict[str, Any]:
    """Top-k bài gợi ý cho user, kèm lý do. Không có lịch sử thì trả bài đang thịnh hành.

    Điểm = W_CO·nghe-cùng + W_ARTIST·cùng-nghệ-sĩ + W_POP·phổ-biến (+ W_FACTOR·điểm BPR/ALS nếu có),
    mỗi nguồn chuẩn hóa về [0, 1], bài nghe càng gần đây càng nặng ký (ANCHOR_DECAY). Bỏ bài user vừa
    nghe và giữ tối đa `per_artist` bài mỗi nghệ sĩ cho đa dạng. `weights` ghi đè trọng số
    (khóa co, artist, pop, factor), dùng khi đánh giá từng nguồn riêng (stream/tools/evaluate_recs.py).
    """
    w = {**DEFAULT_WEIGHTS, **(weights or {})}
    if factor_scores is None:
        factor_scores = load_blended_model_scores(client, username)
    session = client.zrevrange(session_key(username), 0, SESSION_MAX - 1, withscores=True)
    heard = {member for member, _ in session}
    anchor_ids = [member for member, _ in session[:anchors]]
    info = _track_info(client, anchor_ids)

    scores: dict[str, float] = {}
    reasons: dict[str, tuple[float, str, str]] = {}  # track_id -> (đóng góp lớn nhất, nguồn, lý do)

    def add(track_id: str, value: float, source: str, reason: str) -> None:
        if track_id in heard or value <= 0:
            return
        scores[track_id] = scores.get(track_id, 0.0) + value
        if value > reasons.get(track_id, (0.0, "", ""))[0]:
            reasons[track_id] = (value, source, reason)

    for index, anchor in enumerate(anchor_ids):
        weight = ANCHOR_DECAY ** index
        title = info.get(anchor, {}).get("track") or anchor
        neighbors = client.zrevrange(co_key(anchor), 0, CO_MAX - 1, withscores=True) if w["co"] > 0 else []
        for other, score in _normalized(neighbors):
            add(other, w["co"] * weight * score, "co_listen", f"hay được nghe cùng “{title}” mà bạn vừa nghe")
        artist_id = info.get(anchor, {}).get("artist_id")
        if artist_id and w["artist"] > 0:
            artist_name = info.get(anchor, {}).get("artist") or ""
            for other, score in _normalized(client.zrevrange(artist_key(artist_id), 0, 19, withscores=True)):
                add(other, w["artist"] * weight * score, "same_artist", f"cùng nghệ sĩ {artist_name}")
    for other, score in _normalized(list((factor_scores or {}).items())):
        add(other, w["factor"] * score, "model", "mô hình gợi ý (BPR/ALS) của batch")
    for other, score in (_normalized(_popular(client)) if w["pop"] > 0 else []):
        add(other, w["pop"] * score, "trending", "đang được nghe nhiều trong 24 giờ qua")

    ranked = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))
    candidate_limit = max(k * 5, 50)
    candidate_ranked = ranked[:candidate_limit]
    model_scores: dict[str, float] = {}
    if rerank_model:
        rerank_model = rerank_model.lower()
        if rerank_model not in {"als", "bpr"}:
            raise ValueError("rerank_model phải là 'als', 'bpr' hoặc None")
        model_scores = load_model_scores(client, username, model=rerank_model, limit=candidate_limit)
        realtime_scores = dict(candidate_ranked)
        # Include model-only candidates so a strong offline recommendation is not lost
        # merely because it was not present in the realtime graph.
        candidate_ids = set(realtime_scores) | set(model_scores)
        realtime_norm = dict(_normalized(list(realtime_scores.items())))
        model_norm = dict(_normalized(list(model_scores.items())))
        weight = min(1.0, max(0.0, float(rerank_weight)))
        candidate_ranked = [
            (
                track_id,
                (1.0 - weight) * realtime_norm.get(track_id, 0.0)
                + weight * model_norm.get(track_id, 0.0),
            )
            for track_id in candidate_ids
        ]
        candidate_ranked.sort(key=lambda kv: (-kv[1], kv[0]))
    candidate_info = _track_info(client, [track_id for track_id, _ in candidate_ranked[:candidate_limit]])
    items: list[dict[str, Any]] = []
    per_artist_count: dict[str, int] = {}
    for track_id, score in candidate_ranked:
        meta = candidate_info.get(track_id)
        if not meta:
            continue
        artist_id = meta.get("artist_id", "")
        if per_artist_count.get(artist_id, 0) >= per_artist:
            continue
        per_artist_count[artist_id] = per_artist_count.get(artist_id, 0) + 1
        if rerank_model and track_id in model_scores:
            source, reason = f"{rerank_model}_rerank", f"xếp hạng lại bằng {rerank_model.upper()}"
        else:
            _, source, reason = reasons.get(track_id, (0.0, "realtime", "gợi ý realtime"))
        items.append({
            "track_id": track_id, "track": meta.get("track"), "artist": meta.get("artist"),
            "album": meta.get("album") or None, "score": round(score, 4), "source": source, "reason": reason,
        })
        if len(items) >= k:
            break
    return {
        "username": user_key(username),
        "based_on": [
            {"track_id": member, "track": info.get(member, {}).get("track"),
             "artist": info.get(member, {}).get("artist"), "played_at": int(played)}
            for member, played in session[:anchors]
        ],
        "items": items,
        "generated_at": int(time.time()),
    }


def _track_info(client, track_ids: list[str]) -> dict[str, dict[str, str]]:
    if not track_ids:
        return {}
    pipe = client.pipeline(transaction=False)
    for track_id in track_ids:
        pipe.hgetall(track_key(track_id))
    return {track_id: row for track_id, row in zip(track_ids, pipe.execute()) if row}

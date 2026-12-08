"""Gợi ý bài nghe tiếp theo thời gian thực, dựa vào những bài user vừa nghe.

Phần chính là thành phần THỜI GIAN THỰC: một đồ thị "nghe cùng nhau" (co-visitation) cập nhật ở mỗi
micro-batch, nên bắt được bài/xu hướng mới ngay. Điểm ALS/BPR (train trên toàn bộ lịch sử Silver bằng
stream/tools/train_model_scores.py) chỉ dùng để xếp hạng lại.

Trạng thái trên Redis (mọi khóa có TTL, vì Redis chạy noeviction):
  rec:user:<u>:session   ZSET track_id -> lúc nghe (epoch)      50 bài gần nhất của user
  rec:co:<track_id>      ZSET track_id -> số lần nghe gần nhau  tối đa CO_MAX láng giềng
  rec:artist:<artist_id> ZSET track_id -> lượt nghe             bài được nghe nhiều của nghệ sĩ
  rec:pop:<giờ>          ZSET track_id -> lượt nghe             độ phổ biến theo giờ (theo lúc nghe)
  rec:pop:24h            ZSET track_id -> lượt nghe 24 giờ      tính sẵn sau micro-batch (refresh_popular)
  rec:track:<track_id>   HASH track, artist, album, artist_id   để hiển thị
  rec:seen:<event_id>    khóa khử trùng riêng cho nạp bù/đánh giá (backfill_recs, evaluate_recs); Spark không
                         ghi khóa này vì UPDATE_LUA đã khử trùng bằng event:<event_id>
  rec:user:<u>:served    ZSET track_id -> lúc API trả gợi ý     để nhận ra user nghe đúng bài được gợi ý
  rec:user:<u>:penalty   ZSET track_id -> lúc bị phạt            bài gợi ý user đã bấm nghe (điểm bị giảm)
  rec:user:<u>:skip      ZSET track_id -> số lần bị bỏ qua       bài gợi ý nằm TRÊN bài user bấm nghe (điểm bị giảm nhẹ)
  rec:model:<m>:user:<u> ZSET track_id -> điểm ALS/BPR           model_scores.py

Hai bài "nghe cùng nhau" khi cùng một user nghe cách nhau không quá CO_WINDOW_SECONDS (theo lúc nghe,
không theo thứ tự message đến), nên event đến muộn hay lệch thứ tự vẫn ghép đúng.
"""
from __future__ import annotations

import re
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
# Trọng số model khi rerank. Đánh giá prequential (evaluate_recs --models, 260k lượt nghe): realtime thuần
# Hit@10 9.3%; w=0.3 8.9% (trong sai số); w=0.5 6.2%; w=0.7 0.6%. Model lớn hơn làm hỏng gợi ý "bài tiếp theo".
DEFAULT_RERANK_WEIGHT = 0.3

# Phạt bài gợi ý đã được user bấm nghe, để lần sau nhường chỗ cho bài khác. Điểm bị nhân với
# (1 - PENALTY_STRENGTH · 0.5^(tuổi / PENALTY_HALF_LIFE)): vừa nghe thì còn 20%, sau 1 ngày còn 60%,
# sau vài ngày gần như hết phạt. Bài trong 50 bài vừa nghe vẫn bị loại hẳn như trước.
PENALTY_STRENGTH = 0.8
PENALTY_HALF_LIFE = 24 * 3600
PENALTY_MAX_AGE = 7 * 86400      # quá hạn này thì coi như hết phạt, xóa khỏi Redis
SERVED_WINDOW = 6 * 3600         # nghe trong 6 giờ sau khi được gợi ý thì tính là "bấm nghe gợi ý"
SERVED_MAX = 200                 # số bài đã gợi ý gần nhất giữ lại cho mỗi user
CLOCK_SKEW = 300                 # chênh giờ cho phép giữa lúc gợi ý (API) và lúc nghe (Last.fm)
SERVED_RANK_STEP = 0.001         # điểm served = lúc gợi ý + hạng·bước, để biết bài nào đứng trên bài được bấm

# Phạt bài bị BỎ QUA: user bấm nghe bài hạng 4 thì 3 bài đứng trên đã được thấy mà không chọn. Mỗi lần bị
# bỏ qua điểm nhân thêm SKIP_DECAY (0.85, 0.72, 0.61...), không thấp hơn SKIP_FLOOR. Nhẹ hơn phạt bấm nghe
# vì bỏ qua không chắc là không thích. Đếm reset khi SKIP_TTL trôi qua mà không bị bỏ qua thêm.
SKIP_DECAY = 0.85
SKIP_FLOOR = 0.4
SKIP_TTL = 3 * 86400


def session_key(username: str) -> str:
    return f"{REC}:user:{user_key(username)}:session"


def served_key(username: str) -> str:
    return f"{REC}:user:{user_key(username)}:served"


def penalty_key(username: str) -> str:
    return f"{REC}:user:{user_key(username)}:penalty"


def skip_key(username: str) -> str:
    return f"{REC}:user:{user_key(username)}:skip"


def record_served(client, username: str, track_ids: list[str], now: float | None = None) -> None:
    """Ghi lại các bài vừa trả về cho user (theo thứ hạng), để nhận ra khi user nghe đúng bài được gợi ý."""
    if not track_ids:
        return
    served_at = int(now if now is not None else time.time())
    key = served_key(username)
    pipe = client.pipeline(transaction=False)
    pipe.zadd(key, {track_id: served_at + rank * SERVED_RANK_STEP for rank, track_id in enumerate(track_ids)})
    pipe.zremrangebyscore(key, "-inf", served_at - SERVED_WINDOW)
    pipe.zremrangebyrank(key, 0, -(SERVED_MAX + 1))
    pipe.expire(key, SERVED_WINDOW)
    pipe.execute()


def record_penalty(client, username: str, track_id: str, at: float | None = None) -> None:
    """Phạt `track_id` cho user (gọi khi user bấm nghe bài gợi ý). Bấm lại thì tính lại từ đầu."""
    penalized_at = int(at if at is not None else time.time())
    key = penalty_key(username)
    pipe = client.pipeline(transaction=False)
    pipe.zadd(key, {track_id: penalized_at}, gt=True)
    pipe.zremrangebyscore(key, "-inf", penalized_at - PENALTY_MAX_AGE)
    pipe.zrem(served_key(username), track_id)
    pipe.expire(key, PENALTY_MAX_AGE)
    pipe.execute()


def record_skips(client, username: str, track_ids: list[str]) -> None:
    """Tăng số lần bị bỏ qua của các bài (bài gợi ý đứng trên bài user bấm nghe)."""
    if not track_ids:
        return
    key = skip_key(username)
    pipe = client.pipeline(transaction=False)
    for track_id in track_ids:
        pipe.zincrby(key, 1, track_id)
    pipe.expire(key, SKIP_TTL)
    pipe.execute()


def record_click(client, username: str, track_id: str, *, shown: list[str] | None = None,
                 at: float | None = None) -> list[str]:
    """User bấm nghe `track_id` từ danh sách gợi ý: phạt bài đó và tính "bỏ qua" cho các bài đứng trên nó.

    `shown` là danh sách đã hiển thị (theo thứ hạng); không truyền thì lấy từ lần gợi ý đã ghi (served).
    Bài được bấm không có trong `shown` thì không tính bỏ qua bài nào. Trả về các bài bị tính bỏ qua.
    """
    skipped = skipped_above(client, username, track_id) if shown is None else (
        shown[:shown.index(track_id)] if track_id in shown else [])
    record_penalty(client, username, track_id, at=at)
    record_skips(client, username, skipped)
    return skipped


def skipped_above(client, username: str, track_id: str) -> list[str]:
    """Các bài đứng trên `track_id` trong cùng lần gợi ý đã ghi (served)."""
    served_at = client.zscore(served_key(username), track_id)
    if served_at is None:
        return []
    return [member for member in client.zrangebyscore(served_key(username), int(served_at), served_at)
            if member != track_id]


def skip_factors(client, username: str) -> dict[str, float]:
    """track_id -> hệ số nhân điểm (< 1) của các bài từng bị bỏ qua."""
    return {track_id: max(SKIP_FLOOR, SKIP_DECAY ** int(count))
            for track_id, count in client.zrangebyscore(skip_key(username), 1, "+inf", withscores=True)}


def penalty_factors(client, username: str, now: float | None = None) -> dict[str, float]:
    """track_id -> hệ số nhân điểm (< 1) của các bài đang bị phạt."""
    now = now if now is not None else time.time()
    factors: dict[str, float] = {}
    for track_id, penalized_at in client.zrangebyscore(penalty_key(username), now - PENALTY_MAX_AGE, "+inf",
                                                       withscores=True):
        age = max(0.0, now - float(penalized_at))
        factors[track_id] = 1.0 - PENALTY_STRENGTH * 0.5 ** (age / PENALTY_HALF_LIFE)
    return factors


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


def update_recommendation_state(client, values: dict[str, str], *, dedupe: bool = True) -> bool:
    """Cập nhật đồ thị nghe cùng nhau và các bảng phụ cho MỘT lượt nghe. Trả về False nếu bỏ qua.

    `values` là kết quả analytics_values(). Mặc định khử trùng bằng rec:seen:<event_id>, nên gọi lại với
    cùng lượt nghe (nạp bù lịch sử) không cộng hai lần. `dedupe=False` khi người gọi đã khử trùng: pipeline
    chỉ gọi hàm này khi UPDATE_LUA vừa nhận event mới (khóa event:<event_id>, cùng TTL 7 ngày), nên ghi thêm
    rec:seen chỉ tốn bộ nhớ (~80 MB với ~700 nghìn lượt nghe/tuần).
    """
    ids = item_ids(values)
    event_id = values.get("event_id", "")
    if ids is None or not event_id or not values.get("username"):
        return False
    if dedupe and not client.set(f"{REC}:seen:{event_id}", "1", nx=True, ex=SEEN_TTL):
        return False
    track_id, artist_id = ids
    played = int(values["played_epoch"])
    session = session_key(values["username"])

    # Nghe đúng bài vừa được gợi ý (sau lúc gợi ý, trong SERVED_WINDOW) = bấm nghe gợi ý -> phạt bài đó.
    # So theo lúc nghe nên dữ liệu cũ nạp lại/replay không bị tính nhầm.
    served_at = client.zscore(served_key(values["username"]), track_id)
    if served_at is not None and served_at - CLOCK_SKEW <= played <= served_at + SERVED_WINDOW:
        record_click(client, values["username"], track_id, at=played)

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


# Tách nghệ sĩ hợp tác ("Madvillain, Madlib, MF DOOM", "A & B", "A feat. B") để lấy nghệ sĩ chính.
_ARTIST_SPLIT = re.compile(r"\s*(?:,|&|;|\s(?:feat\.?|ft\.|featuring)\s)\s*")


def primary_artist(artist: str) -> str:
    """Nghệ sĩ chính (chuẩn hóa) của chuỗi nghệ sĩ, để giới hạn per_artist không bị lọt qua bài hợp tác.

    Chỉ dùng để đa dạng hóa danh sách gợi ý; artist_id (khớp batch) vẫn tính trên cả chuỗi.
    """
    for part in _ARTIST_SPLIT.split(normalize_text(artist)):
        if part:
            return part
    return ""


def _normalized(items: list[tuple[str, float]]) -> list[tuple[str, float]]:
    top = max((float(score) for _, score in items), default=0.0)
    return [(member, float(score) / top) for member, score in items] if top > 0 else []


POP_CACHE_KEY = f"{REC}:pop:24h"
POP_REFRESH_LOCK = f"{POP_CACHE_KEY}:lock"
POP_CACHE_SECONDS = 60


def refresh_popular(client, hours: int = POP_HOURS, min_interval: int = POP_CACHE_SECONDS) -> bool:
    """Tính lại bảng thịnh hành `hours` giờ gần nhất: ZUNIONSTORE các bucket giờ vào rec:pop:24h.

    Spark gọi sau mỗi micro-batch có lượt nghe mới (nhiều nhất một lần mỗi `min_interval` giây), nên API
    chỉ việc đọc bảng có sẵn. Trước đây API tự tính khi cache hết hạn: 0,6 s lúc máy rảnh nhưng 4-6 s khi
    máy quá tải, vượt timeout 4 s của UI. `min_interval=0` thì tính ngay (nạp bù, đánh giá).
    """
    latest = client.zscore(POP_LATEST_KEY, "latest")
    if latest is None:
        return False
    if min_interval > 0 and not client.set(POP_REFRESH_LOCK, "1", nx=True, ex=min_interval):
        return False
    client.zunionstore(POP_CACHE_KEY, [pop_key(int(latest) - index * POP_BUCKET) for index in range(hours)])
    client.expire(POP_CACHE_KEY, POP_TTL)
    return True


def _popular(client, per_bucket: int = 100) -> list[tuple[str, float]]:
    """Bài thịnh hành 24 giờ gần nhất (theo lúc nghe), đọc từ rec:pop:24h do refresh_popular tính sẵn.

    Chỉ tự tính khi chưa có bảng (Redis mới, hoặc lâu không có lượt nghe mới quá POP_TTL).
    """
    if not client.exists(POP_CACHE_KEY):
        refresh_popular(client, min_interval=0)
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
    rerank_weight: float = DEFAULT_RERANK_WEIGHT,
    apply_penalties: bool = True,
    now: float | None = None,
    fallback_model: bool = True,
) -> dict[str, Any]:
    """Top-k bài gợi ý cho user, kèm lý do. Không có lịch sử thì trả bài đang thịnh hành.

    Điểm = W_CO·nghe-cùng + W_ARTIST·cùng-nghệ-sĩ + W_POP·phổ-biến (+ W_FACTOR·điểm BPR/ALS nếu có),
    mỗi nguồn chuẩn hóa về [0, 1], bài nghe càng gần đây càng nặng ký (ANCHOR_DECAY). Bỏ bài user vừa
    nghe và giữ tối đa `per_artist` bài mỗi nghệ sĩ cho đa dạng. `weights` ghi đè trọng số
    (khóa co, artist, pop, factor), dùng khi đánh giá từng nguồn riêng (stream/tools/evaluate_recs.py).

    `rerank_model` (mặc định BPR): trộn điểm realtime với điểm model theo `rerank_weight`; model chưa có điểm
    cho user thì dùng model còn lại, không có cả hai thì chỉ còn realtime. Cuối cùng nhân điểm bài user
    vừa bấm nghe từ gợi ý với hệ số phạt (`penalty_factors`), và bài từng bị bỏ qua với hệ số nhẹ hơn
(`skip_factors`), để nhường chỗ cho bài khác. `apply_penalties=False` tắt cả hai.
    """
    w = {**DEFAULT_WEIGHTS, **(weights or {})}
    if factor_scores is None and not rerank_model:
        # Có rerank thì model đã vào ở bước xếp hạng lại; nạp thêm ở đây sẽ tính model hai lần.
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
    model_part: dict[str, float] = {}     # phần điểm do model rerank đóng góp, để gắn nhãn nguồn
    realtime_part: dict[str, float] = {}
    used_model = None
    model_scores: dict[str, float] = {}
    if rerank_model:
        rerank_model = rerank_model.lower()
        if rerank_model not in {"als", "bpr"}:
            raise ValueError("rerank_model phải là 'als', 'bpr' hoặc None")
        # Model được chọn chưa có điểm cho user (chưa train/hết hạn) thì dùng model còn lại.
        model_order = (rerank_model, "als" if rerank_model == "bpr" else "bpr") if fallback_model else (rerank_model,)
        for name in model_order:
            model_scores = {
                track_id: score
                for track_id, score in load_model_scores(client, username, model=name, limit=candidate_limit).items()
                if track_id not in heard
            }
            if model_scores:
                used_model = name
                break
    if used_model:
        realtime_scores = dict(candidate_ranked)
        # Gộp cả bài chỉ có ở model để gợi ý offline mạnh không bị mất chỉ vì chưa có trong đồ thị realtime.
        candidate_ids = set(realtime_scores) | set(model_scores)
        realtime_norm = dict(_normalized(list(realtime_scores.items())))
        model_norm = dict(_normalized(list(model_scores.items())))
        weight = min(1.0, max(0.0, float(rerank_weight)))
        for track_id in candidate_ids:
            realtime_part[track_id] = (1.0 - weight) * realtime_norm.get(track_id, 0.0)
            model_part[track_id] = weight * model_norm.get(track_id, 0.0)
        candidate_ranked = [(track_id, realtime_part[track_id] + model_part[track_id]) for track_id in candidate_ids]
        candidate_ranked.sort(key=lambda kv: (-kv[1], kv[0]))
    penalties = penalty_factors(client, username, now=now) if apply_penalties else {}
    skips = skip_factors(client, username) if apply_penalties else {}
    if penalties or skips:
        candidate_ranked = [(track_id, score * penalties.get(track_id, 1.0) * skips.get(track_id, 1.0))
                            for track_id, score in candidate_ranked]
        candidate_ranked.sort(key=lambda kv: (-kv[1], kv[0]))
    candidate_info = _track_info(client, [track_id for track_id, _ in candidate_ranked[:candidate_limit]])
    items: list[dict[str, Any]] = []
    per_artist_count: dict[str, int] = {}
    for track_id, score in candidate_ranked:
        meta = candidate_info.get(track_id)
        if not meta:
            continue
        group = primary_artist(meta.get("artist") or "") or meta.get("artist_id", "")
        if per_artist_count.get(group, 0) >= per_artist:
            continue
        per_artist_count[group] = per_artist_count.get(group, 0) + 1
        # Nhãn theo nguồn đóng góp nhiều hơn: bài co_listen được model đẩy nhẹ vẫn giữ lý do realtime.
        if used_model and (track_id not in reasons or model_part.get(track_id, 0.0) > realtime_part.get(track_id, 0.0)):
            source, reason = f"{used_model}_rerank", f"xếp hạng lại bằng {used_model.upper()}"
        else:
            _, source, reason = reasons.get(track_id, (0.0, "realtime", "gợi ý realtime"))
        item = {
            "track_id": track_id, "track": meta.get("track"), "artist": meta.get("artist"),
            "album": meta.get("album") or None, "score": round(score, 4), "source": source, "reason": reason,
        }
        if track_id in penalties:
            item["penalty"] = round(1.0 - penalties[track_id], 4)   # phần điểm bị trừ vì vừa bấm nghe
        if track_id in skips:
            item["skip_penalty"] = round(1.0 - skips[track_id], 4)  # phần điểm bị trừ vì từng bị bỏ qua
        items.append(item)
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
        "rerank_model": used_model,
        "generated_at": int(time.time()),
    }


def _track_info(client, track_ids: list[str]) -> dict[str, dict[str, str]]:
    if not track_ids:
        return {}
    pipe = client.pipeline(transaction=False)
    for track_id in track_ids:
        pipe.hgetall(track_key(track_id))
    return {track_id: row for track_id, row in zip(track_ids, pipe.execute()) if row}

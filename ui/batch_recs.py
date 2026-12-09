"""Trang gợi ý của batch: Top bài ALS (Spark, 7 ngày) và BPR tính hằng ngày, đọc từ Gold trên MinIO."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from ui.components import card, page_header, user_select

# Mỗi lần gọi API batch phải mở bảng Delta trên MinIO (qua Tailscale, 10-20 giây), và bảng chỉ đổi mỗi ngày
# một lần, nên giữ kết quả lâu; lỗi thì ném ra để Streamlit không giữ.
CACHE_SECONDS = 1800
TIMEOUT = 60
SOURCES = {"als_7d": "ALS", "trending_7d_fallback": "Thịnh hành 7 ngày (dự phòng)"}
MODELS = {"ALS": "als", "BPR": "bpr"}


class BatchApiError(Exception):
    pass


def _fetch(get_json, base, path, params=None):
    data, error = get_json(base, path, params, timeout=TIMEOUT)
    if error:
        raise BatchApiError(error)
    return data


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_manifest(base, algorithm, _get_json):
    return _fetch(_get_json, base, "batch/gold/recommendations", {"algorithm": algorithm})


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_users(base, algorithm, run_id, _get_json):
    return _fetch(_get_json, base, "batch/gold/recommendations/users", {"algorithm": algorithm})["users"]


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_user_recommendations(base, algorithm, run_id, username, _get_json):
    return _fetch(
        _get_json, base, "batch/gold/recommendations/user_recommendations",
        {"algorithm": algorithm, "user_id": username, "limit": 50},
    )["rows"]


def describe_run(algorithm, manifest):
    rows = manifest.get("tables", {}).get("user_recommendations", {}).get("rows") or 0
    if algorithm == "bpr":
        when = str(manifest.get("generated_at_utc") or "?")[:16].replace("T", " ")
        return (f"BPR · xuất lúc {when} UTC · {rows:,} dòng (Top 10 mỗi user). "
                "Cập nhật lúc 00:45 hằng ngày (DAG music_gold_bpr_daily).")
    return (f"Spark ALS trên lượt nghe 7 ngày · chạy ngày {manifest.get('run_date')} · "
            f"Silver v{manifest.get('silver_version')} · {rows:,} dòng. "
            "Cập nhật lúc 00:45 hằng ngày (DAG music_gold_als_daily).")


def batch_recommendations_page(base, get_json):
    action = page_header(
        "batch_recs", "Gợi ý hằng ngày",
        "Top bài cho từng user, train trên lượt nghe 7 ngày và đọc từ Gold trên MinIO. "
        "Độc lập với gợi ý realtime của trang Speed.",
        with_action=True,
    )
    algorithm = MODELS[action.segmented_control(
        "Mô hình", list(MODELS), default=list(MODELS)[0], key="batch_recs_model", required=True,
    )]
    try:
        with st.spinner("Đang đọc lần chạy gợi ý mới nhất trên MinIO…"):
            manifest = load_manifest(base, algorithm, get_json)
    except BatchApiError as exc:
        st.warning(str(exc))
        return

    run_id = manifest.get("run_id")
    try:
        with st.spinner("Đang tải danh sách user…"):
            users = load_users(base, algorithm, run_id, get_json)
        users_error = None
    except BatchApiError as exc:
        users, users_error = [], str(exc)

    with card("controls_batch_recs"):
        with st.form("batch_recs_form", border=False):
            left, right = st.columns([5, 1])
            username = user_select(
                left, users, "batch_recs_user",
                help=f"{len(users):,} user có gợi ý trong lần chạy này; gõ vài chữ để lọc.",
            )
            limit = right.selectbox("Số bài", [10, 20], index=0 if algorithm == "bpr" else 1)
            submitted = st.form_submit_button("Xem gợi ý", type="primary")
        st.caption(describe_run(algorithm, manifest))
        if users_error:
            st.caption(f"Chưa tải được danh sách user ({users_error}); vẫn gõ tên được.")
    if submitted:
        st.session_state.batch_recs_selected = (username.lower(), limit)
    selected = st.session_state.get("batch_recs_selected")
    if not selected or not selected[0]:
        if submitted:
            st.info("Chọn hoặc gõ tên người dùng Last.fm.")
        return
    username, limit = selected
    try:
        with st.spinner(f"Đang đọc gợi ý của {username}…"):
            items = load_user_recommendations(base, algorithm, run_id, username, get_json)
    except BatchApiError as exc:
        st.warning(str(exc))
        return

    with card("batch_recs_results"):
        st.subheader(f"Gợi ý cho {username}")
        st.caption(f"Mô hình {algorithm.upper()} · lần chạy {run_id}.")
        if not items:
            st.info("Lần chạy này không có gợi ý cho user này (user cần có lượt nghe trong 7 ngày của lần chạy).")
            return
        frame = pd.DataFrame(items[:limit])
        columns = {"rank": "Hạng", "track_name": "Bài hát", "artist_name": "Nghệ sĩ", "score": "Điểm"}
        if "rec_source" in frame:  # chỉ bảng ALS có; BPR không có phần bù
            frame["rec_source"] = frame["rec_source"].map(SOURCES).fillna(frame["rec_source"])
            columns["rec_source"] = "Nguồn"
        st.dataframe(frame[list(columns)].rename(columns=columns), hide_index=True, use_container_width=True)
        if "rec_source" in frame and (frame["rec_source"] != SOURCES["als_7d"]).any():
            st.caption("Bài nguồn \"Thịnh hành 7 ngày\" là phần bù khi ALS không đủ bài cho user.")

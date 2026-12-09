"""Streamlit views for realtime listening analytics and recommendations."""
from __future__ import annotations

import json
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

import altair as alt
import pandas as pd
import streamlit as st

from ui.components import card, page_header, table as show_table, user_select


KINDS = {"Bài hát": "tracks", "Nghệ sĩ": "artists", "Album": "albums"}
RANKING_COLORS = {
    "Bài hát": ("#2453be", "#87aaf5"),
    "Nghệ sĩ": ("#10736e", "#73c7be"),
    "Album": ("#6741ab", "#b7a2e8"),
}
WINDOWS = {"5 phút": "5m", "15 phút": "15m", "1 giờ": "1h", "6 giờ": "6h", "24 giờ": "24h"}
EVENT_COLUMNS = {
    "played_at": "Thời điểm nghe (UTC)", "track": "Bài hát",
    "artist": "Nghệ sĩ", "album": "Album", "loved": "Yêu thích",
}


USERS_TTL_SECONDS = 300


def load_users(base, get_json):
    """Danh sách user từ API, giữ trong phiên vài phút; lỗi thì không giữ để lần sau thử lại."""
    cached = st.session_state.get("speed_users")
    if cached and cached[0] == base and time.time() - cached[1] < USERS_TTL_SECONDS:
        return cached[2], None
    data, error = get_json(base, "users", {"limit": 5000}, timeout=4)
    if error:
        return [], error
    st.session_state.speed_users = base, time.time(), data["users"]
    return data["users"], None


def user_label(user):
    models = "/".join(model.upper() for model in user.get("models", []))
    return f"{user['username']} · {user['plays']:,} lượt" + (f" · có {models}" if models else "")


def pick_user(column, base, get_json, key, only_models=False):
    """Ô chọn user có tìm kiếm; vẫn cho gõ tên không có trong danh sách."""
    users, error = load_users(base, get_json)
    if only_models:
        users = [user for user in users if user.get("models")]
    by_name = {user["username"]: user for user in users}
    choice = user_select(
        column, list(by_name), key,
        label_of=lambda name: user_label(by_name[name]) if name in by_name else name,
        help=f"{len(by_name):,} user, sắp theo số lượt nghe trong Redis; gõ vài chữ để lọc.",
    )
    if error:
        column.caption(f"Chưa tải được danh sách user ({error}); vẫn gõ tên được.")
    return choice


def ranking_chart(items, kind, *, compact=False):
    frame = pd.DataFrame(items).assign(rank=range(1, len(items) + 1))
    peak = int(frame["plays"].max())
    limit = peak + max(1, round(peak * (0.28 if compact else 0.16)))
    dark, light = RANKING_COLORS[kind]
    base = alt.Chart(frame).encode(
        x=alt.X(
            "plays:Q", title="Lượt nghe", scale=alt.Scale(domain=[0, limit], nice=False),
            axis=None if compact else alt.Axis(tickCount=5, tickMinStep=1, format=",d"),
        ),
        y=alt.Y(
            "name:N", title=None, sort=frame["name"].tolist(),
            axis=None if compact else alt.Axis(labelLimit=270, labelOverlap=False),
            scale=alt.Scale(paddingInner=0.32, paddingOuter=0.22),
        ),
        tooltip=[
            alt.Tooltip("rank:Q", title="Hạng", format="d"),
            alt.Tooltip("name:N", title=kind),
            alt.Tooltip("plays:Q", title="Lượt nghe", format=",d"),
        ],
    )
    bars = base.mark_bar(
        cornerRadiusEnd=4,
        **({"size": 8, "yOffset": 7} if compact else {}),
    ).encode(
        color=alt.condition(alt.datum.rank == 1, alt.value(dark), alt.value(light)),
    )
    counts = base.mark_text(
        align="left", dx=6, dy=7 if compact else 0, color="#243b5a", fontSize=12, fontWeight=600,
    ).encode(
        text=alt.Text("plays:Q", format=",d"),
    )
    marks = bars + counts
    if compact:
        names = base.mark_text(
            align="left", dy=-8, color="#415775", fontSize=12, limit=alt.ExprRef(expr="width"),
        ).encode(x=alt.value(0), text="name:N")
        marks += names
    chart = (
        marks.properties(height=alt.Step(33 if compact else 35))
        .configure_view(stroke=None)
        .configure_axis(domain=False, tickSize=0, gridColor="#e8eef7", labelColor="#415775", labelPadding=6)
        .configure_axisX(titleColor="#415775", titlePadding=12)
    )
    st.altair_chart(chart, use_container_width=True)


def trending(base, get_json):
    with card("controls_speed_trending"), st.form("speed_trending_form", border=False):
        left, middle, right = st.columns(3)
        kind = left.selectbox("Xếp hạng theo", list(KINDS))
        window = middle.selectbox("Cửa sổ thời gian", list(WINDOWS))
        limit = right.selectbox("Số hạng mục", [5, 10, 20, 50], index=1)
        submitted = st.form_submit_button("Xem bảng xếp hạng", type="primary")
    if submitted:
        data, error = get_json(
            base, "global/top", {"kind": KINDS[kind], "window": WINDOWS[window], "k": limit}, timeout=4,
        )
        st.session_state.speed_trending = data, error, kind, window
    if "speed_trending" not in st.session_state:
        return
    data, error, kind, window = st.session_state.speed_trending
    if error:
        st.warning(error)
        return
    if not data["items"]:
        st.info(f"Chưa có lượt nghe trong cửa sổ {window}.")
        return

    with st.container(key="speed_chart_trending", border=True):
        st.subheader(f"{kind} thịnh hành trong {window}")
        if data.get("end") is not None:
            end = pd.to_datetime(data["end"], unit="s", utc=True)
            st.caption(f"Cửa sổ kết thúc lúc {end:%d/%m/%Y %H:%M:%S} UTC.")
        ranking_chart(data["items"], kind)
        with st.expander("Xem số liệu"):
            show_table(data["items"], {"name": kind, "plays": "Lượt nghe"}, "Chưa có dữ liệu.")


def listener(base, get_json):
    with card("controls_speed_listener"), st.form("speed_listener_form", border=False):
        left, right = st.columns([3, 1])
        username = pick_user(left, base, get_json, "speed_listener_user")
        recent = right.selectbox("Số lượt nghe gần nhất", [10, 20, 50], index=1)
        include_events = st.checkbox("Kèm sự kiện lưu trong HBase")
        submitted = st.form_submit_button("Xem người nghe", type="primary")
    if submitted:
        st.session_state.pop("speed_listener", None)
        if not username:
            st.info("Chọn hoặc gõ tên người dùng Last.fm.")
            return
        path = f"users/{quote(username, safe='')}"
        data, error = get_json(base, f"{path}/analytics", {"top": 10, "recent": recent}, timeout=4)
        events, events_error = (
            get_json(base, f"{path}/events", {"limit": recent}, timeout=4) if include_events else (None, None)
        )
        st.session_state.speed_listener = username, data, error, include_events, events, events_error
    if "speed_listener" not in st.session_state:
        return
    username, data, error, include_events, events, events_error = st.session_state.speed_listener
    st.subheader(f"Người nghe · {username}")
    if error:
        st.warning(error)
    else:
        summary = data["summary"]
        if description := data.get("scope", {}).get("description"):
            st.caption(description)
        with st.container(key="metrics_speed_listener"):
            cols = st.columns(3)
            cols[0].metric("Lượt nghe gần đây", f"{int(summary.get('play_count') or 0):,}")
            cols[1].metric("Lượt yêu thích", f"{int(summary.get('loved_count') or 0):,}")
            cols[2].metric("Thời lượng có ghi nhận", f"{int(summary.get('listening_ms') or 0) / 60_000:,.1f} phút")
        for column, (kind, category) in zip(st.columns(3), KINDS.items()):
            with column.container(key=f"speed_chart_{category}", border=True):
                st.subheader(f"Top {kind.lower()}")
                items = data[f"top_{category}"]
                if not items:
                    st.info("Chưa có dữ liệu.")
                    continue
                ranking_chart(items, kind, compact=True)
                with st.expander("Xem số liệu"):
                    show_table(items, {"name": kind, "plays": "Lượt nghe"}, "Chưa có dữ liệu.")
        with card("speed_recent"):
            st.subheader("Lượt nghe gần nhất")
            show_table(data["recent"], EVENT_COLUMNS, "Người nghe này chưa có lượt nghe gần đây.")
    if include_events:
        with card("speed_hbase"):
            st.subheader("Sự kiện trong HBase")
            if events_error:
                st.warning(events_error)
            else:
                show_table(events["events"], EVENT_COLUMNS, "HBase chưa có sự kiện cho người nghe này.")


def recommendations(base, get_json):
    modes = {"BPR rerank": "bpr", "ALS rerank": "als", "Chỉ realtime": "realtime"}
    with card("controls_speed_recommendations"):
        with st.form("speed_recommendations_form", border=False):
            left, mode_column, right = st.columns([3, 2, 1])
            username = pick_user(left, base, get_json, "speed_recommendations_user",
                                 only_models=st.session_state.get("speed_users_with_models", False))
            mode_label = mode_column.selectbox("Cách xếp hạng", list(modes))
            limit = right.selectbox("Số bài", [5, 10, 20, 50], index=1)
            submitted = st.form_submit_button("Xem gợi ý", type="primary")
        st.toggle("Chỉ liệt kê user đã có điểm ALS/BPR", key="speed_users_with_models")
    if submitted:
        st.session_state.pop("speed_recommendations", None)
        st.session_state.pop("speed_click_comparison", None)
        if not username:
            st.info("Chọn hoặc gõ tên người dùng Last.fm.")
            return
        params = {"k": limit, "record": 0, "mode": modes[mode_label]}
        data, error = get_json(
            base, f"users/{quote(username, safe='')}/recommendations",
            params, timeout=4,
        )
        st.session_state.speed_recommendation_params = params
        st.session_state.speed_recommendations = username, data, error
    if "speed_recommendations" not in st.session_state:
        return
    username, data, error = st.session_state.speed_recommendations
    if error:
        st.warning(error)
        return
    with card("speed_recommendations"):
        recommendation_results(base, get_json, username, data, limit)


def recommendation_results(base, get_json, username, data, limit):
    st.subheader(f"Gợi ý cho {username}")
    active_params = st.session_state.get("speed_recommendation_params", {"k": limit, "record": 0})
    active_mode = active_params.get("mode")
    used_model = data.get("rerank_model")
    if used_model:
        st.caption(f"Đang dùng {used_model.upper()} rerank: 70% điểm realtime + 30% điểm model.")
    elif active_mode in {"bpr", "als"}:
        st.caption(f"User chưa có điểm {active_mode.upper()} khả dụng; danh sách hiện dùng điểm realtime.")
    else:
        st.caption("Đang dùng điểm realtime, không cộng điểm ALS/BPR.")
    comparison = st.session_state.get("speed_click_comparison")
    if comparison and comparison["username"] == username:
        st.success(f"Đã ghi nhận bấm nghe: {comparison['track']} · {comparison['artist']}")
        if comparison.get("skipped"):
            st.caption(f"{comparison['skipped']} bài đứng trên bị tính là bỏ qua và bị giảm nhẹ điểm.")
        show_table(
            comparison["rows"],
            {"stage": "Thời điểm", "rank": "Hạng", "score": "Điểm"},
            "",
        )
        st.caption("Danh sách bên dưới đã được tải lại từ API sau khi bấm nghe.")
    items = [dict(item, rank=rank) for rank, item in enumerate(data["items"], start=1)]
    columns = {"rank": "Hạng", "track": "Bài hát", "artist": "Nghệ sĩ", "album": "Album", "score": "Điểm"}
    if any(item.get("penalty") or item.get("skip_penalty") for item in items):
        for item in items:
            item["penalty_label"] = " · ".join(
                f"{label} -{value:.0%}"
                for label, value in (("đã nghe", item.get("penalty")), ("bỏ qua", item.get("skip_penalty")))
                if value
            )
        columns["penalty_label"] = "Bị phạt"
    show_table(
        items,
        columns,
        "Chưa có bài hát để gợi ý.",
    )
    if not items:
        return
    by_id = {item["track_id"]: item for item in items}
    pick, action = st.columns([4, 1], vertical_alignment="bottom")
    selected_id = pick.selectbox(
        "Thử bấm nghe một bài (ghi nhận như user vừa nghe)", list(by_id),
        format_func=lambda track_id: (
            f"#{by_id[track_id]['rank']} · {by_id[track_id]['track']} — {by_id[track_id]['artist']}"
        ),
        key=f"speed_click_track_{username}",
    )
    if action.button("Bấm nghe", icon=":material/play_arrow:", type="primary", use_container_width=True):
        selected = by_id[selected_id]
        path = f"users/{quote(username, safe='')}/recommendations"
        request = Request(
            f"{base.rstrip('/')}/{path}/click",
            data=json.dumps({"track_id": selected_id, "shown": [item["track_id"] for item in items]}).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST",
        )
        try:
            with urlopen(request, timeout=4) as response:
                clicked = json.load(response)
        except (HTTPError, URLError, TimeoutError, ValueError) as exc:
            st.error(f"Chưa ghi nhận được lần bấm nghe: {exc}")
            return
        updated, fetch_error = get_json(base, path, active_params, timeout=4)
        if fetch_error:
            st.warning(f"Đã ghi nhận bấm nghe. Chưa tải lại được gợi ý: {fetch_error}")
            return
        match = next(((rank, item) for rank, item in enumerate(updated["items"], 1)
                      if item["track_id"] == selected_id), None)
        rows = [
            {"stage": "Trước khi bấm", "rank": str(selected["rank"]),
             "score": selected["score"], "penalty": f"{selected.get('penalty', 0):.0%}"},
            {"stage": "Sau khi bấm", "rank": str(match[0]) if match else f"Ngoài top {len(items)}",
             "score": match[1]["score"] if match else None,
             "penalty": f"{match[1].get('penalty', 0):.0%}" if match else "80%"},
        ]
        st.session_state.speed_click_comparison = {
            "username": username, "track": selected["track"], "artist": selected["artist"], "rows": rows,
            "skipped": len(clicked.get("skipped", [])),
        }
        st.session_state.speed_recommendations = username, updated, None
        st.rerun()


def speed_dashboard(base, get_json):
    if st.session_state.get("speed_api") != base:
        for key in ("speed_trending", "speed_listener", "speed_recommendations", "speed_click_comparison", "speed_recommendation_params"):
            st.session_state.pop(key, None)
        st.session_state.speed_api = base
    page_header(
        "speed", "Nghe nhạc thời gian thực",
        "Kafka → Spark Streaming → Redis/HBase, cập nhật sau vài giây. Gợi ý xếp lại theo điểm ALS/BPR "
        "kéo từ batch lúc 09:30 hằng ngày.",
    )
    with st.container(key="speed_sections"):
        trending_tab, listener_tab, recommendations_tab = st.tabs(
            [":material/trending_up: Thịnh hành", ":material/person: Người nghe", ":material/recommend: Gợi ý"],
        )
    with trending_tab:
        trending(base, get_json)
    with listener_tab:
        listener(base, get_json)
    with recommendations_tab:
        recommendations(base, get_json)

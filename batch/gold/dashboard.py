"""Dashboard for published Batch Gold listening analyses."""
from __future__ import annotations

import json
import os
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import altair as alt
import pandas as pd
import streamlit as st


def configure_dashboard():
    st.set_page_config(page_title="Music Analytics", page_icon="🎧", layout="wide")
    st.markdown(
        """
        <style>
          .stApp { background: #f5f7fb; }
          .block-container { padding-top: 2rem; padding-bottom: 3rem; max-width: 1440px; }
          [data-testid="stMetric"] { background: white; border: 1px solid #e6eaf2;
            padding: 18px 20px; border-radius: 14px; box-shadow: 0 3px 14px #1725540a; }
          [data-testid="stMetricLabel"] { color: #64748b; }
          [data-testid="stMetricValue"] { color: #172554; }
          div[data-testid="stTabs"] button { font-weight: 600; }
        </style>
        """,
        unsafe_allow_html=True,
    )


def get_json(base_url: str, path: str, params: dict[str, object] | None = None, *, timeout: float = 40):
    query = f"?{urlencode(params)}" if params else ""
    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}{query}"
    try:
        with urlopen(url, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8")), None
    except HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode("utf-8")).get("error", str(exc))
        except (json.JSONDecodeError, UnicodeDecodeError):
            detail = str(exc)
        return None, f"API trả lỗi {exc.code}: {detail}"
    except (URLError, TimeoutError, json.JSONDecodeError) as exc:
        return None, f"Không kết nối được API tại {url}: {exc}"


def get_gold_page(base, table, params):
    # Pages belong to an immutable Gold run. Refresh clears the session's cache.
    pages = st.session_state.setdefault("gold_pages", {})
    key = (base, table, tuple(sorted(params.items())))
    if key not in pages:
        data, error = get_json(base, f"batch/gold/{table}", params)
        if error:
            return None, error
        if len(pages) >= 128:
            pages.pop(next(iter(pages)))
        pages[key] = data
    return pages[key], None


WEEKDAYS = ["Thứ Hai", "Thứ Ba", "Thứ Tư", "Thứ Năm", "Thứ Sáu", "Thứ Bảy", "Chủ nhật"]
HOUR_LABELS = alt.Axis(values=list(range(0, 24, 3)), labelExpr="format(datum.value, '02d') + ':00'")
WEEKDAY_LABELS = alt.Axis(
    labelExpr=f"['T2','T3','T4','T5','T6','T7','CN'][indexof({json.dumps(WEEKDAYS)}, datum.label)]",
)
LISTENING_TOOLTIP = [
    alt.Tooltip("Lượt nghe:Q", format=",d"),
    alt.Tooltip("Người nghe:Q", format=",d"),
    alt.Tooltip("Tỷ trọng (%):Q", format=".1f"),
]


def show_gold_chart(chart, height):
    chart = (
        chart.properties(height=height)
        .configure_view(stroke=None)
        .configure_axis(
            domain=False, tickSize=0, gridColor="#e7edf7", labelColor="#405878",
            titleColor="#405878", labelPadding=7, labelAngle=0, titlePadding=12,
        )
        .configure_legend(labelColor="#405878", titleColor="#405878", orient="bottom")
    )
    st.altair_chart(chart, use_container_width=True)


def gold_table(frame, *, columns=None, show_index=False):
    formats = {
        "Lượt nghe": st.column_config.NumberColumn(format="localized"),
        "Người nghe": st.column_config.NumberColumn(format="localized"),
        "Số lượt": st.column_config.NumberColumn(format="localized"),
        "Số người": st.column_config.NumberColumn(format="localized"),
        "Lượt quy đổi": st.column_config.NumberColumn(format="%.2f"),
        "Entropy (bit)": st.column_config.NumberColumn(format="%.2f"),
        "Tỷ lệ tag số 1 (0–1)": st.column_config.NumberColumn(format="%.2f"),
        "Cosine": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.3f"),
    }
    for label in ("Tỷ trọng (%)", "Tỷ lệ (%)", "Tỷ lệ trung bình (%)"):
        formats[label] = st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.1f%%")
    if columns:
        formats.update(columns)
    st.dataframe(
        frame, hide_index=not show_index, use_container_width=True,
        height=min(385, 38 + 35 * len(frame)),
        column_config={name: formats[name] for name in frame.columns if name in formats},
    )


def gold_bars(frame, axis, order):
    labels = {"Giờ UTC": HOUR_LABELS, "Thứ": WEEKDAY_LABELS}
    peak = float(frame["Tỷ trọng (%)"].fillna(0).max())
    peak_color = alt.condition(
        (alt.datum["Tỷ trọng (%)"] == peak) & (alt.datum["Tỷ trọng (%)"] > 0),
        alt.value("#2453be"),
        alt.value("#83aaf4"),
    )
    chart = alt.Chart(frame).mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5).encode(
        x=alt.X(
            f"{axis}:O", sort=order, axis=labels.get(axis, alt.Axis()),
            scale=alt.Scale(paddingInner=0.24, paddingOuter=0.12),
        ),
        y=alt.Y("Tỷ trọng (%):Q"),
        color=peak_color,
        tooltip=[alt.Tooltip(f"{axis}:O"), *LISTENING_TOOLTIP],
    )
    show_gold_chart(chart, 220)


GENRE_REPORTS = {
    "global_genre": "Gu chung của cả nhóm",
    "user_genre_top": "Top 10 thể loại của mỗi người",
    "genre_diversity": "Mức đa dạng của từng người",
    "genre_by_hour": "Thể loại theo giờ và thứ",
    "genre_similarity": "Độ giống nhau giữa hai người",
    "genre_pairs": "Các tag thường đi cùng nhau",
}


def move_genre_page(step):
    st.session_state.genre_offset += step


def genre_bars(frame, label, value, tooltip, domain=None, *, value_format=".1f", suffix=""):
    labels = frame[label].tolist()
    limit = domain[1] if domain else max(1.0, float(frame[value].max())) * 1.2
    value_expr = f"datum[{json.dumps(value)}]"
    cutoff = limit * 0.9
    base = alt.Chart(frame).encode(
        y=alt.Y(
            label, type="nominal", sort=labels, title=None,
            axis=alt.Axis(labelOverlap=False, labelLimit=240, labelFontSize=12),
        ),
        x=alt.X(
            value, type="quantitative", scale=alt.Scale(domain=domain or [0, limit], nice=False),
            axis=alt.Axis(tickCount=6),
        ),
        tooltip=[
            alt.Tooltip(field=name, type="quantitative", format=",.3~f")
            if pd.api.types.is_numeric_dtype(frame[name]) else alt.Tooltip(field=name, type="nominal")
            for name in tooltip
        ],
    )
    bars = base.mark_bar(color="#0e807c", cornerRadiusEnd=5, size=20)
    text = base.transform_calculate(
        label_value=f"format({value_expr}, {json.dumps(value_format)}) + {json.dumps(suffix)}",
    ).encode(text=alt.Text("label_value:N"))
    outside = text.transform_filter(f"{value_expr} <= {cutoff}").mark_text(
        align="left", dx=8, color="#245066", fontSize=12, fontWeight=600,
    )
    inside = text.transform_filter(f"{value_expr} > {cutoff}").mark_text(
        align="right", dx=-8, color="white", fontSize=12, fontWeight=600,
    )
    show_gold_chart(bars + outside + inside, max(95, 34 * len(frame)))


def group_genre_chart(frame, offset=0):
    visible = frame.head(12).rename(columns={
        "tag": "Thể loại", "share_pct_tb": "Tỷ lệ trung bình (%)", "so_user": "Số người nghe",
    })
    st.caption(f"Thể loại hạng {offset + 1}–{offset + len(visible)} của nhóm. "
               "Mỗi người có tag đóng góp cùng trọng số vào tỷ lệ trung bình.")
    genre_bars(visible, "Thể loại", "Tỷ lệ trung bình (%)", list(visible.columns), suffix="%")


def genre_calendar(frame, hourly, measure):
    dimension = "gio_utc" if hourly else "thu_iso"
    period = "Giờ UTC" if hourly else "Thứ (UTC)"
    order = list(range(24)) if hourly else WEEKDAYS
    tags = frame.sort_values("hang")["tag"].drop_duplicates().tolist()
    frame = frame.rename(columns={dimension: period, "tag": "Thể loại", "luot_quy_doi": "Lượt quy đổi",
                                  "share_pct": "Tỷ lệ trong khung (%)"})
    if not hourly:
        frame[period] = frame[period].map(dict(enumerate(WEEKDAYS, 1)))
    st.caption(f"{len(tags)} thể loại đứng đầu của nhóm. Tỷ lệ tính trên lượt quy đổi của các thể loại này "
               "trong cùng khung giờ hoặc thứ. Ô tỷ lệ để trống khi tổng lượt quy đổi bằng 0.")
    chart = alt.Chart(frame).mark_rect(cornerRadius=4, stroke="#fff", strokeWidth=2).encode(
        x=alt.X(
            period, type="ordinal", sort=order, axis=HOUR_LABELS if hourly else WEEKDAY_LABELS,
            scale=alt.Scale(paddingInner=0.05, paddingOuter=0.03),
        ),
        y=alt.Y("Thể loại:N", sort=tags, title=None, axis=alt.Axis(labelOverlap=False, labelFontSize=12)),
        color=alt.Color(
            measure, type="quantitative", scale=alt.Scale(scheme="tealblues", domainMin=0),
            legend=alt.Legend(gradientLength=180, format=",.1f"),
        ),
        tooltip=[alt.Tooltip(period, type="ordinal"), "Thể loại:N",
                 alt.Tooltip("Lượt quy đổi:Q", format=",.2f"),
                 alt.Tooltip("Tỷ lệ trong khung (%):Q", format=".1f")],
    )
    show_gold_chart(chart, max(110, len(tags) * 36))
    with st.expander("Xem số liệu theo từng khung"):
        grid = frame.pivot(index=period, columns="Thể loại", values=measure).reindex(index=order, columns=tags)
        number_format = "%.1f%%" if measure == "Tỷ lệ trong khung (%)" else "%.2f"
        gold_table(grid, columns={tag: st.column_config.NumberColumn(format=number_format) for tag in tags},
                   show_index=True)


def genre_dashboard(base, manifest):
    if "global_genre" not in manifest["tables"]:
        st.info("Bản Gold đang xem chỉ có thống kê theo ngày. Bấm làm mới sau khi worker xuất số liệu thể loại.")
        return
    source = manifest["source"]
    st.caption(f"{source['tagged_rows']:,}/{source['rows']:,} lượt có tag · {source['tagged_users']:,} người có tag. "
               "Mỗi lượt có nhiều tag được chia đều trọng số giữa các tag.")
    if not source["tagged_rows"]:
        st.info("Chưa có lượt nghe có tag trong bản Silver này.")
        return
    params = {"run_id": manifest["run_id"]}
    with st.container(key="gold_genre_filters", border=True):
        table = st.selectbox("Phân tích thể loại", list(GENRE_REPORTS), format_func=GENRE_REPORTS.get)
        if table in ("user_genre_top", "genre_diversity", "genre_similarity"):
            filters = st.columns(2) if table == "genre_similarity" else (st,)
            user = filters[0].text_input("Lọc theo user_id", placeholder="Để trống để xem tất cả").strip()
            if user:
                params["user_id"] = user
                if table == "genre_similarity":
                    peer = filters[1].text_input("So với user_id", placeholder="Để trống để xem mọi cặp có chung tag").strip()
                    if peer:
                        params["peer"] = peer
        calendar = table == "genre_by_hour"
        if calendar:
            left, right = st.columns(2)
            if left.radio("Khung thời gian (UTC)", ["Giờ", "Thứ"], horizontal=True) == "Thứ":
                table = "genre_by_weekday"
            measure = right.radio("Đơn vị", ["Lượt quy đổi", "Tỷ lệ trong khung (%)"], horizontal=True)
    scope = (table, tuple(params.items()))
    if st.session_state.get("genre_scope") != scope:
        st.session_state.genre_scope = scope
        st.session_state.genre_offset = 0
    size = 192 if calendar else 50
    offset = st.session_state.genre_offset
    data, error = get_gold_page(base, table, dict(params, offset=offset, limit=size))
    if error:
        st.warning(error)
        return
    if not data["rows"]:
        if table == "genre_similarity":
            st.info("Không tìm thấy cặp người nghe có tag chung với lựa chọn hiện tại.")
        else:
            st.info("Không có dữ liệu phù hợp.")
        return
    frame = pd.DataFrame(data["rows"])
    with st.container(key="gold_chart_genre_report", border=True):
        if calendar:
            st.subheader("Phân bố thể loại theo giờ" if table == "genre_by_hour" else "Phân bố thể loại theo thứ")
            genre_calendar(frame, table == "genre_by_hour", measure)
            return
        st.subheader(GENRE_REPORTS[table])
        show_genre_report(base, table, params, data, frame, offset, size)

    with st.container(key="gold_genre_table", border=True):
        st.subheader("Số liệu chi tiết")
        gold_table(frame.rename(columns={
            "user_id": "Người nghe", "hang": "Hạng", "tag": "Tag", "pct": "Tỷ lệ (%)",
            "so_luot": "Số lượt", "luot_quy_doi": "Lượt quy đổi", "so_user": "Số người",
            "share_pct_tb": "Tỷ lệ trung bình (%)", "entropy": "Entropy (bit)", "so_the_loai": "Số tag",
            "ty_le_the_loai_so_1": "Tỷ lệ tag số 1 (0–1)", "u1": "Người nghe 1", "u2": "Người nghe 2",
            "cosine": "Cosine", "t1": "Tag 1", "t2": "Tag 2",
        }))
        st.caption(f"Dòng {offset + 1}–{offset + len(frame)} trong {data['total']:,} dòng")
        if data["total"] > size:
            left, right = st.columns(2)
            left.button("Trang trước", disabled=offset == 0, on_click=move_genre_page, args=(-size,))
            right.button("Trang sau", disabled=data["next_offset"] is None, on_click=move_genre_page, args=(size,))


def show_genre_report(base, table, params, data, frame, offset, size):
    details = {
        "user_genre_top": "Tỷ lệ tính trên các lượt có tag của từng người. Số lượt có tag đếm mỗi lượt một lần cho mỗi tag.",
        "genre_diversity": "Entropy càng cao khi lượt nghe phân bố càng đều giữa nhiều thể loại.",
        "genre_similarity": "Cosine gần 1 cho thấy hai người có phân bố thể loại giống nhau hơn.",
        "genre_pairs": "Mỗi cặp được đếm một lần cho mỗi lượt nghe có cả hai tag.",
    }
    if table in details:
        st.caption(details[table])
    if table == "global_genre":
        group_genre_chart(frame, offset)
    elif table == "user_genre_top":
        listener = st.selectbox("Người nghe trên biểu đồ", frame["user_id"].unique())
        profile = frame.loc[frame["user_id"] == listener]
        # A page boundary can split one listener's top ten across two pages.
        if data["total"] > size and listener in (frame["user_id"].iloc[0], frame["user_id"].iloc[-1]):
            result, error = get_gold_page(base, "user_genre_top", dict(params, user_id=listener, limit=10))
            if error:
                st.warning(error)
                profile = profile.iloc[:0]
            else:
                profile = pd.DataFrame(result["rows"])
        if not profile.empty:
            profile = profile.rename(columns={"tag": "Thể loại", "pct": "Tỷ lệ (%)", "so_luot": "Số lượt có tag"})
            genre_bars(profile, "Thể loại", "Tỷ lệ (%)", ["Thể loại", "Tỷ lệ (%)", "Số lượt có tag"],
                       [0, 100], suffix="%")
    elif table == "genre_diversity":
        ranking = frame.nlargest(12, "entropy").rename(columns={
            "user_id": "Người nghe", "entropy": "Entropy (bit)", "so_the_loai": "Số thể loại",
        })
        if len(frame) > len(ranking):
            st.caption(f"Hiển thị {len(ranking)} người có entropy cao nhất trên trang này.")
        genre_bars(ranking, "Người nghe", "Entropy (bit)", ["Người nghe", "Entropy (bit)", "Số thể loại"],
                   value_format=".2f")
        with st.expander("Xem phân bố theo số thể loại"):
            chart = alt.Chart(frame).mark_circle(size=155, opacity=0.82, stroke="#fff", strokeWidth=1.5).encode(
                x=alt.X("so_the_loai:Q", title="Số thể loại", axis=alt.Axis(tickMinStep=1)),
                y=alt.Y("entropy:Q", title="Entropy (bit)"),
                color=alt.Color("ty_le_the_loai_so_1:Q", title="Tỷ lệ tag đứng đầu",
                                scale=alt.Scale(domain=[0, 1], scheme="tealblues"), legend=alt.Legend(format=".0%")),
                tooltip=[alt.Tooltip("user_id:N", title="Người nghe"), alt.Tooltip("so_the_loai:Q", title="Số thể loại"),
                         alt.Tooltip("entropy:Q", title="Entropy (bit)", format=".2f"),
                         alt.Tooltip("ty_le_the_loai_so_1:Q", title="Tỷ lệ tag đứng đầu", format=".1%")],
            )
            show_gold_chart(chart, 270)
    elif table == "genre_similarity":
        pairs = frame.head(12).rename(columns={"cosine": "Độ tương đồng"})
        pairs["Cặp người nghe"] = pairs["u1"] + " ↔ " + pairs["u2"]
        if len(frame) > len(pairs):
            st.caption(f"Hiển thị {len(pairs)} cặp đầu của trang.")
        genre_bars(pairs, "Cặp người nghe", "Độ tương đồng",
                   ["Cặp người nghe", "Độ tương đồng"], [0, 1], value_format=".2f")
    elif table == "genre_pairs":
        pairs = frame.head(10).rename(columns={"so_luot": "Lượt nghe chung"})
        pairs["Cặp tag"] = pairs["t1"] + " + " + pairs["t2"]
        genre_bars(pairs, "Cặp tag", "Lượt nghe chung", ["Cặp tag", "Lượt nghe chung"], value_format=",d")
        with st.expander("Xem sơ đồ liên kết tag"):
            edges = [f"{json.dumps(r.t1, ensure_ascii=False)} -- {json.dumps(r.t2, ensure_ascii=False)} "
                     f'[label="{r.so_luot}"];' for r in frame.head(10).itertuples()]
            style = (
                'graph [bgcolor="transparent", overlap=false]; '
                'node [shape=box, style="filled,rounded", fillcolor="#e8f5f3", '
                'color="#a5d3cc", fontcolor="#164e4a"]; edge [color="#7d9eb2", fontcolor="#405878"];'
            )
            st.graphviz_chart("graph { " + style + " ".join(edges) + " }")


def recommendation_dashboard(base):
    algorithm = st.radio("Mô hình", ["ALS", "BPR"], horizontal=True)
    user_id = st.text_input("ID người nghe", key="rec_user_id").strip()
    if not user_id:
        return
    data, error = get_json(base, "batch/gold/recommendations/user_recommendations",
                           {"algorithm": algorithm.lower(), "user_id": user_id, "limit": 1000})
    if error:
        st.warning(error)
        return
    if not data["rows"]:
        st.info(f"Chưa có gợi ý {algorithm} cho người nghe này.")
        return
    frame = pd.DataFrame(data["rows"]).sort_values("rank")
    st.dataframe(frame[["rank", "track_name", "artist_name"]].rename(columns={
        "rank": "Hạng", "track_name": "Tên bài hát", "artist_name": "Nghệ sĩ",
    }), hide_index=True)


def gold_dashboard(base):
    with st.container(key="gold_header", border=True):
        heading, action = st.columns([4, 1], vertical_alignment="center")
        heading.title("Thói quen nghe nhạc theo ngày")
        refresh = action.button(
            "Làm mới Gold", icon=":material/refresh:", help="Đọc lần xuất hoàn tất mới nhất từ API",
            use_container_width=True,
        )
        manifest = st.session_state.get("gold_manifest", {})
        if refresh or st.session_state.get("gold_api") != base or "weekday_hour_distribution" not in manifest.get("tables", {}):
            manifest, error = get_json(base, "batch/gold")
            if error:
                st.info(error)
                return
            st.session_state.gold_api = base
            st.session_state.gold_manifest = manifest
            st.session_state.gold_pages = {}
        completed = pd.to_datetime(manifest.get("completed_at_utc"), utc=True, errors="coerce")
        if not pd.isna(completed):
            st.caption(f"Gold cập nhật lúc {completed:%H:%M UTC · %d/%m/%Y}")

    source = manifest["source"]
    with st.container(key="gold_metrics"):
        metrics = [("Lượt nghe", f"{source['rows']:,}")]
        for key, label in (("tagged_rows", "Lượt nghe có tag"), ("tagged_users", "Người nghe có tag")):
            if source.get(key) is not None:
                metrics.append((label, f"{source[key]:,}"))
        metrics.append(("Phiên bản Silver", f"v{source['version']}"))
        for column, (label, value) in zip(st.columns(len(metrics)), metrics):
            column.metric(label, value)

    # Switch reports in the browser without rerunning the Streamlit script.
    with st.container(key="gold_views"):
        daily_tab, day_type_tab, genre_tab = st.tabs(
            ["Giờ và thứ trong tuần", "Ngày thường và cuối tuần", "Thể loại ưa thích"],
        )
    with daily_tab:
        listening_patterns(base, manifest, daily=True)
    with day_type_tab:
        listening_patterns(base, manifest, daily=False)
    with genre_tab:
        genre_dashboard(base, manifest)


def listening_patterns(base, manifest, *, daily):
    tables = (["hour_distribution", "weekday_distribution", "weekday_hour_distribution"] if daily
              else ["day_type_distribution", "day_comparison"])
    frames = {}
    for table in tables:
        data, error = get_gold_page(base, table, {"run_id": manifest["run_id"], "limit": 168})
        if error:
            st.warning(error)
            return
        frame = pd.DataFrame(data["rows"]).rename(columns={
            "gio_utc": "Giờ UTC", "loai_ngay": "Loại ngày", "so_luot": "Lượt nghe",
            "so_user_co_nghe": "Người nghe", "share_pct": "Tỷ trọng (%)",
        })
        if "thu_iso" in frame:
            frame["Thứ"] = frame.pop("thu_iso").map(dict(enumerate(WEEKDAYS, start=1)))
        frames[table] = frame

    st.caption("Tất cả giờ và ngày đều theo UTC. Tỷ trọng là trung bình tỷ lệ lượt nghe của từng người.")
    if daily:
        hours, days, grid = (frames[t] for t in tables)
        with st.container(key="gold_chart_hours", border=True):
            st.subheader("Giờ nghe trong ngày")
            gold_bars(hours, "Giờ UTC", list(range(24)))
        with st.container(key="gold_chart_weekdays", border=True):
            st.subheader("Ngày nghe trong tuần")
            gold_bars(days, "Thứ", WEEKDAYS)
        empty_days = days.loc[days["Lượt nghe"] == 0, "Thứ"].tolist()
        if empty_days:
            st.caption("Dữ liệu hiện có chưa ghi nhận lượt nghe vào " + ", ".join(empty_days) + ".")
        with st.container(key="gold_chart_heatmap", border=True):
            st.subheader("Giờ nghe theo từng thứ")
            heatmap = alt.Chart(grid).mark_rect(cornerRadius=3, stroke="#fff", strokeWidth=1).encode(
                x=alt.X("Giờ UTC:O", sort=list(range(24)), axis=HOUR_LABELS),
                y=alt.Y("Thứ:O", sort=WEEKDAYS, title=None),
                color=alt.Color("Tỷ trọng (%):Q", scale=alt.Scale(scheme="blues", domainMin=0)),
                tooltip=[alt.Tooltip("Thứ:N"), alt.Tooltip("Giờ UTC:O"), *LISTENING_TOOLTIP],
            )
            show_gold_chart(heatmap, 224)
        with st.expander("Xem số liệu theo giờ và thứ"):
            for tab, frame in zip(st.tabs(["Theo giờ", "Theo thứ", "Theo giờ và thứ"]), (hours, days, grid)):
                with tab:
                    gold_table(frame)
        if "global_genre" in manifest["tables"] and manifest["source"].get("tagged_rows"):
            with st.container(key="gold_chart_genres", border=True):
                st.subheader("Thể loại được nghe nhiều trong nhóm")
                preview, error = get_gold_page(base, "global_genre", {"run_id": manifest["run_id"], "limit": 8})
                if error:
                    st.warning(error)
                elif preview["rows"]:
                    group_genre_chart(pd.DataFrame(preview["rows"]))
    else:
        types = frames["day_type_distribution"].drop(columns="cuoi_tuan")
        left, right = st.columns([3, 2])
        with left.container(key="gold_chart_day_types", border=True):
            st.subheader("Phân bố lượt nghe theo loại ngày")
            gold_bars(types, "Loại ngày", types["Loại ngày"].tolist())
            gold_table(types)
        with right.container(key="gold_chart_comparison", border=True):
            st.subheader("So sánh theo ngày có nghe")
            pair = frames["day_comparison"].iloc[0]
            count = int(pair["so_user_so_sanh"])
            if count:
                st.caption(f"{count:,} người có lượt nghe ở cả hai loại ngày. Với mỗi người, tỷ lệ được tính "
                           "từ số lượt nghe trung bình trên mỗi ngày có nghe của từng loại.")
                weekday, weekend = st.columns(2)
                weekday.metric("Ngày thường", f"{pair['pct_ngay_thuong']:.2f}%")
                weekend.metric("Cuối tuần", f"{pair['pct_cuoi_tuan']:.2f}%")
            else:
                st.info("Chưa có người nghe ở cả ngày thường và cuối tuần để so sánh.")


if __name__ == "__main__":
    configure_dashboard()
    gold_dashboard(os.getenv("MUSIC_API_URL", "http://localhost:8001"))

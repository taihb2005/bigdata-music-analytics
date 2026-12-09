"""Khối giao diện dùng chung để các trang trông giống nhau: thẻ tiêu đề, thẻ bộ lọc, thẻ kết quả, ô chọn user."""
from __future__ import annotations

import pandas as pd
import streamlit as st

USER_PLACEHOLDER = "Chọn hoặc gõ tên để tìm…"


def page_header(key, title, caption=None, *, with_action=False):
    """Thẻ đầu trang giống trang Tổng quan (tiêu đề, mô tả ngắn, tuỳ chọn ở góc phải).

    Với with_action=True trả về cột bên phải để đặt nút/lựa chọn."""
    with st.container(key=f"page_header_{key}", border=True):
        heading, action = st.columns([3, 1], vertical_alignment="center") if with_action else (st, None)
        heading.title(title)
        if caption:
            heading.caption(caption)
    return action


def card(key):
    """Thẻ trắng có viền cho một khối kết quả."""
    return st.container(key=f"card_{key}", border=True)


def user_select(column, users, key, *, label_of=None, help=None):
    """Ô chọn user có tìm kiếm, cho gõ tên ngoài danh sách; trả về tên đã bỏ khoảng trắng."""
    choice = column.selectbox(
        "Người dùng Last.fm", users, index=None, key=key,
        format_func=(lambda name: label_of(name) if label_of else name),
        placeholder=USER_PLACEHOLDER, accept_new_options=True, help=help,
    )
    return (choice or "").strip()


def table(items, columns, empty_message):
    if not items:
        st.info(empty_message)
        return
    frame = pd.DataFrame(items).reindex(columns=list(columns)).rename(columns=columns)
    st.dataframe(frame, hide_index=True, use_container_width=True)

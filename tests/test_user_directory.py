"""Danh sách user cho UI chọn: GET /users của speed API."""
from __future__ import annotations

import threading
import unittest

from api.server import AnalyticsReader, ApiError, UserDirectory
from stream.processing.model_scores import model_scores_key
from stream.processing.realtime_store import user_base
from tests.fakes import FakeRedis


def add_user(r: FakeRedis, name: str, plays: int, models=()) -> None:
    r.hset(f"{user_base(name)}:summary", mapping={"play_count": plays, "last_played_at": "2026-12-01T00:00:00+00:00"})
    for model in models:
        r.zadd(model_scores_key(name, model), {"t:1": 0.5})


class UserDirectoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.r = FakeRedis()
        add_user(self.r, "alice", 5, models=("bpr",))
        add_user(self.r, "bob", 50)
        add_user(self.r, "carol", 20, models=("bpr", "als"))
        self.r.hset(f"{user_base('bob')}:day:2026-12-01:summary", mapping={"play_count": 1})  # theo ngày: bỏ qua
        self.reader = AnalyticsReader(self.r)
        self.reader.users.refresh(wait=True)

    def test_lists_users_by_plays_with_model_flags(self) -> None:
        data = self.reader.route("/users", {})
        self.assertEqual([u["username"] for u in data["users"]], ["bob", "carol", "alice"])
        self.assertEqual(data["users"][1]["models"], ["bpr", "als"])
        self.assertEqual(data["total"], 3)

    def test_filters_by_text_model_and_limit(self) -> None:
        self.assertEqual([u["username"] for u in self.reader.route("/users", {"q": ["AL"]})["users"]], ["alice"])
        self.assertEqual([u["username"] for u in self.reader.route("/users", {"model": ["als"]})["users"]], ["carol"])
        data = self.reader.route("/users", {"limit": ["1"]})
        self.assertEqual((len(data["users"]), data["total"]), (1, 3))
        with self.assertRaises(ApiError):
            self.reader.route("/users", {"model": ["knn"]})

    def test_reports_503_until_first_scan_finishes(self) -> None:
        release = threading.Event()
        directory = UserDirectory(lambda: release.wait() and [])
        with self.assertRaises(ApiError) as ctx:
            directory.snapshot()
        self.assertEqual(ctx.exception.status, 503)
        release.set()
        directory.refresh(wait=True)
        self.assertEqual(directory.snapshot()[0], [])

    def test_stale_list_is_served_while_rescanning(self) -> None:
        now = [0.0]
        calls = []
        directory = UserDirectory(lambda: calls.append(1) or [{"username": f"u{len(calls)}"}],
                                  max_age=60, clock=lambda: now[0])
        directory.refresh(wait=True)
        now[0] = 120
        self.assertEqual(directory.snapshot()[0], [{"username": "u1"}])   # bản cũ trả ngay, quét lại ở nền
        directory._thread.join()
        now[0] = 130                                                        # bản mới chưa quá hạn
        self.assertEqual(directory.snapshot()[0], [{"username": "u2"}])

    def test_failed_scan_keeps_previous_list(self) -> None:
        results = [[{"username": "a"}]]
        directory = UserDirectory(lambda: results.pop() if results else 1 / 0, max_age=0)
        directory.refresh(wait=True)
        directory.refresh(wait=True)                                        # lần này lỗi
        self.assertEqual(directory.snapshot()[0], [{"username": "a"}])


if __name__ == "__main__":
    unittest.main()

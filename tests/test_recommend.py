"""Gợi ý thời gian thực (stream/processing/recommend_store.py)."""
from __future__ import annotations

import unittest

from stream.common.bronze_event import adapt_event
from stream.processing.pipeline import PipelineConfig, process_events
from stream.processing.realtime_store import UPDATE_LUA, analytics_values
from stream.processing.recommend_store import (
    CO_WINDOW_SECONDS,
    co_key,
    item_ids,
    recommend,
    update_recommendation_state,
)
from stream.storage.hbase_store import HBaseStore
from tests.fakes import FakeConnection, FakeProducer, FakeRedis
from tests.test_bronze_event import bronze_event

T0 = 1_800_000_000


def listen(redis, user, track, artist="Artist", uts=T0, album="Album"):
    values = analytics_values(adapt_event(bronze_event(user=user, track=track, artist=artist, album=album, uts=uts)))
    return update_recommendation_state(redis, values), values


def tid(track, artist="Artist"):
    return item_ids({"track": track, "artist": artist})[0]


class CoListenTests(unittest.TestCase):
    def test_tracks_heard_close_together_become_neighbors(self) -> None:
        r = FakeRedis()
        listen(r, "alice", "A", uts=T0)
        listen(r, "alice", "B", uts=T0 + 200)
        listen(r, "alice", "C", uts=T0 + 400)
        self.assertEqual(set(r.zrevrange(co_key(tid("A")), 0, -1)), {tid("B"), tid("C")})
        self.assertEqual(r.zscore(co_key(tid("B")), tid("A")), 1)

    def test_outside_window_is_not_linked(self) -> None:
        r = FakeRedis()
        listen(r, "alice", "A", uts=T0)
        listen(r, "alice", "B", uts=T0 + CO_WINDOW_SECONDS + 1)
        self.assertEqual(r.zrevrange(co_key(tid("A")), 0, -1), [])

    def test_out_of_order_events_still_link(self) -> None:
        r = FakeRedis()
        listen(r, "alice", "B", uts=T0 + 300)   # đến trước
        listen(r, "alice", "A", uts=T0)         # nghe trước nhưng message đến sau
        self.assertEqual(r.zrevrange(co_key(tid("A")), 0, -1), [tid("B")])

    def test_same_event_twice_is_counted_once(self) -> None:
        r = FakeRedis()
        listen(r, "alice", "A", uts=T0)
        _, values = listen(r, "alice", "B", uts=T0 + 60)
        self.assertFalse(update_recommendation_state(r, values))
        self.assertEqual(r.zscore(co_key(tid("A")), tid("B")), 1)

    def test_other_users_do_not_link(self) -> None:
        r = FakeRedis()
        listen(r, "alice", "A", uts=T0)
        listen(r, "bob", "B", uts=T0 + 60)
        self.assertEqual(r.zrevrange(co_key(tid("A")), 0, -1), [])


class RecommendTests(unittest.TestCase):
    def setUp(self) -> None:
        self.r = FakeRedis()
        # Nhiều user nghe A rồi B (đồ thị A-B mạnh); một user nghe A rồi C.
        for index, user in enumerate(["u1", "u2", "u3"]):
            listen(self.r, user, "A", uts=T0 + index * 10_000)
            listen(self.r, user, "B", uts=T0 + index * 10_000 + 200)
        listen(self.r, "u4", "A", uts=T0 + 50_000)
        listen(self.r, "u4", "C", uts=T0 + 50_200)

    def test_recommends_what_others_heard_next_and_explains(self) -> None:
        listen(self.r, "carol", "A", uts=T0 + 90_000)
        result = recommend(self.r, "carol", k=5)
        self.assertEqual(result["based_on"][0]["track"], "A")
        first = result["items"][0]
        self.assertEqual((first["track"], first["source"]), ("B", "co_listen"))
        self.assertIn("“A”", first["reason"])
        self.assertLess(result["items"][1]["score"], first["score"])
        self.assertNotIn(tid("A"), [item["track_id"] for item in result["items"]])  # bỏ bài vừa nghe

    def test_newer_anchor_weighs_more(self) -> None:
        listen(self.r, "carol", "B", uts=T0 + 90_000)
        listen(self.r, "carol", "A", uts=T0 + 90_100)   # A mới nhất -> gợi ý theo A trước
        tracks = [item["track"] for item in recommend(self.r, "carol", k=5)["items"]]
        self.assertEqual(tracks[0], "C")

    def test_cold_start_gets_trending(self) -> None:
        result = recommend(self.r, "newbie", k=3)
        self.assertEqual(result["based_on"], [])
        self.assertEqual(result["items"][0]["source"], "trending")
        self.assertIn(result["items"][0]["track"], {"A", "B"})

    def test_per_artist_cap(self) -> None:
        r = FakeRedis()
        for index, track in enumerate(["S1", "S2", "S3", "S4"]):
            listen(r, "fan", track, artist="Solo", uts=T0 + index * 60)
        listen(r, "carol", "Other", artist="Else", uts=T0 + 7_200)  # trong cửa sổ "thịnh hành" 24 giờ
        items = recommend(r, "carol", k=10, per_artist=2)["items"]
        self.assertTrue(items)
        self.assertEqual(sum(item["artist"] == "Solo" for item in items), 2)

    def test_model_scores_are_blended(self) -> None:
        listen(self.r, "carol", "A", uts=T0 + 90_000)
        items = recommend(self.r, "carol", k=5, factor_scores={tid("C"): 5.0})["items"]
        self.assertEqual(items[0]["track"], "C")  # điểm mô hình + nghe cùng vượt B
        self.assertEqual(items[0]["source"], "model")

    def test_bpr_reranks_realtime_candidates(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        self.r.zadd(model_scores_key("carol", "bpr"), {tid("C"): 10.0, tid("B"): 1.0})
        items = recommend(self.r, "carol", k=5, rerank_model="bpr", rerank_weight=0.7)["items"]
        self.assertEqual(items[0]["track"], "C")
        self.assertEqual(items[0]["source"], "bpr_rerank")


class PopularityCacheTests(unittest.TestCase):
    def test_cached_until_expiry_or_new_hour(self) -> None:
        from stream.processing.recommend_store import POP_CACHE_SECONDS, _popular

        r = FakeRedis()
        listen(r, "u1", "Old", uts=T0)
        self.assertEqual(_popular(r)[0][0], tid("Old"))
        for user in ("u2", "u3"):                       # cùng giờ: chưa hết hạn cache nên chưa thấy
            listen(r, user, "New", uts=T0 + 60)
        self.assertEqual(_popular(r)[0][0], tid("Old"))
        r.sleep(POP_CACHE_SECONDS + 1)                  # hết hạn -> tính lại
        self.assertEqual(_popular(r)[0][0], tid("New"))
        listen(r, "u4", "Next", uts=T0 + 3600)          # sang giờ mới -> tính lại ngay
        self.assertIn(tid("Next"), [member for member, _ in _popular(r)])


class PipelineIntegrationTests(unittest.TestCase):
    def test_only_new_events_update_recommendation_state(self) -> None:
        r = FakeRedis()
        store = HBaseStore(connection=FakeConnection())
        events = [bronze_event(user="alice", track="A", uts=T0), bronze_event(user="alice", track="B", uts=T0 + 60)]
        args = (store, r, r.register_script(UPDATE_LUA), FakeProducer, PipelineConfig())
        first = process_events(events, *args)
        again = process_events(events, *args)
        self.assertEqual(first["rec_updates"], 2)
        self.assertNotIn("rec_updates", again)
        self.assertEqual(r.zscore(co_key(tid("A")), tid("B")), 1)

    def test_api_route(self) -> None:
        from stream.api.server import AnalyticsReader

        r = FakeRedis()
        listen(r, "u1", "A", uts=T0)
        listen(r, "u1", "B", uts=T0 + 60)
        listen(r, "carol", "A", uts=T0 + 9_000)
        data = AnalyticsReader(r).route("/users/Carol/recommendations", {"k": ["3"]})
        self.assertEqual(data["username"], "carol")
        self.assertEqual(data["items"][0]["track"], "B")


class EvaluateTests(unittest.TestCase):
    def test_prequential_eval_rewards_co_listen_on_sequential_pattern(self) -> None:
        from stream.tools.evaluate_recs import evaluate

        rows = []
        # 60 user, mỗi user nghe một "cặp" (X_i rồi Y_i); cặp lặp lại giữa các user. Một bài rất phổ biến chen vào.
        for user in range(60):
            pair = user % 6
            base = T0 + user * 4000
            for offset, track in ((0, f"X{pair}"), (100, "Hit"), (200, f"Y{pair}")):
                rows.append(analytics_values(adapt_event(bronze_event(
                    user=f"u{user}", track=track, artist=f"Ar{track}", uts=base + offset))))
        report = evaluate(FakeRedis(), rows, train_ratio=0.5, k=3, max_evals=100, progress_every=0)
        self.assertGreater(report["evaluated"], 0)
        results = report["results"]
        self.assertGreater(results["co_listen"]["hit@10"], results["popularity"]["hit@10"])
        self.assertGreaterEqual(results["blend"]["hit@10"], results["popularity"]["hit@10"])


if __name__ == "__main__":
    unittest.main()

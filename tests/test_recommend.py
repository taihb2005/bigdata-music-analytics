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
    penalty_key,
    primary_artist,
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

    def test_per_artist_cap_counts_collaborations_as_primary_artist(self) -> None:
        r = FakeRedis()
        for index, artist in enumerate(["Solo", "Solo, Guest", "Solo & Friend", "Solo feat. X"]):
            listen(r, "fan", f"S{index}", artist=artist, uts=T0 + index * 60)
        listen(r, "carol", "Other", artist="Else", uts=T0 + 7_200)
        items = recommend(r, "carol", k=10, per_artist=2)["items"]
        self.assertEqual(sum(primary_artist(item["artist"]) == "solo" for item in items), 2)

    def test_primary_artist(self) -> None:
        self.assertEqual(primary_artist("Madvillain, Madlib, MF DOOM"), "madvillain")
        self.assertEqual(primary_artist("Kanye West feat. Jay-Z"), "kanye west")
        self.assertEqual(primary_artist("Daft Punk"), "daft punk")
        self.assertEqual(primary_artist("Ft. Wayne"), "ft. wayne")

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

    def test_rerank_keeps_realtime_label_when_realtime_dominates(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        # B mạnh nhất ở đồ thị nghe cùng, model chỉ đẩy nhẹ; C là gợi ý chính của model.
        self.r.zadd(model_scores_key("carol", "bpr"), {tid("C"): 10.0, tid("B"): 1.0})
        items = {item["track"]: item for item in
                 recommend(self.r, "carol", k=5, rerank_model="bpr", rerank_weight=0.3)["items"]}
        self.assertEqual(items["B"]["source"], "co_listen")

    def test_rerank_skips_tracks_just_heard(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        self.r.zadd(model_scores_key("carol", "bpr"), {tid("A"): 99.0, tid("C"): 1.0})
        items = recommend(self.r, "carol", k=5, rerank_model="bpr")["items"]
        self.assertNotIn(tid("A"), [item["track_id"] for item in items])

    def test_rerank_does_not_also_blend_model_into_realtime(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        self.r.zadd(model_scores_key("carol", "als"), {tid("C"): 10.0})
        self.r.zadd(model_scores_key("carol", "bpr"), {tid("C"): 10.0})
        # weight 0: chỉ còn realtime, B (nghe cùng A nhiều hơn) phải đứng trên C; nếu model bị cộng lén
        # vào điểm realtime thì C sẽ vượt lên.
        with_rerank = recommend(self.r, "carol", k=5, rerank_model="bpr", rerank_weight=0.0)["items"]
        self.assertEqual([item["track"] for item in with_rerank][:2], ["B", "C"])
        without = recommend(self.r, "carol", k=5, rerank_model=None)["items"]
        self.assertEqual(without[0]["track"], "C")  # tắt rerank: model vào qua factor như cũ


    def test_falls_back_to_other_model_when_requested_one_is_missing(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        self.r.zadd(model_scores_key("carol", "als"), {tid("C"): 10.0})   # chỉ có ALS, không có BPR
        result = recommend(self.r, "carol", k=5, rerank_model="bpr", rerank_weight=0.7)
        self.assertEqual(result["rerank_model"], "als")
        self.assertEqual(result["items"][0]["source"], "als_rerank")


    def test_explicit_model_does_not_silently_use_other_model(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        self.r.zadd(model_scores_key("carol", "als"), {tid("C"): 10.0})
        result = recommend(self.r, "carol", rerank_model="bpr", fallback_model=False)
        self.assertIsNone(result["rerank_model"])
        self.assertEqual(result["items"][0]["track"], "B")

    def test_realtime_only_ignores_available_models(self) -> None:
        from stream.processing.model_scores import model_scores_key

        listen(self.r, "carol", "A", uts=T0 + 90_000)
        baseline = recommend(self.r, "carol", rerank_model=None, factor_scores={})
        for model in ("bpr", "als"):
            self.r.zadd(model_scores_key("carol", model), {tid("C"): 100.0})
        result = recommend(self.r, "carol", rerank_model=None, factor_scores={})
        self.assertEqual(result["items"], baseline["items"])
        self.assertIsNone(result["rerank_model"])


class PenaltyTests(unittest.TestCase):
    """Bài gợi ý user đã bấm nghe bị giảm điểm (giảm dần theo thời gian) để nhường chỗ cho bài khác."""

    def setUp(self) -> None:
        self.r = FakeRedis()
        for index, user in enumerate(["u1", "u2", "u3"]):
            listen(self.r, user, "A", uts=T0 + index * 10_000)
            listen(self.r, user, "B", uts=T0 + index * 10_000 + 200)
        listen(self.r, "u4", "A", uts=T0 + 50_000)
        listen(self.r, "u4", "C", uts=T0 + 50_200)
        listen(self.r, "carol", "A", uts=T0 + 90_000)
        self.now = T0 + 90_100

    def tracks(self, **kwargs):
        return [item["track"] for item in recommend(self.r, "carol", k=5, now=self.now, **kwargs)["items"]]

    def test_clicked_recommendation_drops_and_others_move_up(self) -> None:
        from stream.processing.recommend_store import record_penalty

        self.assertEqual(self.tracks()[0], "B")
        record_penalty(self.r, "carol", tid("B"), at=self.now)
        items = recommend(self.r, "carol", k=5, now=self.now)["items"]
        self.assertEqual(items[0]["track"], "C")
        penalized = next(item for item in items if item["track"] == "B")
        self.assertAlmostEqual(penalized["penalty"], 0.8)

    def test_penalty_fades_over_time(self) -> None:
        from stream.processing.recommend_store import PENALTY_HALF_LIFE, PENALTY_MAX_AGE, record_penalty

        record_penalty(self.r, "carol", tid("B"), at=self.now)
        self.now += 3 * PENALTY_HALF_LIFE          # còn phạt 0.8 / 8 = 0.1: B mạnh hơn C nên trở lại đầu
        self.assertEqual(self.tracks()[0], "B")
        self.now += PENALTY_MAX_AGE                # hết hạn: không còn phạt
        self.assertNotIn("penalty", recommend(self.r, "carol", k=5, now=self.now)["items"][0])

    def test_penalties_can_be_turned_off(self) -> None:
        from stream.processing.recommend_store import record_penalty

        record_penalty(self.r, "carol", tid("B"), at=self.now)
        self.assertEqual(self.tracks(apply_penalties=False)[0], "B")

    def test_listening_to_a_served_track_counts_as_click(self) -> None:
        from stream.api.server import AnalyticsReader
        from stream.processing.recommend_store import penalty_key

        reader = AnalyticsReader(self.r, clock=lambda: self.now)
        served = [item["track"] for item in reader.route("/users/carol/recommendations", {"k": ["3"]})["items"]]
        self.assertIn("B", served)
        listen(self.r, "carol", "B", uts=self.now + 120)       # nghe bài vừa được gợi ý
        listen(self.r, "carol", "Z", uts=self.now + 180)       # bài không được gợi ý: không phạt
        self.assertEqual(set(self.r.zsets.get(penalty_key("carol"), {})), {tid("B")})

    def test_old_listens_replayed_later_are_not_clicks(self) -> None:
        from stream.api.server import AnalyticsReader
        from stream.processing.recommend_store import penalty_key

        AnalyticsReader(self.r, clock=lambda: self.now).route("/users/carol/recommendations", {"k": ["3"]})
        listen(self.r, "carol", "B", uts=self.now - 3600)      # nghe TRƯỚC lúc gợi ý (dữ liệu cũ nạp lại)
        self.assertEqual(self.r.zsets.get(penalty_key("carol"), {}), {})

    def test_record_flag_skips_served_log(self) -> None:
        from stream.api.server import AnalyticsReader
        from stream.processing.recommend_store import served_key

        AnalyticsReader(self.r, clock=lambda: self.now).route("/users/carol/recommendations", {"record": ["0"]})
        self.assertEqual(self.r.zsets.get(served_key("carol"), {}), {})

    def test_click_endpoint(self) -> None:
        from stream.api.server import AnalyticsReader, ApiError

        reader = AnalyticsReader(self.r, clock=lambda: self.now)
        result = reader.post("/users/Carol/recommendations/click", {"track_id": tid("B")})
        self.assertEqual((result["username"], result["track_id"]), ("carol", tid("B")))
        self.assertEqual(self.tracks()[0], "C")
        with self.assertRaises(ApiError) as ctx:
            reader.post("/users/carol/recommendations/click", {"track_id": "B"})
        self.assertEqual(ctx.exception.status, 400)
        # Đúng dạng t:<hash> nhưng không có bài này: không ghi phạt rác.
        with self.assertRaises(ApiError) as ctx:
            reader.post("/users/carol/recommendations/click", {"track_id": "t:khongco"})
        self.assertEqual(ctx.exception.status, 404)
        self.assertNotIn("t:khongco", self.r.zsets.get(penalty_key("carol"), {}))

    def test_tracks_above_clicked_one_count_as_skipped(self) -> None:
        from stream.api.server import AnalyticsReader
        from stream.processing.recommend_store import SKIP_DECAY

        reader = AnalyticsReader(self.r, clock=lambda: self.now)
        self.assertEqual(self.tracks()[:2], ["B", "C"])
        result = reader.post("/users/carol/recommendations/click", {"track_id": tid("C"), "shown": [tid("B"), tid("C")]})
        self.assertEqual(result["skipped"], [tid("B")])
        items = {item["track"]: item for item in recommend(self.r, "carol", k=5, now=self.now)["items"]}
        self.assertAlmostEqual(items["B"]["skip_penalty"], round(1 - SKIP_DECAY, 4))
        self.assertNotIn("penalty", items["B"])
        self.assertAlmostEqual(items["C"]["penalty"], 0.8)
        self.assertNotIn("skip_penalty", items["C"])

    def test_repeated_skips_stop_at_floor(self) -> None:
        from stream.processing.recommend_store import SKIP_FLOOR, record_skips

        for _ in range(20):
            record_skips(self.r, "carol", [tid("B")])
        item = next(item for item in recommend(self.r, "carol", k=5, now=self.now)["items"] if item["track"] == "B")
        self.assertAlmostEqual(item["skip_penalty"], round(1 - SKIP_FLOOR, 4))
        self.assertNotIn("skip_penalty", recommend(self.r, "carol", k=5, now=self.now,
                                                    apply_penalties=False)["items"][0])

    def test_click_without_shown_uses_served_order(self) -> None:
        from stream.api.server import AnalyticsReader
        from stream.processing.recommend_store import skip_key

        reader = AnalyticsReader(self.r, clock=lambda: self.now)
        served = [item["track_id"] for item in reader.route("/users/carol/recommendations", {"k": ["3"]})["items"]]
        result = reader.post("/users/carol/recommendations/click", {"track_id": served[1]})
        self.assertEqual(result["skipped"], served[:1])
        self.assertEqual(set(self.r.zsets.get(skip_key("carol"), {})), {served[0]})

    def test_listening_to_served_track_skips_tracks_above(self) -> None:
        from stream.api.server import AnalyticsReader
        from stream.processing.recommend_store import skip_key

        reader = AnalyticsReader(self.r, clock=lambda: self.now)
        served = [item["track"] for item in reader.route("/users/carol/recommendations", {"k": ["3"]})["items"]]
        self.assertEqual(served[:2], ["B", "C"])
        listen(self.r, "carol", "C", uts=self.now + 120)       # nghe bài hạng 2 -> bài hạng 1 bị bỏ qua
        self.assertEqual(set(self.r.zsets.get(penalty_key("carol"), {})), {tid("C")})
        self.assertEqual(set(self.r.zsets.get(skip_key("carol"), {})), {tid("B")})

    def test_click_with_unrelated_or_bad_shown(self) -> None:
        from stream.api.server import AnalyticsReader, ApiError
        from stream.processing.recommend_store import skip_key

        reader = AnalyticsReader(self.r, clock=lambda: self.now)
        result = reader.post("/users/carol/recommendations/click", {"track_id": tid("C"), "shown": [tid("B")]})
        self.assertEqual(result["skipped"], [])                 # bài bấm không nằm trong danh sách đang hiện
        self.assertEqual(self.r.zsets.get(skip_key("carol"), {}), {})
        with self.assertRaises(ApiError) as ctx:
            reader.post("/users/carol/recommendations/click", {"track_id": tid("C"), "shown": "B"})
        self.assertEqual(ctx.exception.status, 400)

    def test_bad_rerank_is_client_error(self) -> None:
        from stream.api.server import AnalyticsReader, ApiError

        with self.assertRaises(ApiError) as ctx:
            AnalyticsReader(self.r).route("/users/carol/recommendations", {"rerank": ["xyz"]})
        self.assertEqual(ctx.exception.status, 400)


class PopularityCacheTests(unittest.TestCase):
    """Bảng thịnh hành 24h tính sẵn (Spark/nạp bù), API chỉ đọc nên không bị chậm khi máy tải nặng."""

    def test_api_reads_precomputed_table(self) -> None:
        from stream.processing.recommend_store import _popular, refresh_popular

        r = FakeRedis()
        listen(r, "u1", "Old", uts=T0)
        self.assertEqual(_popular(r)[0][0], tid("Old"))  # chưa có bảng: tự tính một lần
        for user in ("u2", "u3"):
            listen(r, user, "New", uts=T0 + 3600)
        self.assertEqual(_popular(r)[0][0], tid("Old"))  # API không tự tính lại, kể cả sang giờ mới
        self.assertTrue(refresh_popular(r, min_interval=0))
        self.assertEqual(_popular(r)[0][0], tid("New"))

    def test_refresh_is_throttled(self) -> None:
        from stream.processing.recommend_store import POP_CACHE_SECONDS, _popular, refresh_popular

        r = FakeRedis()
        self.assertFalse(refresh_popular(r))             # chưa có lượt nghe nào
        listen(r, "u1", "Old", uts=T0)
        self.assertTrue(refresh_popular(r))
        for user in ("u2", "u3"):
            listen(r, user, "New", uts=T0 + 60)
        self.assertFalse(refresh_popular(r))             # vừa tính xong: chờ POP_CACHE_SECONDS
        r.sleep(POP_CACHE_SECONDS + 1)
        self.assertTrue(refresh_popular(r))
        self.assertEqual(_popular(r)[0][0], tid("New"))

    def test_pipeline_refreshes_after_micro_batch(self) -> None:
        from stream.processing.recommend_store import POP_CACHE_KEY

        r = FakeRedis()
        store = HBaseStore(connection=FakeConnection())
        args = (store, r, r.register_script(UPDATE_LUA), FakeProducer, PipelineConfig())
        process_events([bronze_event(user="alice", track="A", uts=T0)], *args)
        self.assertEqual(r.zrevrange(POP_CACHE_KEY, 0, -1), [tid("A")])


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
        # UPDATE_LUA đã khử trùng: pipeline không ghi thêm rec:seen, cũng không ghi top theo ngày.
        self.assertEqual(list(r.scan_iter("*:rec:seen:*")), [])
        self.assertEqual(sorted({key.rsplit(":", 1)[1] for key in r.scan_iter("*:day:*")}), ["summary"])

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

    def test_long_term_metric_scores_tracks_heard_within_horizon(self) -> None:
        from stream.tools.evaluate_recs import FutureListens, evaluate

        rows = []
        # Mỗi user nghe X_i, rồi Y_i ngay sau, rồi Z_i sau 2 ngày. Gợi ý (sau X) gồm Y và Z nhờ đồ thị nghe-cùng-nhau,
        # nên thước đo dài hạn phải thấy được Z dù hit@k (chỉ bài ngay tiếp theo) không chấm nó.
        for user in range(40):
            group = user % 4
            base = T0 + user * 4000
            for offset, track in ((0, f"X{group}"), (100, f"Y{group}"), (2 * 86400, f"Z{group}")):
                rows.append(analytics_values(adapt_event(bronze_event(
                    user=f"u{user}", track=track, artist=f"Ar{track}", uts=base + offset))))
        rows.sort(key=lambda v: (int(v["played_epoch"]), v["event_id"]))

        future = FutureListens(rows)
        first = next(i for i, v in enumerate(rows) if v["username"] == "u0")
        self.assertIsNone(future.tracks_after(first, "u0", 7 * 86400))               # dữ liệu không phủ đủ 7 ngày
        self.assertEqual(len(future.tracks_after(first, "u0", 3 * 86400)), 2)        # Y (ngay sau) và Z (2 ngày sau)
        self.assertEqual(len(future.tracks_after(first, "u0", 3600)), 1)             # chỉ Y
        self.assertIsNone(future.tracks_after(len(rows) - 1, rows[-1]["username"], 3600))  # hết dữ liệu phía sau

        report = evaluate(FakeRedis(), rows, train_ratio=0.5, k=3, max_evals=100, progress_every=0,
                          horizon_days=1, long_k=5)
        long = report["long_term"]
        self.assertGreater(long["evaluated"], 0)
        self.assertIn("hit@5_1d", report["results"]["co_listen"])
        self.assertGreaterEqual(report["results"]["co_listen"]["hit@5_1d"], report["results"]["co_listen"]["hit@10"])
        self.assertIsNone(evaluate(FakeRedis(), rows, train_ratio=0.5, k=3, max_evals=5, progress_every=0,
                                   horizon_days=0)["long_term"])

    def test_eval_with_models_trains_only_on_the_past(self) -> None:
        from stream.processing.model_scores import model_scores_key
        from stream.tools.evaluate_recs import evaluate, model_methods

        rows = []
        for user in range(40):
            base = T0 + user * 4000
            for offset, track in ((0, f"X{user % 4}"), (100, "Hit"), (200, f"Y{user % 4}")):
                rows.append(analytics_values(adapt_event(bronze_event(
                    user=f"u{user}", track=track, artist=f"Ar{track}", uts=base + offset))))
        r = FakeRedis()
        report = evaluate(r, rows, train_ratio=0.5, k=3, max_evals=50, progress_every=0,
                          methods=model_methods(), with_models=True)
        self.assertEqual(report["models"]["users"], 20)                   # chỉ user ở nửa đầu
        self.assertFalse(r.zsets.get(model_scores_key("u39", "bpr")))     # user tương lai không có điểm model
        self.assertIn("bpr_w0.5", report["results"])


if __name__ == "__main__":
    unittest.main()

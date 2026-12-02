from __future__ import annotations

import unittest

from batch.gold.recommendation.interactions import build_interaction_matrix


class InteractionMatrixTests(unittest.TestCase):
    def test_builds_sparse_matrix_and_aggregates_repeated_listens(self) -> None:
        matrix = build_interaction_matrix([
            {"username": "alice", "track_id": "b"},
            {"username": "alice", "track_id": "b"},
            {"username": "alice", "track_id": "a"},
            {"username": "bob", "track_id": "a"},
        ])
        self.assertEqual(matrix.user_ids, ("alice", "bob"))
        self.assertEqual(matrix.item_ids, ("a", "b"))
        self.assertEqual(matrix.matrix.shape, (2, 2))
        self.assertGreater(float(matrix.matrix[0, 1]), float(matrix.matrix[0, 0]))


    def test_arrow_builder_matches_dict_builder(self) -> None:
        import pyarrow as pa

        from batch.gold.recommendation.interactions import build_interaction_matrix_from_arrow

        rows = [
            {"user_id": "bob", "track_id": "t:2"}, {"user_id": " alice ", "track_id": "t:2"},
            {"user_id": "alice", "track_id": "t:2"}, {"user_id": "alice", "track_id": "t:1"},
            {"user_id": "carol", "track_id": None}, {"user_id": "", "track_id": "t:3"},
        ]
        for mode in ("log1p", "count"):
            old = build_interaction_matrix(rows, weight_mode=mode)
            new = build_interaction_matrix_from_arrow(pa.Table.from_pylist(rows), weight_mode=mode)
            self.assertEqual((old.user_ids, old.item_ids), (new.user_ids, new.item_ids))
            self.assertEqual((old.matrix != new.matrix).nnz, 0)

    def test_track_metadata_takes_latest_names(self) -> None:
        import pyarrow as pa

        from batch.gold.recommendation.interactions import track_metadata_from_arrow

        table = pa.Table.from_pylist([
            {"track_id": "t:1", "track_name": "Old", "artist_name": "X", "album_name": "", "artist_id": "a:x", "listened_at": 1},
            {"track_id": "t:1", "track_name": "New", "artist_name": "X", "album_name": "LP", "artist_id": "a:x", "listened_at": 2},
            {"track_id": "t:2", "track_name": "Other", "artist_name": "Y", "album_name": "", "artist_id": "a:y", "listened_at": 1},
        ])
        meta = track_metadata_from_arrow(table, ["t:1"])
        self.assertEqual(meta, {"t:1": {"track": "New", "artist": "X", "album": "LP", "artist_id": "a:x"}})


class TrackMetadataStoreTests(unittest.TestCase):
    def test_fills_missing_without_overwriting_realtime(self) -> None:
        from stream.processing.model_scores import store_track_metadata
        from stream.processing.recommend_store import track_key
        from tests.fakes import FakeRedis

        r = FakeRedis()
        r.hset(track_key("t:1"), mapping={"track": "Realtime", "artist": "X", "album": "", "artist_id": "a:x"})
        written = store_track_metadata(r, {
            "t:1": {"track": "Batch", "artist": "X", "album": "", "artist_id": "a:x"},
            "t:2": {"track": "Only batch", "artist": "Y", "album": "", "artist_id": "a:y"},
            "t:3": {"track": "", "artist": "Z"},   # thiếu tên: bỏ qua
        })
        self.assertEqual(written, 1)
        self.assertEqual(r.hgetall(track_key("t:1"))["track"], "Realtime")
        self.assertEqual(r.hgetall(track_key("t:2"))["track"], "Only batch")
        self.assertFalse(r.exists(track_key("t:3")))


if __name__ == "__main__":
    unittest.main()

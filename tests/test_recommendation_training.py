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


class ModelParamsFromEnvTests(unittest.TestCase):
    def test_defaults_when_env_empty(self) -> None:
        from batch.gold.recommendation.trainer import DEFAULT_PARAMS, model_params_from_env

        self.assertEqual(model_params_from_env("als", {}), DEFAULT_PARAMS["als"])
        self.assertEqual(model_params_from_env("BPR", {}), DEFAULT_PARAMS["bpr"])

    def test_model_specific_env_wins_over_shared(self) -> None:
        from batch.gold.recommendation.trainer import model_params_from_env

        env = {"RECOMMENDATION_FACTORS": "32", "RECOMMENDATION_BPR_FACTORS": "16",
               "RECOMMENDATION_REGULARIZATION": "0.5", "RECOMMENDATION_BPR_LEARNING_RATE": "",
               "RECOMMENDATION_ITERATIONS": "7"}
        als = model_params_from_env("als", env)
        bpr = model_params_from_env("bpr", env)
        self.assertEqual((als["factors"], als["regularization"], als["iterations"]), (32, 0.5, 7))
        self.assertNotIn("learning_rate", als)
        self.assertEqual(bpr["factors"], 16)
        self.assertIsInstance(bpr["factors"], int)
        self.assertEqual(bpr["learning_rate"], 0.01)  # chuỗi rỗng = dùng mặc định

    def test_unknown_model_rejected(self) -> None:
        from batch.gold.recommendation.trainer import model_params_from_env

        with self.assertRaises(ValueError):
            model_params_from_env("knn", {})


class SpeedModelJobTests(unittest.TestCase):
    def test_both_models_publish_to_speed_redis_and_their_own_gold_prefix(self):
        import os
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from unittest.mock import Mock, patch

        import pyarrow as pa

        from batch.datalake.storage import LocalDiskStorageClient
        from batch.gold.recommendation import job
        from stream.processing.model_scores import load_model_scores
        from tests.fakes import FakeRedis

        table = pa.Table.from_pylist([
            {"user_id": user, "track_id": track, "track_name": track, "artist_name": "Artist",
             "artist_id": "a:1", "album_name": "Album", "listened_at": 10}
            for user, track in [("alice", "t:1"), ("alice", "t:2"), ("bob", "t:2"), ("bob", "t:3")]
        ])
        speed = FakeRedis()
        speed.ping = Mock(return_value=True)
        env = {"MINIO_GOLD_PREFIX": "batch_analysis", "RECOMMENDATION_GOLD_PREFIX": "speed-models",
               "RECOMMENDATION_FACTORS": "4", "RECOMMENDATION_ITERATIONS": "2", "RECOMMENDATION_THREADS": "1",
               "SPEED_REDIS_URL": "redis://speed.example:6380/0", "SPEED_REDIS_PASSWORD": "test"}
        with (
            TemporaryDirectory() as tmp,
            patch.dict(os.environ, env, clear=True),
            patch.object(job.MinioConfig, "from_env"),
            patch.object(job, "MinioStorageClient", return_value=LocalDiskStorageClient(tmp)),
            patch.object(job, "read_silver_table_from_minio", return_value=table),
            patch.object(job.Redis, "from_url", return_value=speed) as connect,
        ):
            report = job.train_recommendation_models(run_epoch=123, top_n=1)
            retry = job.train_recommendation_models(run_epoch=123, top_n=1)
            self.assertEqual(report["models"], retry["models"])
            connect.assert_called_with(env["SPEED_REDIS_URL"], password="test", decode_responses=True)
            for model in ("als", "bpr"):
                output_dir = Path(tmp, "gold", "speed-models", model, "123")
                self.assertTrue((output_dir / "_manifest.json").is_file())
                self.assertTrue((output_dir / f"{model}_recommendations.parquet").is_file())
                self.assertTrue(load_model_scores(speed, "alice", model=model))
            self.assertFalse(Path(tmp, "gold", "batch_analysis").exists())


if __name__ == "__main__":
    unittest.main()

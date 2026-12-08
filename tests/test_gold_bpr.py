"""Exercise Silver-trained BPR publication and the Compose HTTP entry point."""
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

import pyarrow as pa
from deltalake import CommitProperties, write_deltalake

from batch.datalake.storage import LocalDiskStorageClient
from batch.gold import bpr_job
from batch.gold.bpr_job import SCHEMA
from batch.gold.catalog import Settings
from batch.gold.delta_recommendations import DeltaRecommendationStore
from batch.gold.recommendation import job
from batch.gold.recommendation.interactions import read_silver_table
from stream.processing.model_scores import load_model_scores, model_scores_key
from stream.processing.recommend_store import POP_LATEST_KEY, pop_key
from tests.fakes import FakeRedis


class BprTests(unittest.TestCase):
    def test_gold_and_speed_share_silver_model_even_after_redis_retry(self):
        from api.server import AnalyticsReader

        tracks = [f"t{i:02d}" for i in range(13)]
        listens = {"alice": tracks[:1], "bob": tracks[1:7], "carol": tracks[6:], "all": tracks}
        silver = pa.Table.from_pylist([
            {"user_id": user, "track_id": track, "track_name": f"Bài {track}", "artist_name": f"Nghệ sĩ {track}",
             "album_name": "Album", "artist_id": f"a:{track}", "listened_at": 10}
            for user, history in listens.items() for track in history
        ])
        speed = FakeRedis()
        for model in ("als", "bpr"):
            speed.zadd(model_scores_key("removed", model), {"old": 0.5})
        speed.zadd(model_scores_key("all", "bpr"), {"heard": 1.0})
        env = {"RECOMMENDATION_BPR_FACTORS": "4", "RECOMMENDATION_BPR_ITERATIONS": "5",
               "RECOMMENDATION_THREADS": "1", "MINIO_GOLD_BUCKET": "gold",
               "BPR_POSTGRES_HOST": "pg", "BPR_POSTGRES_PASSWORD": "test",
               "RECOMMENDATION_GOLD_PREFIX": "recommendation"}
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_deltalake(root / "silver", silver)
            storage = LocalDiskStorageClient(root)
            settings = Settings("localhost", False, "test", "test", "gold", "bpr", str(root / "silver"))
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(Settings, "for_bpr_recommendations", return_value=settings),
                patch.object(Settings, "delta_uri", return_value=str(root / "gold" / "bpr")),
                patch.object(job.MinioConfig, "from_env"),
                patch.object(job, "MinioStorageClient", return_value=storage),
                patch.object(bpr_job, "MinioStorageClient", return_value=storage),
                patch.object(job, "read_silver_table_from_minio", side_effect=lambda *a, columns, **kw:
                             read_silver_table(str(root / "silver"), columns)),
                patch.object(job, "train_model", wraps=job.train_model) as train,
                patch.object(bpr_job.psycopg, "connect") as postgres,
                patch.object(bpr_job, "register_vector"),
                patch.object(job.Redis, "from_url", return_value=speed),
            ):
                with patch.object(bpr_job, "refresh_speed_scores", side_effect=ConnectionError("Redis down")):
                    with self.assertRaises(ConnectionError):
                        bpr_job.refresh_bpr_recommendations(123)
                store = DeltaRecommendationStore(settings, algorithm="bpr")
                snapshot = store.latest()
                rows = store.page(snapshot, "user_recommendations", 0, 50, user_id="alice")["rows"]
                report = bpr_job.refresh_bpr_recommendations(123)
                self.assertEqual(report["run_id"], snapshot["run_id"])
                self.assertEqual(store.latest()["delta_version"], snapshot["delta_version"])
                self.assertEqual(bpr_job.refresh_bpr_recommendations(122)["status"], "superseded")
                train.assert_called_once()
                postgres.assert_called_once()
                cur = postgres.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
                writes = cur.copy.return_value.__enter__.return_value.write_row.call_args_list
                factors = {}
                for call in writes:
                    digest, key, vector = call.args[0]
                    self.assertEqual(digest, snapshot["model_sha256"])
                    factors[key] = vector
                self.assertEqual(set(factors), set(listens) | set(tracks))
                self.assertAlmostEqual(float(factors["alice"] @ factors[rows[0]["track_id"]]), rows[0]["score"])

                scores = load_model_scores(speed, "alice", model="bpr")
                self.assertEqual(set(scores), set(tracks[1:]))
                self.assertEqual([row["rank"] for row in rows], list(range(1, 11)))
                self.assertEqual([row["score"] for row in rows], sorted(scores.values(), reverse=True)[:10])
                for row in rows:
                    self.assertEqual(row["score"], scores[row["track_id"]])
                    self.assertEqual(row["track_name"], f"Bài {row['track_id']}")
                self.assertFalse(load_model_scores(speed, "all", model="bpr"))
                self.assertFalse(load_model_scores(speed, "removed", model="bpr"))
                self.assertTrue(load_model_scores(speed, "removed", model="als"))
                trending = rows[1]["track_id"]
                speed.zadd(POP_LATEST_KEY, {"latest": 3600})
                speed.zadd(pop_key(3600), {trending: 1})
                result = AnalyticsReader(speed).route("/users/alice/recommendations", {"record": ["0"]})
                self.assertEqual(result["rerank_model"], "bpr")
                first = result["items"][0]
                self.assertEqual(first["track_id"], trending)
                self.assertEqual(first["score"], round(0.7 + 0.3 * scores[trending] / max(scores.values()), 4))

                bpr_job.refresh_bpr_recommendations(124, top_n=1)
                new_rows = store.page(store.latest(), "user_recommendations", 0, 50, user_id="alice")["rows"]
                self.assertEqual(len(new_rows), 10)
                self.assertEqual(load_model_scores(speed, "alice", model="bpr"),
                                 {new_rows[0]["track_id"]: new_rows[0]["score"]})

    def test_compose_entry_point_serves_both_delta_tables(self):
        run = "20261207T004500000000Z_12345678"
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            row = {"rank": 1, "user_id": "alice", "track_id": "a", "track_name": "ALS song",
                   "artist_name": "Artist", "score": 0.5}
            als = pa.Table.from_pylist([{**row, "run_id": run, "run_date": "2026-12-07",
                                         "silver_version": 2, "generated_at_utc": "2026-12-07T00:45:00Z"}])
            write_deltalake(root / "als", als)
            bpr = pa.Table.from_pylist([{**row, "track_id": "b", "track_name": "BPR song"}], schema=SCHEMA)
            write_deltalake(root / "bpr", bpr, commit_properties=CommitProperties(custom_metadata={
                "run_id": run, "model_sha256": "a" * 64, "generated_at_utc": "2026-12-07T00:45:00Z",
            }))
            # Exercise the real server and handler, with only storage location and port redirected.
            class CheckServer(ThreadingHTTPServer):
                def serve_forever(server):
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        serving = pool.submit(super().serve_forever, 0.01)
                        try:
                            base = f"http://127.0.0.1:{server.server_port}/batch/gold/recommendations"
                            for query, song in (("", "ALS song"), ("&algorithm=als", "ALS song"),
                                                ("&algorithm=bpr", "BPR song")):
                                with urlopen(base + "/user_recommendations?user_id=alice" + query, timeout=5) as r:
                                    self.assertEqual(r.status, 200)
                                    self.assertEqual(json.load(r)["rows"][0]["track_name"], song)
                            with self.assertRaises(HTTPError) as ctx:
                                urlopen(base + "?algorithm=unknown", timeout=5)
                            self.assertEqual(ctx.exception.code, 400)
                            ctx.exception.close()
                        finally:
                            server.shutdown()
                        serving.result()

            env = {"MINIO_ENDPOINT": "localhost:9000", "MINIO_SECURE": "false", "MINIO_ACCESS_KEY": "test",
                   "MINIO_SECRET_KEY": "testing123", "MINIO_GOLD_BUCKET": "gold", "GOLD_SILVER_PATH": "silver",
                   "MINIO_GOLD_PREFIX": "analytics", "MINIO_GOLD_ALS_PREFIX": "als", "MINIO_GOLD_BPR_PREFIX": "bpr"}
            with patch.dict(os.environ, env), patch.object(Settings, "delta_uri", lambda s: str(root / s.prefix)), \
                    patch("batch.gold.api.ThreadingHTTPServer", CheckServer), \
                    patch("sys.argv", ["api.server", "--port", "0", "--host", "127.0.0.1",
                                       "--redis-url", "redis://unused", "--hbase-host", "unused"]):
                runpy.run_module("api.server", run_name="__main__")
                store = DeltaRecommendationStore(Settings.for_als_recommendations())
                manifest = store.latest()
                write_deltalake(root / "als", als.slice(0, 0), mode="overwrite")
                self.assertEqual(store.page(manifest, "user_recommendations", 0, 10)["total"], 1)

    def test_bpr_prefix_cannot_overlap_als_analytics_or_legacy_cleanup(self):
        for prefix in ("user_recommendations", "user_recommendations/bpr", "batch_analysis/bpr",
                       "recommendations/bpr", "/"):
            with self.subTest(prefix=prefix), patch.dict(os.environ, {
                "MINIO_GOLD_BPR_PREFIX": prefix, "MINIO_GOLD_ALS_PREFIX": "user_recommendations",
                "MINIO_GOLD_PREFIX": "batch_analysis",
            }), self.assertRaises(ValueError):
                Settings.for_bpr_recommendations()

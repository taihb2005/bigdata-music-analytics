"""Exercise notebook inference and the same HTTP entry point as Docker Compose."""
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

import numpy as np
import pyarrow as pa
from deltalake import CommitProperties, write_deltalake

from batch.gold.bpr_job import recommendation_batches, SCHEMA
from batch.gold.bpr_model import load_bpr, recommend_bpr
from batch.gold.catalog import Settings
from batch.gold.delta_recommendations import DeltaRecommendationStore


class BprTests(unittest.TestCase):
    def test_export_uses_every_model_user_masks_seen_and_preserves_names(self):
        tracks = [f"t{i:02d}" for i in range(13)]
        names = [f"Bài {i} (Live) feat. X" for i in range(13)]
        def pack(values):
            return np.frombuffer(json.dumps(values, ensure_ascii=False).encode(), np.uint8)

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "listening_bpr.npz"
            np.savez_compressed(path, user_ids=["a", "b", "c"], track_ids=tracks,
                                artist_names=pack(["Nghệ sĩ & Y"] * 13), track_names=pack(names),
                                item_factors=np.array([[i, 1] for i in range(13)], dtype="float32"),
                                user_factors=np.array([[1, 0], [0, 1], [1, 0]], dtype="float32"),
                                seen_offsets=[0, 1, 12, 25], seen_indices=[12, *range(11), *range(13)],
                                popularity=np.arange(13))
            model = load_bpr(path)
            with patch("batch.gold.bpr_job.recommend_bpr", wraps=recommend_bpr) as infer:
                rows = pa.Table.from_batches(recommendation_batches(model), schema=SCHEMA).to_pylist()
            self.assertEqual([call.args[1] for call in infer.call_args_list], ["a", "b", "c"])
            self.assertTrue(all(call.kwargs == {"k": 10} for call in infer.call_args_list))
        self.assertEqual([r["track_id"] for r in rows], tracks[11:1:-1] + tracks[11:])
        self.assertEqual([r["rank"] for r in rows], [*range(1, 11), 1, 2])
        self.assertEqual([r["user_id"] for r in rows], ["a"] * 10 + ["b"] * 2)
        self.assertEqual(rows[0]["track_name"], names[11])
        self.assertEqual(rows[0]["artist_name"], "Nghệ sĩ & Y")
        self.assertEqual(rows[0]["score"], 11)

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

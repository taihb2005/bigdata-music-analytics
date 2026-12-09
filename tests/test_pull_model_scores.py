"""Speed kéo điểm ALS/BPR batch đã xuất trên MinIO rồi nạp vào Redis (stream/tools/pull_model_scores.py)."""
from __future__ import annotations

import io
import json
import unittest
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from batch.datalake.storage import LocalDiskStorageClient
from stream.processing.model_scores import load_model_scores, model_scores_key
from stream.processing.recommend_store import track_key
from stream.tools.pull_model_scores import latest_run, pull_model
from tests.fakes import FakeRedis

DAY = 86400


def export_run(storage, epoch, rows, *, model="bpr", manifest=True):
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buffer)
    base = f"recommendation/{model}/{epoch}"
    storage.upload_bytes("gold", f"{base}/{model}_recommendations.parquet", buffer.getvalue())
    if manifest:
        storage.upload_bytes("gold", f"{base}/_manifest.json", json.dumps(
            {"model": model, "recommendations": f"{model}_recommendations.parquet", "users": 1}).encode())


class PullModelScoresTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = TemporaryDirectory()
        self.storage = LocalDiskStorageClient(self.tmp.name)
        self.r = FakeRedis()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def pull(self, now, **kwargs):
        return pull_model(self.storage, self.r, bucket="gold", prefix="recommendation", model="bpr",
                          ttl_days=7, now=now, **kwargs)

    def test_latest_run_needs_manifest(self) -> None:
        names = ["p/100/_manifest.json", "p/100/x.parquet", "p/200/x.parquet", "p/150/_manifest.json", "p/abc/_manifest.json"]
        self.assertEqual(latest_run(names, "p"), "p/150")          # 200 chưa có manifest: đang ghi dở
        self.assertIsNone(latest_run(["p/1/x.parquet"], "p"))

    def test_loads_latest_completed_run_replacing_old_users(self) -> None:
        self.r.zadd(model_scores_key("gone", "bpr"), {"t:old": 1.0})      # user của lần trước, không còn
        export_run(self.storage, 1000, [{"user_id": "alice", "track_id": "t:a", "score": 0.1, "rank": 1}])
        export_run(self.storage, 2000, [{"user_id": "alice", "track_id": "t:b", "score": 0.9, "rank": 1,
                                         "track": "Song B", "artist": "Band", "album": "", "artist_id": "a:1"}])
        export_run(self.storage, 3000, [{"user_id": "alice", "track_id": "t:c", "score": 0.5, "rank": 1}],
                   manifest=False)                                          # chưa xong
        result = self.pull(now=2000 + DAY)
        self.assertEqual((result["status"], result["run"], result["rows"]), ("loaded", "recommendation/bpr/2000", 1))
        self.assertEqual(load_model_scores(self.r, "alice", model="bpr"), {"t:b": 0.9})
        self.assertFalse(self.r.exists(model_scores_key("gone", "bpr")))
        self.assertEqual(self.r.hget(track_key("t:b"), "track"), "Song B")
        self.assertEqual(result["metadata_written"], 1)

    def test_ttl_counts_from_training_time_and_skips_expired_runs(self) -> None:
        export_run(self.storage, 1000, [{"user_id": "alice", "track_id": "t:a", "score": 0.1, "rank": 1}])
        result = self.pull(now=1000 + 6 * DAY)
        self.assertEqual(result["ttl_hours"], 24.0)
        self.assertEqual(self.r.expires[model_scores_key("alice", "bpr")], DAY)  # FakeRedis: now=0
        self.assertEqual(self.pull(now=1000 + 8 * DAY)["status"], "expired")

    def test_missing_prefix(self) -> None:
        self.assertEqual(self.pull(now=0)["status"], "missing")


if __name__ == "__main__":
    unittest.main()

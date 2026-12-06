import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import write_deltalake
from filelock import FileLock
from requests import Response

from batch.embeddings import DIMENSIONS, MODEL, sync_track_embeddings


def response(status, body):
    result = Response()
    result.status_code = status
    result._content = json.dumps(body).encode()
    return result


class BatchEmbeddingsTest(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.silver = self.root / "silver"
        self.output = self.root / "embeddings"
        session = patch("batch.embeddings.requests.Session")
        self.http = session.start().return_value.__enter__.return_value
        self.addCleanup(session.stop)
        self.http.post.side_effect = lambda url, json, timeout: response(
            200, {"embeddings": [[0.25] * DIMENSIONS for _ in json["input"]]}
        )

    def artist(self, name):
        write_deltalake(self.silver / "dim_artist", pa.table({
            "artist_id": ["a1"], "artist_name": [name], "tags": [["artist tag"]],
        }), mode="overwrite")

    def tracks(self, titles, listens=1):
        write_deltalake(self.silver / "dim_track", pa.table({
            "track_id": [f"t{i}" for i in range(len(titles))],
            "track_name": titles, "artist_id": ["a1"] * len(titles),
            "tags": pa.array([[] if i == 0 else ["rock"] for i in range(len(titles))],
                             type=pa.list_(pa.string())),
            "playcount": [listens] * len(titles),
        }), mode="overwrite", schema_mode="overwrite")

    def sync(self):
        return sync_track_embeddings(self.silver, self.output, "http://ollama")

    def test_repeated_listens_and_catalog_changes(self):
        self.artist("A feat. B")
        self.tracks(["Song (Live)"])
        self.assertEqual(self.sync()["embedded"], 1)
        first = self.http.post.call_args.kwargs["json"]
        self.assertEqual(first, {"model": MODEL, "input": ["clustering: Track: Song (Live) | Artist: A feat. B | Tags: artist tag"]})
        self.tracks(["Song (Live)"], listens=2)
        self.assertEqual(self.sync()["embedded"], 0)
        self.assertEqual(self.http.post.call_count, 1)
        self.tracks(["Song (Live)", "Song (Remastered)"])
        self.assertEqual(self.sync()["embedded"], 1)
        self.artist("Artist Updated")
        self.assertEqual(self.sync()["embedded"], 2)
        rows = pq.read_table(self.output).to_pylist()
        self.assertEqual(sorted(r["track_id"] for r in rows), ["t0", "t1"])
        self.assertTrue(all(len(r["embedding"]) == DIMENSIONS and len(r["input_hash"]) == 64 for r in rows))

    def test_failed_update_keeps_previous_vector_and_can_retry(self):
        self.artist("A")
        self.tracks(["Original"])
        self.sync()
        old = pq.read_table(self.output)
        self.tracks(["Changed"])
        self.http.post.side_effect = [response(200, {"embeddings": [[]]})]
        with self.assertRaises(ValueError):
            self.sync()
        self.assertEqual(old, pq.read_table(self.output))
        self.http.post.side_effect = [
            response(404, {"error": "model not found"}),
            response(200, {"status": "success"}),
            response(200, {"embeddings": [[0.5] * DIMENSIONS]}),
        ]
        self.assertEqual(self.sync()["embedded"], 1)
        self.assertEqual(self.http.post.call_args_list[-2].args[0], "http://ollama/api/pull")
        self.assertNotEqual(old, pq.read_table(self.output))
        self.assertEqual(self.sync()["embedded"], 0)

    def test_empty_install_and_overlapping_run(self):
        self.assertEqual(self.sync()["status"], "waiting_for_silver")
        self.assertFalse(self.silver.exists())
        with FileLock(self.output / ".sync.lock"):
            self.assertEqual(self.sync()["status"], "already_running")
        self.http.post.assert_not_called()

    def test_beat_and_worker_routing(self):
        from batch.scheduler.celery_app import app, EMBEDDING_QUEUE
        from batch.scheduler.tasks import sync_track_embeddings as task

        entry = app.conf.beat_schedule["hourly-track-embeddings"]
        self.assertEqual(entry["task"], task.name)
        self.assertEqual(entry["schedule"].minute, {45})
        self.assertEqual(entry["options"]["queue"], EMBEDDING_QUEUE)
        self.assertEqual(app.amqp.router.route({}, task.name)["queue"].name, EMBEDDING_QUEUE)

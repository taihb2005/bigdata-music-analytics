"""Opt-in Spark Silver tests: RUN_BATCH_SPARK_TEST=1 (chạy bên trong image music-airflow:local dưới trần 2.5GB)."""
from __future__ import annotations

import base64
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

import pyarrow.fs as fs

from batch.common.config import BatchSilverConfig
from batch.common.fact_listen import FACT_LISTEN_FIELDS
from batch.common.ids import (
    make_album_id,
    make_artist_id,
    make_track_id,
    normalize_text,
    user_key,
)
from batch.common.spark import session as spark_session
from batch.datalake.storage import MockStorageClient
from batch.gold.catalog import Settings as GoldSettings
from batch.gold.parquet import GoldStore
from batch.gold.spark_job import refresh as gold_spark_refresh
from batch.silver.job import BronzeToSilverJob
from batch.silver.spark_delta_writer import SparkDeltaLakeManager
from batch.silver.spark_job import SparkBronzeToSilverJob
from tests.test_bronze_to_silver import compress_jsonl, make_sample_event
from tests.test_gold import DiskObjects


@unittest.skipUnless(os.getenv("RUN_BATCH_SPARK_TEST") == "1", "requires the batch Spark + Delta runtime")
class TestSparkBronzeToSilverAcceptance(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = spark_session("silver-spark-acceptance-tests", shuffle_partitions=2)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def tearDown(self) -> None:
        self.spark.catalog.clearCache()

    def _make_job(self, tmp_dir: str, storage: MockStorageClient, **cfg_overrides) -> SparkBronzeToSilverJob:
        base = Path(tmp_dir)
        cfg = BatchSilverConfig(
            pipeline_version="1.0.0",
            silver_base_path=str(base / "silver"),
            quality_base_path=str(base / "quality"),
            demo_silver_base_path=str(base / "silver_demo"),
            lock_file_path=base / ".lock",
            future_event_threshold_seconds=300,
            engine="spark",
            spark_shuffle_partitions=2,
            **cfg_overrides,
        )
        manager = SparkDeltaLakeManager(cfg, spark=self.spark)
        return SparkBronzeToSilverJob(config=cfg, storage=storage, delta_manager=manager)

    def test_01_idempotency_rerun_same_files_and_pipeline_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev1 = make_sample_event(uts=1700000100)
            ev2 = make_sample_event(uts=1700000400, track_name="La Isla Bonita")
            storage.upload_bytes("bronze", "events/events_p0_1_2_1700001000.jsonl.gz", compress_jsonl([ev1, ev2]))

            job = self._make_job(tmp, storage)
            rep1 = job.run()
            self.assertEqual(rep1.status, "succeeded")
            self.assertTrue(rep1.reconciliation_passed)
            self.assertEqual(rep1.input_records, 2)
            self.assertEqual(rep1.inserted_records, 2)
            self.assertEqual(len(job.delta.read_rows("fact_listen")), 2)
            self.assertEqual(len(job.delta.read_rows("record_audit")), 2)

            rep2 = job.run()
            self.assertEqual(rep2.status, "succeeded")
            self.assertTrue(rep2.reconciliation_passed)
            self.assertEqual(rep2.input_records, 0)
            self.assertEqual(rep2.inserted_records, 0)
            self.assertEqual(len(job.delta.read_rows("fact_listen")), 2)
            self.assertEqual(len(job.delta.read_rows("record_audit")), 2)

    def test_02_same_track_same_user_different_timestamps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev1 = make_sample_event(username="Alice", track_name="Vogue", uts=1700000100)
            ev2 = make_sample_event(username="Alice", track_name="Vogue", uts=1700000500)
            storage.upload_bytes("bronze", "events/events_p0_1_2_1700001000.jsonl.gz", compress_jsonl([ev1, ev2]))

            job = self._make_job(tmp, storage)
            rep = job.run()
            self.assertEqual(rep.inserted_records, 2)
            facts = job.delta.read_rows("fact_listen")
            self.assertEqual(len(facts), 2)
            self.assertNotEqual(facts[0]["event_id"], facts[1]["event_id"])

    def test_03_duplicate_event_across_two_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev_older = make_sample_event(
                username="Alice",
                track_name="Vogue",
                uts=1700000100,
                ingested_at="2023-11-14T22:16:00+00:00",
                loved="0",
            )
            ev_newer = make_sample_event(
                username="Alice",
                track_name="Vogue",
                uts=1700000100,
                ingested_at="2023-11-14T22:20:00+00:00",
                loved="1",
            )
            storage.upload_bytes("bronze", "events/events_p0_1_1_1700001000.jsonl.gz", compress_jsonl([ev_older]))
            storage.upload_bytes("bronze", "events/events_p0_2_2_1700002000.jsonl.gz", compress_jsonl([ev_newer]))

            job = self._make_job(tmp, storage)
            rep = job.run()
            self.assertTrue(rep.reconciliation_passed)
            self.assertEqual(rep.valid_records, 2)
            self.assertEqual(rep.duplicate_in_batch, 1)
            self.assertEqual(rep.unique_valid_records, 1)
            self.assertEqual(rep.inserted_records, 1)

            facts = job.delta.read_rows("fact_listen")
            self.assertEqual(len(facts), 1)
            self.assertTrue(facts[0]["loved"])

            versions = job.delta.read_rows("listen_versions")
            self.assertEqual(len(versions), 2)
            self.assertEqual(sum(1 for v in versions if v["is_selected"]), 1)

            audits = job.delta.read_rows("record_audit")
            self.assertEqual(sorted(a["status"] for a in audits), ["DUPLICATE_IN_BATCH", "VALID_SELECTED"])

    def test_04_case_whitespace_unicode_key_unification_with_stream(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev = make_sample_event(
                username="  ALICE_User  ",
                track_name="  Đừng   Làm Trái Tim Anh Đau  ",
                artist_name="  Sơn Tùng   M-TP ",
                album_name="  Single   2024 ",
                uts=1700000100,
            )
            storage.upload_bytes("bronze", "events/events_p0_1_1_1700001000.jsonl.gz", compress_jsonl([ev]))

            job = self._make_job(tmp, storage)
            job.run()
            fact = job.delta.read_rows("fact_listen")[0]

            expected_uid = user_key("  ALICE_User  ")
            expected_anorm = normalize_text("  Sơn Tùng   M-TP ")
            expected_tnorm = normalize_text("  Đừng   Làm Trái Tim Anh Đau  ")
            expected_alnorm = normalize_text("  Single   2024 ")
            self.assertEqual(fact["user_id"], expected_uid)
            self.assertEqual(fact["track_id"], make_track_id(expected_anorm, expected_tnorm))
            self.assertEqual(fact["artist_id"], make_artist_id(expected_anorm))
            self.assertEqual(fact["album_id"], make_album_id(expected_anorm, expected_alnorm))
            self.assertEqual(fact["event_id"], ev["event_id"])
            self.assertEqual(fact["track_name"], "Đừng   Làm Trái Tim Anh Đau")
            self.assertEqual(list(fact.keys()), FACT_LISTEN_FIELDS)

    def test_05_06_07_13_missing_album_mbid_duration_loved_and_artist_counts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev = make_sample_event(
                album_name="",
                album_mbid="0a89a600-a205-42e6-8d5e-75c1e53dc80e",
                track_mbid="not-a-valid-uuid",
                artist_mbid="",
                duration="0",
                loved=None,
                track_userplaycount=None,
                artist_userplaycount="",
                album_userplaycount=None,
                metadata_errors=["album:no_name"],
            )
            storage.upload_bytes("bronze", "events/events_p0_1_1_1700001000.jsonl.gz", compress_jsonl([ev]))

            job = self._make_job(tmp, storage)
            rep = job.run()
            self.assertEqual(rep.inserted_records, 1)
            self.assertEqual(rep.metadata_incomplete_records, 1)

            fact = job.delta.read_rows("fact_listen")[0]
            self.assertIsNone(fact["album_id"])
            self.assertIsNone(fact["album_name"])
            self.assertIsNone(fact["album_mbid"])
            self.assertIsNone(fact["track_mbid"])
            self.assertIsNone(fact["artist_mbid"])
            self.assertIsNone(fact["duration_ms"])
            self.assertFalse(fact["loved"])

            self.assertEqual(len(job.delta.read_rows("dim_album")), 0)
            self.assertEqual(len(job.delta.read_rows("user_item_stats")), 0)

            dim_artist = job.delta.read_rows("dim_artist")[0]
            self.assertIsNone(dim_artist["listeners"])
            self.assertIsNone(dim_artist["playcount"])
            self.assertTrue(len(dim_artist["similar"]) > 0)

            audit = job.delta.read_rows("record_audit")[0]
            self.assertIn("LOVED_MISSING", audit["quality_flags"])
            self.assertIn("INVALID_MBID:track_mbid", audit["quality_flags"])

    def test_08_quarantine_invalid_json_utf8_schema_missing_fields_timestamps_future(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            valid_ev = make_sample_event(uts=1700000100, ingested_at="2023-11-14T22:16:00+00:00")
            bad_utf8 = b"\xff\xfe\xfd invalid utf8 bytes"
            bad_json = "{not valid json"
            bad_ver = make_sample_event()
            bad_ver["schema_version"] = "2.0"
            missing_field = make_sample_event()
            missing_field["scrobble_event"]["name"] = "   "
            bad_uts = make_sample_event()
            bad_uts["scrobble_event"]["date"]["uts"] = "not_a_number"
            bad_ingested = make_sample_event()
            bad_ingested["ingested_at"] = "2023-11-14T22:16:00"
            future_ev = make_sample_event(uts=1700001000, ingested_at="2023-11-14T22:15:00+00:00")
            demo_ev = make_sample_event(source="demo")

            payload = compress_jsonl(
                [bad_utf8, bad_json, bad_ver, missing_field, bad_uts, bad_ingested, future_ev, demo_ev, valid_ev]
            )
            storage.upload_bytes("bronze", "events/events_p0_1_9_1700001000.jsonl.gz", payload)

            job = self._make_job(tmp, storage)
            rep = job.run()
            self.assertTrue(rep.reconciliation_passed)
            self.assertEqual(rep.input_records, 9)
            self.assertEqual(rep.excluded_records, 1)
            self.assertEqual(rep.rejected_records, 7)
            self.assertEqual(rep.valid_records, 1)
            self.assertEqual(rep.inserted_records, 1)

            q_rows = job.delta.read_rows("quarantine")
            self.assertEqual(len(q_rows), 7)
            utf8_row = next(r for r in q_rows if r["line_number"] == 1)
            self.assertIsNone(utf8_row["raw_payload"])
            self.assertEqual(base64.b64decode(utf8_row["raw_bytes_b64"]), bad_utf8)
            self.assertEqual(len(job.delta.read_rows("fact_listen", is_demo=True)), 1)

    def test_09_late_event_and_batch_plus_target_coalesce(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            # Lần 1: snapshot tốt có country="Vietnam", realname="Alice Nguyen", track_tags=["pop"]
            ev_t1 = make_sample_event(
                username="Alice",
                track_name="Coalesce Song",
                uts=1700040000,
                ingested_at="2023-11-15T10:00:00+00:00",
                user_playcount="6000",
                country="Vietnam",
                realname="Alice Nguyen",
                track_tags=[{"name": "Pop"}],
            )
            storage.upload_bytes("bronze", "events/events_p0_1_1_1700040000.jsonl.gz", compress_jsonl([ev_t1]))
            job = self._make_job(tmp, storage)
            job.run()

            # Lần 2: 1 event trễ (crawled_at cũ hơn -> không được ghi lùi playcount)
            # + 2 event mới hơn: bản mới nhất thiếu country & tags=[], bản cũ hơn trong batch có tags=["80s"]
            ev_late = make_sample_event(
                username="Alice",
                track_name="Older Song",
                uts=1699600000,
                ingested_at="2023-11-10T08:00:00+00:00",
                user_playcount="4000",
                country="Japan",
            )
            ev_batch_older = make_sample_event(
                username="Alice",
                track_name="Coalesce Song",
                uts=1700050000,
                ingested_at="2023-11-16T08:00:00+00:00",
                user_playcount="6100",
                country=None,
                track_tags=[{"name": "80s"}],
            )
            ev_batch_newest = make_sample_event(
                username="Alice",
                track_name="Coalesce Song",
                uts=1700060000,
                ingested_at="2023-11-17T08:00:00+00:00",
                user_playcount="6200",
                country=None,
                realname=None,
                track_tags=[],
            )
            storage.upload_bytes(
                "bronze",
                "events/events_p0_2_4_1700060000.jsonl.gz",
                compress_jsonl([ev_late, ev_batch_older, ev_batch_newest]),
            )
            job.run()

            dim_u = job.delta.read_rows("dim_user")[0]
            self.assertEqual(dim_u["playcount"], 6200)
            self.assertEqual(dim_u["country"], "Vietnam")
            self.assertEqual(dim_u["real_name"], "Alice Nguyen")

            dim_tracks = {r["track_name"]: r for r in job.delta.read_rows("dim_track")}
            self.assertEqual(dim_tracks["Coalesce Song"]["tags"], ["80s"])

            audits = job.delta.read_rows("record_audit")
            all_retained = [note for row in audits for note in row["retained_fields"]]
            self.assertTrue(any(n.startswith("dim_track.tags:batch:") for n in all_retained), all_retained)
            self.assertIn("dim_user.country:target_delta", all_retained)

    def test_10_midnight_and_sunday_utc_iso_dow(self) -> None:
        from datetime import datetime, timezone

        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            sun_ts = int(datetime(2023, 11, 19, 23, 59, 59, tzinfo=timezone.utc).timestamp())
            mon_ts = int(datetime(2023, 11, 20, 0, 0, 0, tzinfo=timezone.utc).timestamp())
            ev_sun = make_sample_event(uts=sun_ts, ingested_at="2023-11-20T01:00:00+00:00")
            ev_mon = make_sample_event(uts=mon_ts, ingested_at="2023-11-20T01:00:00+00:00", track_name="Track Mon")
            storage.upload_bytes("bronze", "events/events_p0_1_2_1700500000.jsonl.gz", compress_jsonl([ev_sun, ev_mon]))

            job = self._make_job(tmp, storage)
            job.run()
            facts = {r["listened_at"]: r for r in job.delta.read_rows("fact_listen")}
            self.assertEqual((facts[sun_ts]["listened_date"], facts[sun_ts]["dow"], facts[sun_ts]["hour"]), ("2023-11-19", 7, 23))
            self.assertEqual((facts[mon_ts]["listened_date"], facts[mon_ts]["dow"], facts[mon_ts]["hour"]), ("2023-11-20", 1, 0))

    def test_11_ignore_tmp_and_dead_letter_and_handle_corrupted_gzip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev = make_sample_event(uts=1700000100)
            storage.upload_bytes("bronze", "events/events_p0_1_1_1700001000.jsonl.gz.tmp", compress_jsonl([ev]))
            storage.upload_bytes("bronze", "events/dead_letter/dlq_1.jsonl.gz", compress_jsonl([ev]))
            storage.upload_bytes("bronze", "events/events_p0_2_2_1700002000.jsonl.gz", b"corrupted gzip bytes")
            storage.upload_bytes("bronze", "events/events_p0_3_3_1700003000.jsonl.gz", compress_jsonl([ev]))

            job = self._make_job(tmp, storage)
            rep = job.run()
            self.assertEqual(rep.status, "succeeded")
            self.assertTrue(rep.reconciliation_passed)
            self.assertEqual(len(rep.failed_files), 1)
            self.assertEqual(rep.input_records, 1)
            self.assertEqual(rep.inserted_records, 1)
            self.assertEqual(len(job.delta.read_rows("processed_files")), 1)

    def test_12_retry_after_failure_between_fact_and_dimension_merge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev1 = make_sample_event(uts=1700000100, track_name="Song A")
            ev2 = make_sample_event(uts=1700000200, track_name="Song B")
            storage.upload_bytes("bronze", "events/events_p0_1_2_1700001000.jsonl.gz", compress_jsonl([ev1, ev2]))

            job = self._make_job(tmp, storage)
            with self.assertRaises(RuntimeError):
                job.run(fail_after_fact_merge=True)

            self.assertEqual(len(job.delta.read_rows("fact_listen")), 2)
            self.assertEqual(len(job.delta.read_rows("dim_track")), 0)
            self.assertEqual(len(job.delta.read_rows("processed_files")), 0)

            rep_retry = job.run(fail_after_fact_merge=False)
            self.assertEqual(rep_retry.status, "succeeded")
            self.assertTrue(rep_retry.reconciliation_passed)
            self.assertEqual(rep_retry.already_present_records, 2)
            self.assertEqual(rep_retry.inserted_records, 0)
            self.assertEqual(len(job.delta.read_rows("dim_track")), 2)
            self.assertEqual(len(job.delta.read_rows("processed_files")), 1)

    def test_spark_vacuum_and_gold_compatibility(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            ev = make_sample_event(uts=1736121600, track_name="Gold Compatible Song", source="lastfm")
            demo_ev = make_sample_event(uts=1736121700, track_name="Demo Vacuum Song", source="demo")
            storage.upload_bytes("bronze", "events/events_p0_1_2_1736122000.jsonl.gz", compress_jsonl([ev, demo_ev]))

            root = Path(tmp)
            job = self._make_job(tmp, storage)
            rep = job.run()
            self.assertEqual(rep.status, "succeeded")

            fact_dir = root / "silver" / "fact_listen"
            demo_fact_dir = root / "silver_demo" / "fact_listen"
            now = time.time()
            old_orphan = fact_dir / "old_unreferenced.parquet"
            old_orphan.write_bytes(b"old-orphan")
            os.utime(old_orphan, (now - 25 * 3600, now - 25 * 3600))

            recent_orphan = fact_dir / "recent_unreferenced.parquet"
            recent_orphan.write_bytes(b"recent-orphan")
            os.utime(recent_orphan, (now - 2 * 3600, now - 2 * 3600))

            demo_old = demo_fact_dir / "demo_old_unreferenced.parquet"
            demo_old.write_bytes(b"demo-old")
            os.utime(demo_old, (now - 26 * 3600, now - 26 * 3600))

            dry = job.delta.vacuum_silver_tables(retention_hours=24, dry_run=True)
            self.assertIn("old_unreferenced.parquet", dry["tables"]["fact_listen"])
            self.assertIn("demo_old_unreferenced.parquet", dry["tables"]["demo/fact_listen"])
            self.assertTrue(old_orphan.exists())

            real = job.delta.vacuum_silver_tables(retention_hours=24, dry_run=False)
            self.assertGreaterEqual(real["total_deleted_files"], 2)
            self.assertFalse(old_orphan.exists())
            self.assertFalse(demo_old.exists())
            self.assertTrue(recent_orphan.exists())

            # Chạy Gold Spark trực tiếp lên bảng Delta do Silver Spark tạo
            gold_cfg = GoldSettings(
                "localhost:9000",
                False,
                "test",
                "test",
                (root / "gold").as_posix(),
                "batch",
                str(fact_dir),
            )
            store = GoldStore(gold_cfg)
            store.client, store.filesystem = DiskObjects(), fs.LocalFileSystem()
            gold_res = gold_spark_refresh(store, spark=self.spark)
            self.assertEqual(gold_res["status"], "published")
            self.assertEqual(gold_res["rows"], 1)


@unittest.skipUnless(os.getenv("RUN_BATCH_SPARK_TEST") == "1", "requires the batch Spark + Delta runtime")
class TestSparkSilverStressAndLifecycle(unittest.TestCase):
    def test_30k_events_chunked_staging_and_session_lifecycle_under_memory_cap(self) -> None:
        """Kiểm thử 30.000 dòng với chunk_rows=2000 + tự khởi tạo/đóng SparkSession trong trần 2.5GB."""
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            total_per_file = 6000
            for file_idx in range(5):
                events = [
                    make_sample_event(
                        username=f"user_{idx % 150}",
                        track_name=f"Track {idx % 400}",
                        artist_name=f"Artist {idx % 80}",
                        album_name=f"Album {idx % 120}",
                        uts=1700000000 + file_idx * 10000 + idx,
                    )
                    for idx in range(total_per_file)
                ]
                storage.upload_bytes(
                    "bronze",
                    f"events/events_p0_{file_idx}_stress.jsonl.gz",
                    compress_jsonl(events),
                )

            root = Path(tmp)
            cfg = BatchSilverConfig(
                pipeline_version="1.0.0",
                silver_base_path=str(root / "silver"),
                quality_base_path=str(root / "quality"),
                demo_silver_base_path=str(root / "silver_demo"),
                lock_file_path=root / ".lock",
                engine="spark",
                parse_chunk_rows=2000,
                spark_shuffle_partitions=4,
            )
            with patch.dict(os.environ, {"BATCH_SPARK_DRIVER_MEMORY": "1024m"}, clear=False):
                report = BronzeToSilverJob(config=cfg, storage=storage).run()

            self.assertEqual(report.status, "succeeded")
            self.assertTrue(report.reconciliation_passed)
            self.assertEqual(report.input_records, 30000)
            self.assertEqual(report.valid_records, 30000)
            self.assertEqual(report.inserted_records, 30000)
            # Kiểm tra SparkSession do job tự tạo đã được đóng sạch sau khi chạy xong
            from pyspark.sql import SparkSession

            self.assertIsNone(SparkSession.getActiveSession())


if __name__ == "__main__":
    unittest.main()

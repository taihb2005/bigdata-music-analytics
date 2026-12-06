"""Tests for Gold Spark ALS (7-day trend + trending cold-start), Delta Lake storage, and 00:45 UTC+7 schedule."""
from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

import pyarrow as pa
from deltalake import write_deltalake

from batch.gold.__main__ import (
    next_als_deadline_after_success,
    should_run_als_on_startup,
)
from batch.common.config import AlsConfig, AlsScheduleConfig
from batch.gold.als_job import purge_legacy_knn_tables
from batch.gold.api import ApiError, GoldReader
from batch.gold.catalog import Settings
from batch.gold.delta_recommendations import DeltaRecommendationStore


class AlsScheduleTests(unittest.TestCase):
    def test_default_schedule_is_0045_utc7_equals_1745_utc(self):
        with patch.dict(os.environ, {}, clear=True):
            cfg = AlsScheduleConfig.from_env()
        self.assertEqual(cfg.mode, "daily")
        self.assertEqual(cfg.daily_hour_utc, 17)
        self.assertEqual(cfg.daily_minute_utc, 45)

    def test_utc7_time_override_converts_to_utc(self):
        with patch.dict(os.environ, {"GOLD_ALS_DAILY_TIME_UTC7": "00:45"}, clear=True):
            cfg = AlsScheduleConfig.from_env()
        self.assertEqual((cfg.daily_hour_utc, cfg.daily_minute_utc), (17, 45))

    def test_should_run_on_startup_bootstrap_and_catchup(self):
        cfg = AlsScheduleConfig()
        now = datetime(2026, 12, 6, 18, 0, tzinfo=timezone.utc)  # 01:00 UTC+7
        run_now, reason = should_run_als_on_startup(None, cfg, now)
        self.assertTrue(run_now)
        self.assertEqual(reason, "bootstrap_empty_gold_als")

        # Completed before today's 17:45 UTC slot -> catchup
        stale_marker = {"completed_at_utc": "2026-12-06T17:00:00Z"}
        run_stale, reason_stale = should_run_als_on_startup(stale_marker, cfg, now)
        self.assertTrue(run_stale)
        self.assertEqual(reason_stale, "catchup_missed_daily_slot")

        # Completed after today's 17:45 UTC slot -> wait for tomorrow
        fresh_marker = {"completed_at_utc": "2026-12-06T17:46:00Z"}
        run_fresh, reason_fresh = should_run_als_on_startup(fresh_marker, cfg, now)
        self.assertFalse(run_fresh)
        self.assertEqual(reason_fresh, "waiting_for_schedule")

    def test_next_deadline_after_success(self):
        cfg = AlsScheduleConfig()
        due = datetime(2026, 12, 6, 17, 45, tzinfo=timezone.utc)
        now = datetime(2026, 12, 6, 17, 47, tzinfo=timezone.utc)
        nxt = next_als_deadline_after_success(now, due, cfg)
        self.assertEqual(nxt, datetime(2026, 12, 7, 17, 45, tzinfo=timezone.utc))


class LegacyKnnPurgeTests(unittest.TestCase):
    def test_purge_legacy_knn_tables_deletes_all_objects_under_prefix(self):
        fake_client = MagicMock()
        fake_client.bucket_exists.return_value = True
        fake_client.list_objects.return_value = [
            MagicMock(object_name="recommendations/20261201T004500Z_abc/_manifest.json"),
            MagicMock(object_name="recommendations/20261201T004500Z_abc/item_similar_tracks/part-00000.parquet"),
            MagicMock(object_name="recommendations/20261201T004500Z_abc/user_recommendations/part-00000.parquet"),
        ]
        fake_client.remove_objects.return_value = []

        settings = Settings("localhost:9000", False, "minio", "secret", "gold", "user_recommendations", "s3a://silver/fact_listen")
        with patch.object(settings, "client", return_value=fake_client):
            report = purge_legacy_knn_tables(settings)

        self.assertEqual(report["deleted_objects"], 3)
        self.assertEqual(report["prefix"], "recommendations")
        fake_client.remove_objects.assert_called_once()


class DeltaRecommendationStoreTests(unittest.TestCase):
    def test_delta_store_and_gold_reader_serve_top20_and_reject_item_similar_tracks(self):
        with TemporaryDirectory() as tmp:
            table_dir = Path(tmp) / "user_recommendations"
            rows = []
            for rank in range(1, 21):
                rows.append(
                    {
                        "user_id": "alice",
                        "rank": rank,
                        "track_id": f"trk_{rank:02d}",
                        "track_name": f"Track {rank}",
                        "artist_id": "art_1",
                        "artist_name": "Artist 1",
                        "score": round(1.0 / rank, 4),
                        "rec_source": "als_7d" if rank <= 15 else "trending_7d_fallback",
                        "run_id": "20261206T174500000000Z_deadbeef",
                        "run_date": "2026-12-07",
                        "window_start_ts": 1700000000,
                        "window_end_ts": 1700604800,
                        "silver_version": 5,
                        "generated_at_utc": "2026-12-06T17:45:10Z",
                    }
                )
            table = pa.Table.from_pylist(rows)
            write_deltalake(str(table_dir), table, mode="overwrite")

            settings = Settings("localhost:9000", False, "minio", "secret", "gold", "user_recommendations", "s3a://silver/fact_listen")
            rec_store = DeltaRecommendationStore(settings, table_uri=str(table_dir))
            reader = GoldReader(store=None, rec_store=rec_store)

            manifest = reader.route("/batch/gold/recommendations", {})
            self.assertEqual(manifest["algorithm"], "spark_als_implicit_7d")
            self.assertEqual(manifest["tables"]["user_recommendations"]["rows"], 20)

            page = reader.route(
                "/batch/gold/recommendations/user_recommendations",
                {"user_id": ["alice"], "limit": ["20"]},
            )
            self.assertEqual(page["total"], 20)
            self.assertEqual(len(page["rows"]), 20)
            self.assertEqual([r["rank"] for r in page["rows"]], list(range(1, 21)))
            self.assertEqual(page["rows"][0]["rec_source"], "als_7d")
            self.assertEqual(page["rows"][19]["rec_source"], "trending_7d_fallback")

            with self.assertRaises(ApiError) as ctx:
                reader.route("/batch/gold/recommendations/item_similar_tracks", {})
            self.assertEqual(ctx.exception.status, 404)


class SparkAlsPipelineTests(unittest.TestCase):
    def test_spark_als_7d_and_cold_start_trending(self):
        from batch.gold.als_recommender import (
            build_top_n_recommendations,
            build_trending_7d,
            fit_and_recommend_als,
            prepare_7d_interactions,
        )
        from batch.gold.spark import session

        try:
            spark = session("test-gold-als")
        except Exception as exc:  # pragma: no cover - local Java/Spark unavailable
            self.skipTest(f"Local Spark unavailable: {exc}")

        try:
            anchor_ts = 1_700_604_800
            data = []
            # 25 tracks in the last 7 days across active users u1, u2, u3
            for i in range(1, 26):
                data.append(("u1", f"t{i:02d}", f"Track {i}", "a1", "Artist 1", anchor_ts - i * 3600, i % 3 == 0))
                if i <= 15:
                    data.append(("u2", f"t{i:02d}", f"Track {i}", "a1", "Artist 1", anchor_ts - i * 7200, False))
                if i >= 10:
                    data.append(("u3", f"t{i:02d}", f"Track {i}", "a1", "Artist 1", anchor_ts - i * 5400, True))
            # Old event (14 days ago) for u_old -> outside 7-day window (cold-start)
            data.append(("u_old", "t99", "Old Track", "a9", "Artist 9", anchor_ts - 14 * 86400, False))

            df_silver = spark.createDataFrame(
                data,
                "user_id string, track_id string, track_name string, artist_id string, artist_name string, listened_at long, loved boolean",
            )
            # Chỉ giữ t01..t20 trong dim_track (loại t21..t25 ngoài dim_track)
            dim_tracks = [(f"t{i:02d}", f"Dim Track {i}", "a1") for i in range(1, 21)]
            df_dim_track = spark.createDataFrame(dim_tracks, "track_id string, track_name string, artist_id string")
            df_dim_artist = spark.createDataFrame([("a1", "Dim Artist 1")], "artist_id string, artist_name string")

            cfg = AlsConfig(rank=4, max_iter=3, num_blocks=2, top_n=20)
            df_interactions, df_catalog, win = prepare_7d_interactions(
                df_silver,
                cfg,
                anchor_ts=anchor_ts,
                df_dim_track=df_dim_track,
                df_dim_artist=df_dim_artist,
            )
            self.assertEqual(win["window_end_ts"], anchor_ts)
            self.assertEqual(win["window_start_ts"], anchor_ts - 7 * 86400)
            self.assertEqual(df_interactions.where("user_id = 'u_old'").count(), 0)
            self.assertEqual(df_interactions.where("track_id = 't25'").count(), 0)

            df_trending = build_trending_7d(df_interactions, cfg)
            df_als = fit_and_recommend_als(df_interactions, cfg)
            df_all_users = spark.createDataFrame([("u1",), ("u2",), ("u3",), ("u_old",)], "user_id string")

            df_final = build_top_n_recommendations(
                df_all_users,
                df_als,
                df_trending,
                df_catalog,
                silver_version=1,
                run_id="20261206T174500000000Z_12345678",
                run_date="2026-12-07",
                window_start_ts=win["window_start_ts"],
                window_end_ts=win["window_end_ts"],
                generated_at_utc="2026-12-06T17:45:00Z",
                config=cfg,
            )

            rows = df_final.collect()
            self.assertEqual(len(rows), 80)  # 4 users * 20 tracks
            u_old_rows = [r for r in rows if r["user_id"] == "u_old"]
            self.assertEqual(len(u_old_rows), 20)
            self.assertTrue(all(r["rec_source"] == "trending_7d_fallback" for r in u_old_rows))
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()

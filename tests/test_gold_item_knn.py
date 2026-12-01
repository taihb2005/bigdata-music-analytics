"""Unit and 4GB Spark integration tests for scheduled Gold Item-KNN recommendations."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
import importlib.util
import io
from pathlib import Path
import shutil
import tempfile
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import os

from minio.error import S3Error
import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

from batch.gold import knn_constants
from batch.gold.__main__ import (
    SharedSparkHolder,
    daily_slot_utc,
    next_daily_run_utc,
    next_knn_deadline_after_success,
    should_run_knn_on_startup,
    watch_loop,
)
from batch.gold.api import ApiError, GoldReader
from batch.gold.catalog import Settings
from batch.gold.knn_constants import (
    ITEM_SIMILAR_TRACKS_TABLE,
    KNN_PIPELINE_VERSION,
    USER_RECOMMENDATIONS_TABLE,
    ItemKnnConfig,
    KnnScheduleConfig,
    parse_daily_hhmm,
)
from batch.gold.parquet import GoldStore


class DiskObjects:
    """Local-directory S3 object store fake used for real Parquet verification."""

    def bucket_exists(self, bucket):
        return Path(bucket).is_dir()

    def make_bucket(self, bucket):
        Path(bucket).mkdir(parents=True, exist_ok=True)

    def get_object(self, bucket, key):
        try:
            stream = io.BytesIO((Path(bucket) / key).read_bytes())
        except FileNotFoundError:
            raise S3Error(
                response=None, code="NoSuchKey", message="missing", resource=key, request_id="", host_id=""
            ) from None
        stream.release_conn = lambda: None
        return stream

    def fput_object(self, bucket, key, file):
        path = Path(bucket) / key
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(file, path)

    def put_object(self, bucket, key, stream, length, content_type):
        path = Path(bucket) / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(stream.read())

    def list_objects(self, bucket, prefix, recursive=False):
        base = Path(bucket) / prefix
        if base.exists():
            for p in sorted(base.rglob("*") if recursive else base.iterdir()):
                yield SimpleNamespace(
                    is_dir=p.is_dir(),
                    object_name=p.relative_to(bucket).as_posix() + ("/" if p.is_dir() else ""),
                )


class GoldKnnConstantsAndScheduleTest(unittest.TestCase):
    """Fast checks for centralized constants, validation, and daily 00:45 UTC scheduling."""

    def test_constants_module_is_spark_free_and_exposes_4gb_defaults(self) -> None:
        self.assertEqual(knn_constants.GOLD_CONTAINER_MEMORY_LIMIT, "4g")
        self.assertEqual(knn_constants.SPARK_DRIVER_MEMORY, "2200m")
        self.assertEqual(knn_constants.SPARK_BROADCAST_THRESHOLD, "2m")
        self.assertEqual(knn_constants.KNN_SCHEDULE_MODE, "daily")
        self.assertEqual((knn_constants.KNN_DAILY_HOUR_UTC, knn_constants.KNN_DAILY_MINUTE_UTC), (0, 45))
        self.assertEqual(knn_constants.TOP_N_RECOMMENDATIONS, 20)
        self.assertEqual(knn_constants.KNN_K, 50)
        self.assertEqual(knn_constants.REPEAT_GAMMA, 0.25)

    def test_config_env_overrides_validation_and_manifest_fingerprint(self) -> None:
        base_cfg = ItemKnnConfig()
        with patch.dict(
            os.environ,
            {
                "GOLD_KNN_TOP_N": "15",
                "GOLD_KNN_REPEAT_GAMMA": "0.35",
                "GOLD_KNN_ALLOW_REPEAT": "false",
                "GOLD_KNN_USER_SCORING_BATCH_SIZE": "500",
            },
            clear=False,
        ):
            overridden = ItemKnnConfig.from_env()
        self.assertEqual(overridden.top_n, 15)
        self.assertAlmostEqual(overridden.repeat_gamma, 0.35)
        self.assertFalse(overridden.allow_repeat)
        self.assertEqual(overridden.user_scoring_batch_size, 500)
        self.assertNotEqual(base_cfg.to_manifest_dict(), overridden.to_manifest_dict())

        # Pure execution batching change must not invalidate published manifest fingerprint
        same_math = replace(base_cfg, user_scoring_batch_size=123, pair_partitions=8)
        self.assertEqual(base_cfg.to_manifest_dict(), same_math.to_manifest_dict())

        for bad_kwargs in (
            {"repeat_gamma": 1.2},
            {"repeat_gamma": -0.1},
            {"top_n": 0},
            {"half_life_days": 0.0},
            {"min_cooccurrence": 0},
            {"user_scoring_batch_size": 0},
        ):
            with self.subTest(bad_kwargs=bad_kwargs), self.assertRaises(ValueError):
                replace(base_cfg, **bad_kwargs)

        self.assertEqual(parse_daily_hhmm("00:45"), (0, 45))
        with self.assertRaises(ValueError):
            parse_daily_hhmm("25:00")

    def test_daily_0045_utc_startup_catchup_and_midday_skip_logic(self) -> None:
        cfg = ItemKnnConfig()
        sched = KnnScheduleConfig()  # daily at 00:45 UTC
        hp = cfg.to_manifest_dict()

        # 1. Empty Gold -> bootstrap immediately even at 15:00 UTC
        now_midday = datetime(2026, 12, 2, 15, 0, tzinfo=timezone.utc)
        self.assertEqual(
            should_run_knn_on_startup(None, hp, sched, now_midday),
            (True, "bootstrap_empty_gold"),
        )

        # 2. Before 00:45 UTC (at 00:20 UTC, while Silver 00:30 hasn't finished yet) with yesterday's run
        yesterday_manifest = {
            "completed_at_utc": "2026-12-01T00:48:10+00:00",
            "hyperparameters": hp,
        }
        now_0020 = datetime(2026, 12, 2, 0, 20, tzinfo=timezone.utc)
        self.assertEqual(
            should_run_knn_on_startup(yesterday_manifest, hp, sched, now_0020),
            (False, "waiting_for_schedule"),
        )
        self.assertEqual(
            next_daily_run_utc(now_0020, 0, 45),
            datetime(2026, 12, 2, 0, 45, tzinfo=timezone.utc),
        )

        # 3. Worker started late at 01:10 UTC and missed today's 00:45 UTC -> catchup immediately!
        now_0110 = datetime(2026, 12, 2, 1, 10, tzinfo=timezone.utc)
        self.assertEqual(
            should_run_knn_on_startup(yesterday_manifest, hp, sched, now_0110),
            (True, "catchup_missed_daily_slot"),
        )

        # 4. Today's 00:45 UTC already completed at 00:47 UTC -> restarting at 14:30 UTC skips mid-day run!
        today_manifest = {
            "completed_at_utc": "2026-12-02T00:47:05+00:00",
            "hyperparameters": hp,
        }
        self.assertEqual(
            should_run_knn_on_startup(today_manifest, hp, sched, now_midday),
            (False, "waiting_for_schedule"),
        )
        self.assertEqual(
            next_daily_run_utc(now_midday, 0, 45),
            datetime(2026, 12, 3, 0, 45, tzinfo=timezone.utc),
        )

        # 5. Editing a constant in knn_constants.py triggers immediate refresh on restart
        changed_hp = replace(cfg, top_n=30).to_manifest_dict()
        self.assertEqual(
            should_run_knn_on_startup(today_manifest, changed_hp, sched, now_midday),
            (True, "hyperparameters_changed"),
        )

        # 6. Advancing after 00:45:00 UTC moves cleanly to tomorrow's 00:45:00 UTC without double-firing
        due = daily_slot_utc(datetime(2026, 12, 2, 0, 45, tzinfo=timezone.utc), 0, 45)
        finished = datetime(2026, 12, 2, 0, 45, 0, 200000, tzinfo=timezone.utc)
        self.assertEqual(
            next_knn_deadline_after_success(finished, due, sched),
            datetime(2026, 12, 3, 0, 45, tzinfo=timezone.utc),
        )

    def test_watch_loop_isolates_analytics_and_knn_errors(self) -> None:
        cfg = ItemKnnConfig()
        sched = KnnScheduleConfig()
        now = datetime(2026, 12, 2, 0, 45, tzinfo=timezone.utc)

        class DummyRecStore:
            def latest(self):
                return None

        stop = Event()
        calls: list[str] = []

        def fake_analytics(_store, spark=None):
            calls.append("analytics")
            raise RuntimeError("transient analytics error")

        def fake_knn(_store, spark=None, config=None, *, force=False):
            calls.append("knn")
            stop.set()
            return {"status": "published"}

        holder = SharedSparkHolder(
            Settings("localhost:9000", False, "a", "b", "gold", "batch_analysis", "silver")
        )
        holder.get = lambda: "fake-spark"  # type: ignore[method-assign]

        with (
            patch("batch.gold.__main__.refresh_analytics", side_effect=fake_analytics),
            patch("batch.gold.__main__._run_knn_refresh", side_effect=fake_knn),
            patch.dict(os.environ, {"BATCH_ENGINE": "spark"}, clear=False),
        ):
            watch_loop(
                target="all",
                analytics_store=object(),  # type: ignore[arg-type]
                rec_store=DummyRecStore(),  # type: ignore[arg-type]
                spark_holder=holder,
                analytics_interval=900,
                knn_cfg=cfg,
                schedule_cfg=sched,
                stop=stop,
                clock=lambda: now,
            )

        self.assertEqual(calls, ["analytics", "knn"])


class GoldRecommendationsStoreAndApiTest(unittest.TestCase):
    """Exercises multi-part Parquet publication and HTTP routes without Spark."""

    def setUp(self) -> None:
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        base = Path(self.scratch.name)
        disk = DiskObjects()
        local_fs = fs.LocalFileSystem()

        base_cfg = Settings(
            "localhost:9000", False, "test", "test", (base / "gold").as_posix(), "batch_analysis", "unused"
        )
        self.analytics_store = GoldStore(base_cfg)
        self.analytics_store.client, self.analytics_store.filesystem = disk, local_fs

        self.rec_store = GoldStore.for_recommendations(base_cfg.with_prefix("recommendations"))
        self.rec_store.client, self.rec_store.filesystem = disk, local_fs
        self.rec_store.ensure_bucket()

        self.reader = GoldReader(self.analytics_store, self.rec_store)
        self.stream_reader = None
        self.stream_api_error = None
        if importlib.util.find_spec("api") is not None:
            from api.server import AnalyticsReader, ApiError as StreamApiError

            self.stream_reader = AnalyticsReader(
                None, None, gold_store=self.analytics_store, gold_rec_store=self.rec_store
            )
            self.stream_api_error = StreamApiError

    def _publish_fixture_run(self, run_id: str) -> dict[str, object]:
        base = Path(self.scratch.name) / run_id
        rec_dir = base / USER_RECOMMENDATIONS_TABLE
        sim_dir = base / ITEM_SIMILAR_TRACKS_TABLE
        rec_dir.mkdir(parents=True)
        sim_dir.mkdir(parents=True)

        rec_rows_1 = pa.table({
            "user_id": ["mudduck", "mudduck"],
            "rank": pa.array([1, 2], type=pa.int32()),
            "track_id": ["t:1", "t:2"],
            "track_name": ["Song 1", "Song 2"],
            "artist_id": ["a:1", "a:1"],
            "artist_name": ["Artist 1", "Artist 1"],
            "final_score": [0.95, 0.82],
            "neighbor_score": [0.95, 0.80],
            "repeat_score": [0.95, 0.88],
            "is_repeat": [True, False],
            "rec_source": ["item_knn", "item_knn"],
            "reason_track_id": ["t:1", "t:1"],
            "reason_track_name": ["Song 1", "Song 1"],
            "silver_version": pa.array([7, 7], type=pa.int64()),
        })
        rec_rows_2 = pa.table({
            "user_id": ["colduser"],
            "rank": pa.array([1], type=pa.int32()),
            "track_id": ["t:1"],
            "track_name": ["Song 1"],
            "artist_id": ["a:1"],
            "artist_name": ["Artist 1"],
            "final_score": [0.0001],
            "neighbor_score": [0.0],
            "repeat_score": [0.0],
            "is_repeat": [False],
            "rec_source": ["popularity_fallback"],
            "reason_track_id": pa.array([None], type=pa.string()),
            "reason_track_name": pa.array([None], type=pa.string()),
            "silver_version": pa.array([7], type=pa.int64()),
        })
        pq.write_table(rec_rows_1, rec_dir / "part-00000.parquet")
        pq.write_table(rec_rows_2, rec_dir / "part-00001.parquet")

        sim_rows = pa.table({
            "track_id": ["t:1", "t:2"],
            "similar_track_id": ["t:2", "t:1"],
            "rank": pa.array([1, 1], type=pa.int32()),
            "similarity": [0.6123, 0.6123],
            "co_users": pa.array([5, 5], type=pa.int64()),
            "track_name": ["Song 1", "Song 2"],
            "artist_name": ["Artist 1", "Artist 1"],
            "similar_track_name": ["Song 2", "Song 1"],
            "similar_artist_name": ["Artist 1", "Artist 1"],
            "silver_version": pa.array([7, 7], type=pa.int64()),
        })
        pq.write_table(sim_rows, sim_dir / "part-00000.parquet")

        tables = {
            USER_RECOMMENDATIONS_TABLE: self.rec_store.put_dataset(
                run_id, USER_RECOMMENDATIONS_TABLE, rec_dir, {"type": "struct", "fields": []}
            ),
            ITEM_SIMILAR_TRACKS_TABLE: self.rec_store.put_dataset(
                run_id, ITEM_SIMILAR_TRACKS_TABLE, sim_dir, {"type": "struct", "fields": []}
            ),
        }
        manifest = {
            "status": "succeeded",
            "run_id": run_id,
            "pipeline_version": KNN_PIPELINE_VERSION,
            "model": "item_knn",
            "engine": "spark",
            "source": {"version": 7, "users": 2},
            "hyperparameters": ItemKnnConfig().to_manifest_dict(),
            "timezone": "UTC",
            "format": "parquet",
            "tables": tables,
            "completed_at_utc": "2026-12-02T00:46:00+00:00",
        }
        self.rec_store.commit(manifest)
        return manifest

    def test_recommendation_routes_filtering_and_isolation(self) -> None:
        with self.assertRaises(ApiError) as missing:
            self.reader.route("/batch/gold/recommendations", {})
        self.assertEqual(missing.exception.status, 404)

        run_id = "20261202T004500000000Z_1234abcd"
        self._publish_fixture_run(run_id)

        # batch_analysis prefix remains untouched (still 404 until analytics runs)
        with self.assertRaises(ApiError) as no_analytics:
            self.reader.route("/batch/gold", {})
        self.assertEqual(no_analytics.exception.status, 404)

        readers = [r for r in (self.reader, self.stream_reader) if r is not None]
        for rdr in readers:
            manifest = rdr.route("/batch/gold/recommendations", {})
            self.assertEqual(manifest["run_id"], run_id)
            self.assertEqual(manifest["source"]["users"], 2)

            # Case-insensitive user_id lookup works ("Mudduck" -> "mudduck")
            u_page = rdr.route(
                "/batch/gold/recommendations/user_recommendations",
                {"user_id": ["Mudduck"], "limit": ["10"]},
            )
            self.assertEqual(u_page["total"], 2)
            self.assertEqual([r["track_id"] for r in u_page["rows"]], ["t:1", "t:2"])

            # Cold-start user lookup across second Parquet part
            c_page = rdr.route(
                "/batch/gold/recommendations/user_recommendations",
                {"user_id": ["colduser"]},
            )
            self.assertEqual(c_page["total"], 1)
            self.assertEqual(c_page["rows"][0]["rec_source"], "popularity_fallback")

            # Track similarity lookup by track_id
            t_page = rdr.route(
                "/batch/gold/recommendations/item_similar_tracks",
                {"track_id": ["t:1"]},
            )
            self.assertEqual(t_page["total"], 1)
            self.assertEqual(t_page["rows"][0]["similar_track_id"], "t:2")

            # Full-table pagination across multiple part files
            all_page = rdr.route(
                "/batch/gold/recommendations/user_recommendations",
                {"offset": ["1"], "limit": ["2"]},
            )
            self.assertEqual(all_page["total"], 3)
            self.assertEqual(len(all_page["rows"]), 2)
            self.assertIsNone(all_page["next_offset"])

        # Parameter validation errors
        for path, query, status in (
            ("/batch/gold/recommendations/unknown_table", {}, 404),
            ("/batch/gold/recommendations/user_recommendations", {"track_id": ["t:1"]}, 400),
            ("/batch/gold/recommendations/item_similar_tracks", {"user_id": ["mudduck"]}, 400),
            ("/batch/gold/recommendations", {"run_id": ["bad-id"]}, 400),
        ):
            with self.assertRaises(ApiError) as err:
                self.reader.route(path, query)
            self.assertEqual(err.exception.status, status)
            if self.stream_reader is not None and self.stream_api_error is not None:
                with self.assertRaises(self.stream_api_error) as serr:
                    self.stream_reader.route(path, query)
                self.assertEqual(serr.exception.status, status)


@unittest.skipUnless(os.getenv("RUN_BATCH_SPARK_TEST") == "1", "requires the batch Spark 3.5 runtime")
class GoldItemKnnSparkIntegrationTest(unittest.TestCase):
    """End-to-end PySpark 3.5 + Delta 3.3.3 test covering 100% datalake users within 4GB config."""

    @classmethod
    def setUpClass(cls) -> None:
        from batch.gold.spark import session

        cls.spark = session("gold-item-knn-integration-test")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _write_silver_datalake(self, silver_root: Path) -> tuple[str, str]:
        from deltalake import write_deltalake

        fact_path = str(silver_root / "fact_listen")
        dim_user_path = str(silver_root / "dim_user")

        tracks = {
            "t1": ("Rock Anthem 1", "a1", "Band Alpha"),
            "t2": ("Rock Anthem 2", "a1", "Band Alpha"),
            "t3": ("Indie Wave 3", "a2", "Band Beta"),
            "t4": ("Indie Wave 4", "a2", "Band Beta"),
            "t5": ("Blue Note 5", "a3", "Trio Jazz"),
            "t6": ("Blue Note 6", "a3", "Trio Jazz"),
            "t7": ("Smooth Sax 7", "a4", "Quartet"),
            "t8": ("Night Piano 8", "a4", "Quartet"),
            "t_solo": ("Obscure Demo", "a9", "Soloist"),
        }

        base_ts = 1795450000
        events = [
            # Rock cluster: u1, u2, u3
            ("u1", 100, "t1", True), ("u1", 200, "t1", True), ("u1", 300, "t2", False), ("u1", 400, "t3", False),
            ("u2", 110, "t1", False), ("u2", 210, "t2", True), ("u2", 310, "t3", False), ("u2", 410, "t4", True),
            ("u3", 120, "t1", False), ("u3", 220, "t2", False), ("u3", 320, "t4", True),
            # Jazz cluster: u4, u5, u6
            ("u4", 130, "t5", True), ("u4", 230, "t6", False), ("u4", 330, "t7", False),
            ("u5", 140, "t5", False), ("u5", 240, "t6", True), ("u5", 340, "t7", False), ("u5", 440, "t8", True),
            ("u6", 150, "t5", False), ("u6", 250, "t6", False), ("u6", 350, "t8", False),
            # Long-tail 1-play user who only heard the pruned 1-listener track t_solo
            ("u_sparse", 500, "t_solo", False),
        ]
        rows = []
        for idx, (uid, offset, tid, loved) in enumerate(events):
            tname, aid, aname = tracks[tid]
            rows.append({
                "event_id": f"ev-{idx}",
                "user_id": uid,
                "listened_at": base_ts + offset,
                "track_id": tid,
                "track_name": tname,
                "artist_id": aid,
                "artist_name": aname,
                "loved": loved,
                "tags": ["music"],
                "crawled_at": base_ts + offset + 5,
            })
        # Natural duplicate event (same user_id, listened_at, track_id, different event_id)
        dup = dict(rows[0], event_id="ev-dup")
        rows.append(dup)

        fact_arrow = pa.Table.from_pylist(rows)
        write_deltalake(fact_path, fact_arrow, mode="overwrite")

        # dim_user includes all active users PLUS cold-start user u_cold (0 events in fact_listen)
        dim_users = ["u1", "u2", "u3", "u4", "u5", "u6", "u_sparse", "u_cold"]
        dim_arrow = pa.table({
            "user_id": dim_users,
            "user_name": dim_users,
            "crawled_at": [base_ts] * len(dim_users),
        })
        write_deltalake(dim_user_path, dim_arrow, mode="overwrite")
        return fact_path, dim_user_path

    def test_spark_session_enforces_4gb_memory_budget_settings(self) -> None:
        self.assertEqual(self.spark.conf.get("spark.driver.memory"), "2200m")
        self.assertEqual(self.spark.conf.get("spark.driver.maxResultSize"), "256m")
        self.assertEqual(self.spark.conf.get("spark.sql.autoBroadcastJoinThreshold"), "2m")
        self.assertEqual(self.spark.conf.get("spark.sql.adaptive.enabled"), "true")

    def test_end_to_end_recommendations_all_users_idempotency_and_batching(self) -> None:
        from deltalake import write_deltalake
        from batch.gold.knn_job import refresh_recommendations

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            fact_path, dim_user_path = self._write_silver_datalake(base / "silver")

            settings = Settings(
                "localhost:9000",
                False,
                "test",
                "test",
                (base / "gold").as_posix(),
                "recommendations",
                fact_path,
            )
            rec_store = GoldStore.for_recommendations(settings)
            rec_store.client, rec_store.filesystem = DiskObjects(), fs.LocalFileSystem()
            reader = GoldReader(None, rec_store)

            cfg = ItemKnnConfig(top_n=5, pair_partitions=2, knn_k=10, similar_tracks_top_k=5)
            first = refresh_recommendations(rec_store, spark=self.spark, config=cfg)
            self.assertEqual(first["status"], "published")
            self.assertEqual(first["users"], 8)
            self.assertEqual(first["rows"], 8 * 5)

            # Verify zero cached RDDs remain in Spark memory after publication
            self.assertEqual(self.spark.sparkContext._jsc.sc().getPersistentRDDs().size(), 0)

            manifest = reader.route("/batch/gold/recommendations", {})
            self.assertEqual(manifest["source"]["users"], 8)
            self.assertEqual(manifest["source"]["active_users"], 7)
            self.assertEqual(manifest["source"]["cold_start_users"], 1)
            self.assertEqual(manifest["source"]["removed_or_dup_rows"], 1)

            # 1. Verify Rock fan u1 discovers unseen Rock track t4 via Item-KNN + gets repeat favorites
            u1_rows = reader.route(
                "/batch/gold/recommendations/user_recommendations", {"user_id": ["u1"]}
            )["rows"]
            self.assertEqual([r["rank"] for r in u1_rows], [1, 2, 3, 4, 5])
            u1_disc = [r for r in u1_rows if not r["is_repeat"] and r["rec_source"] == "item_knn"]
            self.assertTrue(any(r["track_id"] == "t4" for r in u1_disc))

            # 2. Verify cold-start user u_cold (only in dim_user) gets 5 popularity_fallback tracks
            cold_rows = reader.route(
                "/batch/gold/recommendations/user_recommendations", {"user_id": ["u_cold"]}
            )["rows"]
            self.assertEqual(len(cold_rows), 5)
            self.assertTrue(all(r["rec_source"] == "popularity_fallback" and not r["is_repeat"] for r in cold_rows))

            # 3. Verify sparse user u_sparse (heard only pruned 1-user track t_solo) still gets 5 tracks
            sparse_rows = reader.route(
                "/batch/gold/recommendations/user_recommendations", {"user_id": ["u_sparse"]}
            )["rows"]
            self.assertEqual(len(sparse_rows), 5)
            self.assertEqual(sparse_rows[0]["track_id"], "t_solo")
            self.assertTrue(sparse_rows[0]["is_repeat"])

            # 4. Verify item_similar_tracks excludes t_solo and has no self-loops
            sim_all = reader.route(
                "/batch/gold/recommendations/item_similar_tracks", {"limit": ["200"]}
            )["rows"]
            self.assertGreater(len(sim_all), 0)
            for row in sim_all:
                self.assertNotEqual(row["track_id"], row["similar_track_id"])
                self.assertNotEqual(row["track_id"], "t_solo")
                self.assertNotEqual(row["similar_track_id"], "t_solo")

            # 5. Idempotency: second call with identical Silver & constants skips work
            unchanged = refresh_recommendations(rec_store, spark=self.spark, config=cfg)
            self.assertEqual(unchanged["status"], "unchanged")
            self.assertEqual(unchanged["run_id"], first["run_id"])

            # 6. Bounded User Batching (batch_size=2 -> 4 batches) produces 100% identical recommendations!
            single_batch_all = sorted(
                reader.route("/batch/gold/recommendations/user_recommendations", {"limit": ["200"]})["rows"],
                key=lambda r: (r["user_id"], r["rank"]),
            )
            batched_cfg = replace(cfg, user_scoring_batch_size=2)
            batched_res = refresh_recommendations(
                rec_store, spark=self.spark, config=batched_cfg, force=True
            )
            self.assertEqual(batched_res["status"], "published")
            multi_batch_all = sorted(
                reader.route("/batch/gold/recommendations/user_recommendations", {"limit": ["200"]})["rows"],
                key=lambda r: (r["user_id"], r["rank"]),
            )
            self.assertEqual(multi_batch_all, single_batch_all)

            # 7. Editing a constant (top_n=4) triggers automatic re-publication without force=True
            cfg_top4 = replace(cfg, top_n=4)
            retrained = refresh_recommendations(rec_store, spark=self.spark, config=cfg_top4)
            self.assertEqual(retrained["status"], "published")
            self.assertEqual(retrained["rows"], 8 * 4)

            # 8. Adding a new cold-start user to dim_user triggers automatic re-publication
            write_deltalake(
                dim_user_path,
                pa.table({"user_id": ["u_cold_2"], "user_name": ["u_cold_2"], "crawled_at": [1795459999]}),
                mode="append",
            )
            with_new_user = refresh_recommendations(rec_store, spark=self.spark, config=cfg_top4)
            self.assertEqual(with_new_user["status"], "published")
            self.assertEqual(with_new_user["users"], 9)
            self.assertEqual(with_new_user["rows"], 9 * 4)


if __name__ == "__main__":
    unittest.main()

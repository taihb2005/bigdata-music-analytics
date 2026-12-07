"""Tests for pure-Python Airflow task functions and static validation of Airflow 3.x DAGs."""
from __future__ import annotations

import ast
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from batch import airflow_tasks
from batch.bronze.producer.config import Settings
from batch.bronze.producer.demo import DEMO_TRIGGER


DAGS_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"


def _dag_decorator_kwargs(source: str) -> dict[str, object]:
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            for dec in node.decorator_list:
                if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Name) and dec.func.id == "dag":
                    result: dict[str, object] = {}
                    for kw in dec.keywords:
                        if kw.arg is None:
                            continue
                        if isinstance(kw.value, ast.Constant):
                            result[kw.arg] = kw.value.value
                        elif isinstance(kw.value, ast.Call):
                            result[kw.arg] = ast.unparse(kw.value)
                    return result
    raise AssertionError("No @dag decorator found")


def _task_decorator_queues(source: str) -> dict[str, str]:
    tree = ast.parse(source)
    queues: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            for dec in node.decorator_list:
                if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Name) and dec.func.id == "task":
                    for kw in dec.keywords:
                        if kw.arg == "queue" and isinstance(kw.value, ast.Constant):
                            queues[node.name] = str(kw.value.value)
    return queues


class AirflowTaskFunctionsTests(unittest.TestCase):
    def test_default_batch_workers_reads_env_strictly(self):
        with patch("batch.airflow_tasks.load_env"):
            with patch.dict(os.environ, {"BATCH_PRODUCER_WORKERS": "6"}, clear=True):
                self.assertEqual(airflow_tasks.default_batch_workers(), 6)
            for bad_env in ({}, {"BATCH_PRODUCER_WORKERS": "0"}, {"BATCH_PRODUCER_WORKERS": "invalid"}):
                with patch.dict(os.environ, bad_env, clear=True):
                    with self.assertRaises(ValueError):
                        airflow_tasks.default_batch_workers()

    def test_plan_producer_shards_raises_when_no_users(self):
        with tempfile.TemporaryDirectory() as tmp:
            empty_file = Path(tmp) / "empty.json"
            empty_file.write_text("[]", encoding="utf-8")
            env_settings = Settings(output=Path(tmp) / "out", users_file=empty_file, users=())
            with patch("batch.airflow_tasks.Settings", return_value=env_settings):
                with self.assertRaises(ValueError):
                    airflow_tasks.plan_producer_shards(trigger_time=DEMO_TRIGGER, users_file=str(empty_file))

    def test_drain_kafka_to_bronze_calls_consumer_drain(self):
        fake_cfg = Mock(topic="events.bronze.lastfm", s3_bucket="bronze", s3_prefix="events")
        fake_consumer = Mock()
        with patch("batch.common.config.BatchConsumerConfig.from_env_and_args", return_value=fake_cfg), \
             patch("batch.bronze.consumer.kafka_consumer.BatchConsumer", return_value=fake_consumer):
            res = airflow_tasks.drain_kafka_to_bronze(max_empty_polls=4)

        fake_consumer.start.assert_called_once_with(drain=True, max_empty_polls=4)
        self.assertEqual(res["status"], "drained")
        self.assertEqual(res["topic"], "events.bronze.lastfm")
        self.assertEqual(res["bucket"], "bronze")

    def test_run_gold_analytics_always_closes_spark_holder(self):
        fake_settings = Mock()
        fake_store = Mock()
        fake_holder = Mock()
        with patch("batch.gold.catalog.Settings.from_env", return_value=fake_settings), \
             patch("batch.gold.parquet.GoldStore", return_value=fake_store), \
             patch("batch.gold.__main__.SharedSparkHolder", return_value=fake_holder), \
             patch("batch.gold.__main__.run_once", return_value={"analytics": {"status": "published"}}) as run_mock, \
             patch("batch.airflow_tasks.stop_all_sessions") as stop_mock:
            res = airflow_tasks.run_gold_analytics()

        run_mock.assert_called_once_with("analytics", fake_store, None, fake_holder, None)
        fake_holder.close.assert_called_once_with()
        stop_mock.assert_called_once_with(shutdown_jvm=True)
        self.assertEqual(res, {"analytics": {"status": "published"}})

        fake_holder_err = Mock()
        with patch("batch.gold.catalog.Settings.from_env", return_value=fake_settings), \
             patch("batch.gold.parquet.GoldStore", return_value=fake_store), \
             patch("batch.gold.__main__.SharedSparkHolder", return_value=fake_holder_err), \
             patch("batch.gold.__main__.run_once", side_effect=RuntimeError("boom")), \
             patch("batch.airflow_tasks.stop_all_sessions") as stop_mock_err:
            with self.assertRaises(RuntimeError):
                airflow_tasks.run_gold_analytics()
        fake_holder_err.close.assert_called_once_with()
        stop_mock_err.assert_called_once_with(shutdown_jvm=True)

    def test_run_gold_als_passes_force_and_closes_spark_holder(self):
        fake_settings = Mock()
        fake_als_cfg = Mock()
        fake_holder = Mock()
        with patch("batch.gold.catalog.Settings.for_als_recommendations", return_value=fake_settings), \
             patch("batch.common.config.AlsConfig.from_env", return_value=fake_als_cfg), \
             patch("batch.gold.__main__.SharedSparkHolder", return_value=fake_holder), \
             patch("batch.gold.__main__.run_once", return_value={"recommendations": {"status": "published"}}) as run_mock, \
             patch("batch.airflow_tasks.stop_all_sessions") as stop_mock:
            res = airflow_tasks.run_gold_als(force=True)

        run_mock.assert_called_once_with("als", None, fake_settings, fake_holder, fake_als_cfg, force=True)
        fake_holder.close.assert_called_once_with()
        stop_mock.assert_called_once_with(shutdown_jvm=True)
        self.assertEqual(res, {"recommendations": {"status": "published"}})

    def test_run_bronze_to_silver_stops_all_spark_sessions_even_on_error(self):
        fake_report = Mock()
        fake_report.to_dict.return_value = {"status": "succeeded"}
        fake_report.minio_sync = None
        with patch("batch.silver.job.BronzeToSilverJob.run", return_value=fake_report), \
             patch("batch.airflow_tasks.stop_all_sessions") as stop_mock:
            res = airflow_tasks.run_bronze_to_silver(trigger_time=DEMO_TRIGGER)
        self.assertEqual(res["status"], "succeeded")
        stop_mock.assert_called_once_with(shutdown_jvm=True)

        with patch("batch.silver.job.BronzeToSilverJob.run", side_effect=RuntimeError("silver boom")), \
             patch("batch.airflow_tasks.stop_all_sessions") as stop_mock_err:
            with self.assertRaises(RuntimeError):
                airflow_tasks.run_bronze_to_silver(trigger_time=DEMO_TRIGGER)
        stop_mock_err.assert_called_once_with(shutdown_jvm=True)

    def test_vacuum_silver_tables_stops_spark_first_and_runs_delta_rs(self):
        with tempfile.TemporaryDirectory() as tmp:
            call_order: list[str] = []
            fake_cfg = Mock(
                vacuum_retention_hours=24,
                lock_file_path=Path(tmp) / ".silver_job.lock",
                engine="spark",
            )
            fake_manager = Mock()

            def _vacuum_side_effect(**_kwargs):
                call_order.append("delta_rs_vacuum")
                return {"retention_hours": 24, "dry_run": False, "tables": {}, "total_deleted_files": 0}

            fake_manager.vacuum_silver_tables.side_effect = _vacuum_side_effect

            def _stop_side_effect(**_kwargs):
                call_order.append("stop_all_sessions")

            with patch("batch.airflow_tasks.stop_all_sessions", side_effect=_stop_side_effect) as stop_mock, \
                 patch("batch.common.config.BatchSilverConfig.from_env_and_args", return_value=fake_cfg), \
                 patch("batch.silver.delta_writer.DeltaLakeManager", return_value=fake_manager), \
                 patch("batch.airflow_tasks.gc.collect") as gc_mock:
                res = airflow_tasks.vacuum_silver_tables()

            self.assertEqual(call_order, ["stop_all_sessions", "delta_rs_vacuum"])
            stop_mock.assert_called_once_with(shutdown_jvm=True)
            gc_mock.assert_called_once()
            self.assertEqual(res["total_deleted_files"], 0)

    def test_cleanup_bronze_stale_tmp_invokes_minio_gc(self):
        fake_cfg = Mock(
            minio_endpoint="minio:9000",
            minio_access_key="minio",
            minio_secret_key="secret",
            minio_secure=False,
            s3_bucket="bronze",
            s3_prefix="events",
            gc_max_age_seconds=86400,
        )
        fake_storage = Mock()
        fake_storage.cleanup_stale_tmp.return_value = ["events/old.jsonl.gz.tmp"]
        with patch("batch.common.config.BatchConsumerConfig.from_env_and_args", return_value=fake_cfg), \
             patch("batch.datalake.MinioStorageClient", return_value=fake_storage):
            res = airflow_tasks.cleanup_bronze_stale_tmp()

        fake_storage.cleanup_stale_tmp.assert_called_once_with(
            bucket="bronze",
            prefix="events",
            max_age_seconds=86400,
        )
        self.assertEqual(res["deleted_count"], 1)


class AirflowDagDefinitionsTests(unittest.TestCase):
    def test_speed_models_and_embeddings_keep_their_schedules(self):
        cases = (
            ("music_speed_models_daily", "0 9 * * *", "Asia/Ho_Chi_Minh", "train_speed_models", "gold"),
            ("music_track_embeddings_hourly", "45 * * * *", "UTC", "sync_track_embeddings", "default"),
            ("music_gold_bpr_daily", "45 0 * * *", "Asia/Ho_Chi_Minh", "publish_bpr", "default"),
        )
        for dag_id, schedule, timezone, task_id, queue in cases:
            with self.subTest(dag_id=dag_id):
                src = (DAGS_DIR / f"{dag_id}.py").read_text(encoding="utf-8")
                kwargs = _dag_decorator_kwargs(src)
                self.assertEqual(kwargs["dag_id"], dag_id)
                self.assertEqual(kwargs["schedule"], schedule)
                self.assertIn(f"tz='{timezone}'", str(kwargs["start_date"]))
                self.assertFalse(kwargs["catchup"])
                self.assertFalse(kwargs["is_paused_upon_creation"])
                self.assertEqual(kwargs["max_active_runs"], 1)
                self.assertEqual(_task_decorator_queues(src), {task_id: queue})

    def test_hourly_batch_dag_definition_and_queues(self):
        src = (DAGS_DIR / "music_batch_hourly.py").read_text(encoding="utf-8")
        kwargs = _dag_decorator_kwargs(src)
        self.assertEqual(kwargs["dag_id"], "music_batch_hourly")
        self.assertEqual(kwargs["schedule"], "0 * * * *")
        self.assertIn("tz='UTC'", str(kwargs["start_date"]))
        self.assertFalse(kwargs["catchup"])
        self.assertEqual(kwargs["max_active_runs"], 1)

        queues = _task_decorator_queues(src)
        self.assertEqual(
            queues,
            {
                "plan_producer_shards_task": "ingestion",
                "ingest_user_shard_task": "ingestion",
                "drain_kafka_to_bronze_task": "ingestion",
                "bronze_to_silver_task": "silver",
                "vacuum_silver_tables_task": "silver",
                "gold_analytics_refresh_task": "gold",
            },
        )
        self.assertIn("ingest_user_shard_task.expand(shard=shards)", src)
        self.assertIn("ingested >> drained >> silver >> gold >> vacuumed", src)

    def test_gold_als_daily_dag_scheduled_at_0045_utc7(self):
        src = (DAGS_DIR / "music_gold_als_daily.py").read_text(encoding="utf-8")
        kwargs = _dag_decorator_kwargs(src)
        self.assertEqual(kwargs["dag_id"], "music_gold_als_daily")
        self.assertEqual(kwargs["schedule"], "45 0 * * *")
        self.assertIn("tz='Asia/Ho_Chi_Minh'", str(kwargs["start_date"]))
        self.assertFalse(kwargs["catchup"])
        self.assertEqual(kwargs["max_active_runs"], 1)
        self.assertEqual(_task_decorator_queues(src), {"gold_als_recommendations_task": "gold"})

    def test_bronze_gc_daily_dag_definition(self):
        src = (DAGS_DIR / "music_bronze_gc_daily.py").read_text(encoding="utf-8")
        kwargs = _dag_decorator_kwargs(src)
        self.assertEqual(kwargs["dag_id"], "music_bronze_gc_daily")
        self.assertEqual(kwargs["schedule"], "15 3 * * *")
        self.assertIn("tz='UTC'", str(kwargs["start_date"]))
        self.assertFalse(kwargs["catchup"])
        self.assertEqual(_task_decorator_queues(src), {"cleanup_bronze_stale_tmp_task": "ingestion"})


if __name__ == "__main__":
    unittest.main()

"""Unit tests cho chính sách cấu hình .env nghiêm ngặt (không fallback), giới hạn RAM chỉ cho Spark và streaming staging của Silver."""
from __future__ import annotations

import gzip
import io
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

from batch import airflow_tasks
from batch.common.config import (
    AlsConfig,
    BatchConsumerConfig,
    BatchProducerConfig,
    BatchSilverConfig,
    BatchSparkConfig,
    MinioConfig,
)
from batch.datalake.storage import MockStorageClient
from batch.gold.catalog import Settings as GoldSettings
from batch.gold.spark import engine as gold_engine
from batch.silver.file_selector import (
    CorruptedInputFileError,
    InputFileSpec,
    iter_file_lines,
    select_storage_bronze_files,
)
from batch.silver.spark_staging import stage_input_files_to_parquet
from tests.test_bronze_to_silver import compress_jsonl, make_sample_event

PROJECT_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_DIR = PROJECT_ROOT / "docker" / "compose"
_FALLBACK_PLACEHOLDER_RE = re.compile(r"\$\{[A-Za-z0-9_]+:-[^}]*\}")


def _parse_env_keys(path: Path) -> list[str]:
    keys: list[str] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        keys.append(line.split("=", 1)[0].strip())
    return keys


def _parse_env_dict(path: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        result[key.strip()] = val.strip()
    return result


def _extract_services_from_compose_text(text: str) -> dict[str, dict[str, object]]:
    """Parser gọn nhẹ cho block `services:` và YAML anchors (`x-*: &anchor`) trong docker/compose/*.yml."""
    anchors: dict[str, dict[str, object]] = {}
    services: dict[str, dict[str, object]] = {}
    section: str | None = None
    current_target: dict[str, object] | None = None
    in_profiles = False
    in_command = False
    command_tokens: list[str] = []

    def _flush_command() -> None:
        nonlocal in_command, command_tokens
        if current_target is not None and in_command and command_tokens:
            current_target["command"] = " ".join(command_tokens)
        in_command = False
        command_tokens = []

    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        indent = len(raw_line) - len(raw_line.lstrip(" "))
        if indent == 0:
            _flush_command()
            in_profiles = False
            current_target = None
            if stripped == "services:":
                section = "services"
            elif stripped.startswith("x-") and ":" in stripped:
                section = "anchor"
                anchor_part = stripped.split(":", 1)[1].strip()
                anchor_name = anchor_part.removeprefix("&").strip() if anchor_part.startswith("&") else stripped.split(":", 1)[0].strip()
                current_target = {"profiles": [], "mem_limit": None, "memswap_limit": None, "command": ""}
                anchors[anchor_name] = current_target
            else:
                section = None
            continue

        if section == "services" and indent == 2 and stripped.endswith(":"):
            _flush_command()
            in_profiles = False
            service_name = stripped[:-1].strip()
            current_target = {"profiles": [], "mem_limit": None, "memswap_limit": None, "command": ""}
            services[service_name] = current_target
            continue

        if current_target is None:
            continue

        field_indent = 2 if section == "anchor" else 4
        list_indent = 4 if section == "anchor" else 6

        if indent == field_indent:
            _flush_command()
            in_profiles = False
            if stripped.startswith("<<:"):
                ref = stripped.split(":", 1)[1].strip().removeprefix("*").strip()
                if ref in anchors:
                    base = anchors[ref]
                    if base.get("profiles") and not current_target.get("profiles"):
                        current_target["profiles"] = list(base["profiles"])  # type: ignore[arg-type]
                    if base.get("mem_limit") and not current_target.get("mem_limit"):
                        current_target["mem_limit"] = base["mem_limit"]
                    if base.get("memswap_limit") and not current_target.get("memswap_limit"):
                        current_target["memswap_limit"] = base["memswap_limit"]
            elif stripped.startswith("mem_limit:"):
                current_target["mem_limit"] = stripped.split(":", 1)[1].strip()
            elif stripped.startswith("memswap_limit:"):
                current_target["memswap_limit"] = stripped.split(":", 1)[1].strip()
            elif stripped.startswith("profiles:"):
                rest = stripped.split(":", 1)[1].strip()
                if rest.startswith("[") and rest.endswith("]"):
                    try:
                        parsed_items = json.loads(rest)
                    except json.JSONDecodeError:
                        parsed_items = [item.strip().strip('"').strip("'") for item in rest[1:-1].split(",") if item.strip()]
                    current_target["profiles"] = [str(item) for item in parsed_items]
                else:
                    in_profiles = True
            elif stripped.startswith("command:"):
                rest = stripped.split(":", 1)[1].strip()
                if rest:
                    if rest.startswith("[") and rest.endswith("]"):
                        try:
                            parts = json.loads(rest)
                        except json.JSONDecodeError:
                            parts = [p.strip().strip('"').strip("'") for p in rest[1:-1].split(",") if p.strip()]
                        current_target["command"] = " ".join(str(p) for p in parts)
                    else:
                        current_target["command"] = rest
                else:
                    in_command = True
        elif indent >= list_indent:
            if in_profiles and stripped.startswith("-"):
                item = stripped[1:].strip().strip('"').strip("'")
                profiles = current_target["profiles"]
                assert isinstance(profiles, list)
                profiles.append(item)
            elif in_command and stripped.startswith("-"):
                tok = stripped[1:].strip().strip('"').strip("'")
                command_tokens.append(tok)

    _flush_command()
    return services


class TestConfigAndMemoryPolicy(unittest.TestCase):
    def test_only_spark_containers_limit_ram_in_airflow_and_batch_compose(self) -> None:
        all_services: dict[str, dict[str, object]] = {}
        for yml_path in sorted(COMPOSE_DIR.glob("*.yml")):
            parsed = _extract_services_from_compose_text(yml_path.read_text(encoding="utf-8"))
            all_services.update(parsed)

        non_spark_airflow_and_batch = (
            "airflow-postgres",
            "airflow-init",
            "airflow-apiserver",
            "airflow-scheduler",
            "airflow-dag-processor",
            "airflow-triggerer",
            "airflow-worker",
            "kafka-init",
            "batch-consumer",
            "app",
        )
        for name in non_spark_airflow_and_batch:
            self.assertIn(name, all_services)
            self.assertIsNone(
                all_services[name]["mem_limit"],
                f"Non-Spark service '{name}' must not declare mem_limit",
            )
            self.assertIsNone(
                all_services[name]["memswap_limit"],
                f"Non-Spark service '{name}' must not declare memswap_limit",
            )

        # Chỉ các container chạy Spark mới cấu hình giới hạn RAM từ .env (không fallback)
        for spark_service in ("airflow-spark-worker", "spark-speed-layer"):
            self.assertIn(spark_service, all_services)
            mem_raw = str(all_services[spark_service]["mem_limit"] or "")
            swap_raw = str(all_services[spark_service]["memswap_limit"] or "")
            self.assertTrue(mem_raw.startswith("${") and ":?" in mem_raw, f"{spark_service} mem_limit={mem_raw!r}")
            self.assertTrue(swap_raw.startswith("${") and ":?" in swap_raw, f"{spark_service} memswap_limit={swap_raw!r}")
            self.assertNotIn(":-", mem_raw)
            self.assertNotIn(":-", swap_raw)

        spark_cmd = str(all_services["airflow-spark-worker"]["command"])
        self.assertIn("silver,gold", spark_cmd)
        self.assertIn("${SPARK_WORKER_CONCURRENCY:?", spark_cmd)

    def test_no_fallback_placeholders_in_batch_airflow_or_spark_compose(self) -> None:
        for fname in ("scheduler.yml", "batch.yml"):
            text = (COMPOSE_DIR / fname).read_text(encoding="utf-8")
            matches = _FALLBACK_PLACEHOLDER_RE.findall(text)
            self.assertEqual(matches, [], f"{fname} contains disallowed fallback placeholders: {matches}")

        stream_text = (COMPOSE_DIR / "stream.yml").read_text(encoding="utf-8")
        for line in stream_text.splitlines():
            if "STREAM_SPARK_" in line or "STREAM_MAX_OFFSETS_PER_TRIGGER" in line:
                self.assertNotIn(":-", line, f"stream.yml Spark setting must not have fallback: {line}")

        serving_text = (COMPOSE_DIR / "serving.yml").read_text(encoding="utf-8")
        self.assertNotIn("GOLD_MINIO_ENDPOINT", serving_text)

    def test_env_and_env_example_are_consistent_clean_and_default_push_minio(self) -> None:
        example_path = PROJECT_ROOT / ".env.example"
        example_keys = _parse_env_keys(example_path)
        self.assertEqual(len(example_keys), len(set(example_keys)), ".env.example has duplicate keys")

        forbidden_keys = {
            "AIRFLOW_POSTGRES_MEM_LIMIT",
            "AIRFLOW_APISERVER_MEM_LIMIT",
            "AIRFLOW_SCHEDULER_MEM_LIMIT",
            "AIRFLOW_DAG_PROCESSOR_MEM_LIMIT",
            "AIRFLOW_TRIGGERER_MEM_LIMIT",
            "AIRFLOW_WORKER_MEM_LIMIT",
            "AIRFLOW_JWT_ALGORITHM",
            "AIRFLOW_JWT_EXPIRATION_TIME",
            "AIRFLOW_JWT_ISSUER",
            "MINIO_DEFAULT_BUCKET",
            "MINIO_HOST_VOLUME",
            "DLQ_TOPIC",
            "SILVER_ENGINE",
            "SILVER_SPARK_SHUFFLE_PARTITIONS",
            "SILVER_SPARK_DRIVER_MEMORY",
            "GOLD_MINIO_ENDPOINT",
            "ANALYSIS_MINIO_ENDPOINT",
            "GOLD_ALS_DELTA_PATH",
            "GOLD_INTERVAL_SECONDS",
            "GOLD_ALS_SCHEDULE_MODE",
            "GOLD_ALS_DAILY_TIME_UTC7",
        }
        self.assertEqual(set(example_keys) & forbidden_keys, set())

        example_map = _parse_env_dict(example_path)
        self.assertEqual(example_map["SILVER_PUSH_MINIO"], "true")
        self.assertEqual(example_map["GOLD_SILVER_PATH"], "s3a://silver/fact_listen")

        env_path = PROJECT_ROOT / ".env"
        if env_path.exists():
            env_keys = _parse_env_keys(env_path)
            self.assertEqual(len(env_keys), len(set(env_keys)), ".env has duplicate keys")
            self.assertEqual(set(env_keys), set(example_keys), ".env and .env.example keys must match 1-to-1")
            env_map = _parse_env_dict(env_path)
            self.assertEqual(env_map["SILVER_PUSH_MINIO"], "true")
            self.assertEqual(env_map["GOLD_SILVER_PATH"], "s3a://silver/fact_listen")

    def test_strict_configs_fail_fast_when_env_vars_missing(self) -> None:
        with (
            patch("batch.common.config.load_env"),
            patch("batch.common.spark.load_env"),
            patch("batch.gold.catalog.load_env"),
            patch("batch.gold.spark.load_env"),
            patch("batch.airflow_tasks.load_env"),
            patch.dict(os.environ, {}, clear=True),
        ):
            for fn in (
                BatchSparkConfig.from_env,
                MinioConfig.from_env,
                BatchProducerConfig,
                BatchConsumerConfig.from_env_and_args,
                BatchSilverConfig.from_env_and_args,
                GoldSettings.from_env,
                AlsConfig.from_env,
                gold_engine,
                airflow_tasks.default_batch_workers,
            ):
                with self.subTest(fn=fn.__qualname__):
                    with self.assertRaises(ValueError):
                        fn()


class TestStreamingReaderAndChunkStaging(unittest.TestCase):
    def test_iter_file_lines_matches_line_numbers_and_rejects_corrupted_gzip(self) -> None:
        raw_payload = b'{"a":1}\r\n\n{"b":2}\n'
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
            gz.write(raw_payload)
        gz_bytes = buf.getvalue()

        spec_ok = InputFileSpec(
            source_uri="s3a://bronze/events/ok.jsonl.gz",
            object_version="v1",
            file_size=len(gz_bytes),
            etag="e1",
            is_gzip=True,
            reader=lambda: gz_bytes,
        )
        lines = list(iter_file_lines(spec_ok))
        self.assertEqual(lines, [(1, b'{"a":1}'), (2, b""), (3, b'{"b":2}')])

        # Cắt cụt cuối file Gzip (hỏng CRC/ISIZE) -> phải ném CorruptedInputFileError
        truncated_gz = gz_bytes[:-4]
        spec_bad = InputFileSpec(
            source_uri="s3a://bronze/events/bad.jsonl.gz",
            object_version="v2",
            file_size=len(truncated_gz),
            etag="e2",
            is_gzip=True,
            reader=lambda: truncated_gz,
        )
        with self.assertRaises(CorruptedInputFileError):
            list(iter_file_lines(spec_bad))

    def test_stage_input_files_flushes_chunks_and_isolates_corrupted_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            storage = MockStorageClient()
            events_ok = [
                make_sample_event(uts=1700000100 + i, track_name=f"Song {i}")
                for i in range(120)
            ]
            # File hợp lệ (120 dòng) + 1 file Gzip hỏng ở cuối
            storage.upload_bytes("bronze", "events/events_p0_1_120_1700001000.jsonl.gz", compress_jsonl(events_ok))
            valid_gz = compress_jsonl(events_ok[:10])
            storage.upload_bytes("bronze", "events/events_p0_2_10_1700002000.jsonl.gz", valid_gz[:-6])

            specs = select_storage_bronze_files(storage, "bronze", "events", "1.0.0", set())
            staged = stage_input_files_to_parquet(
                specs,
                stage_dir=Path(tmp) / "stage",
                pipeline_version="1.0.0",
                run_id="run_test_1",
                started_at=1700003000,
                future_threshold_seconds=300,
                chunk_rows=100,
            )

            self.assertEqual(staged.input_records, 120)
            self.assertEqual(staged.valid_records, 120)
            self.assertEqual(len(staged.failed_files), 1)
            self.assertEqual(len(staged.completed_file_records), 1)

            lv_dir = staged.dataset_dir("listen_versions")
            self.assertIsNotNone(lv_dir)
            assert lv_dir is not None
            # 120 dòng với chunk_rows=100 -> phải tách ra ít nhất 2 file Parquet
            self.assertGreaterEqual(len(list(lv_dir.glob("*.parquet"))), 2)


if __name__ == "__main__":
    unittest.main()

"""Unit tests cho ngân sách bộ nhớ toàn pipeline (12GB Linux) và trình staging streaming của Silver."""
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

from batch.common.config import (
    BATCH_SPARK_CONTAINER_MEMORY_LIMIT,
    SPARK_DRIVER_MEMORY,
    SPARK_MEMORY_FRACTION,
    SPARK_MEMORY_STORAGE_FRACTION,
)
from batch.datalake.storage import MockStorageClient
from batch.silver.file_selector import (
    CorruptedInputFileError,
    InputFileSpec,
    iter_file_lines,
    select_storage_bronze_files,
)
from batch.silver.spark_staging import stage_input_files_to_parquet
from tests.test_bronze_to_silver import compress_jsonl, make_sample_event

COMPOSE_DIR = Path(__file__).resolve().parents[1] / "docker" / "compose"
_VAR_DEFAULT_RE = re.compile(r"\$\{([A-Za-z0-9_]+):-([^}]+)\}")


def _resolve_compose_default(raw: str) -> str:
    val = raw.strip().strip('"').strip("'")
    return _VAR_DEFAULT_RE.sub(lambda m: m.group(2), val)


def _parse_mem_mb(raw: str) -> float:
    text = _resolve_compose_default(raw).strip().lower()
    if text.endswith("g"):
        return float(text[:-1]) * 1024.0
    if text.endswith("m"):
        return float(text[:-1])
    if text.endswith("k"):
        return float(text[:-1]) / 1024.0
    return float(text) / (1024.0 * 1024.0)


def _extract_services_from_compose_text(text: str) -> dict[str, dict[str, object]]:
    """Parser gọn nhẹ cho block `services:` và YAML anchors (`x-*: &anchor`) trong docker/compose/*.yml."""
    anchors: dict[str, dict[str, object]] = {}
    services: dict[str, dict[str, object]] = {}
    section: str | None = None
    current_name: str | None = None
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
            current_name = None
            current_target = None
            if stripped == "services:":
                section = "services"
            elif stripped.startswith("x-") and ":" in stripped:
                section = "anchor"
                anchor_part = stripped.split(":", 1)[1].strip()
                anchor_name = anchor_part.removeprefix("&").strip() if anchor_part.startswith("&") else stripped.split(":", 1)[0].strip()
                current_target = {"profiles": [], "mem_limit": None, "command": ""}
                anchors[anchor_name] = current_target
            else:
                section = None
            continue

        if section == "services" and indent == 2 and stripped.endswith(":"):
            _flush_command()
            in_profiles = False
            current_name = stripped[:-1].strip()
            current_target = {"profiles": [], "mem_limit": None, "command": ""}
            services[current_name] = current_target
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
            elif stripped.startswith("mem_limit:"):
                current_target["mem_limit"] = stripped.split(":", 1)[1].strip()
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
                        current_target["command"] = " ".join(_resolve_compose_default(str(p)) for p in parts)
                    else:
                        current_target["command"] = _resolve_compose_default(rest)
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
                command_tokens.append(_resolve_compose_default(tok))

    _flush_command()
    return services


class TestPipelineMemoryBudget12GB(unittest.TestCase):
    def test_all_profile_services_have_mem_limits_and_fit_within_12gb_linux(self) -> None:
        all_services: dict[str, dict[str, object]] = {}
        for yml_path in sorted(COMPOSE_DIR.glob("*.yml")):
            parsed = _extract_services_from_compose_text(yml_path.read_text(encoding="utf-8"))
            all_services.update(parsed)

        # Các dịch vụ thường trực khi chạy `--profile all` (bỏ qua one-shot init jobs restart="no")
        one_shot = {"kafka-init", "airflow-init", "stream-init"}
        always_on_all = {
            name: meta
            for name, meta in all_services.items()
            if "all" in meta["profiles"] and name not in one_shot
        }

        self.assertGreaterEqual(len(always_on_all), 14)
        total_mb = 0.0
        for name, meta in always_on_all.items():
            mem_raw = meta["mem_limit"]
            self.assertIsNotNone(mem_raw, f"Service '{name}' in --profile all must declare mem_limit")
            total_mb += _parse_mem_mb(str(mem_raw))

        # Tổng trần cứng toàn bộ --profile all phải <= 11 GB (11264 MB) để chạy an toàn trên Linux server 12GB
        self.assertLessEqual(total_mb, 11264.0, f"Total --profile all mem_limit too high: {total_mb} MB")

        # Worker Spark gộp silver,gold với concurrency=1; airflow-worker chỉ chạy default,ingestion
        self.assertIn("airflow-spark-worker", always_on_all)
        self.assertNotIn("airflow-gold-worker", all_services)
        spark_cmd = str(always_on_all["airflow-spark-worker"]["command"])
        self.assertIn("silver,gold", spark_cmd)
        self.assertIn("--concurrency 1", spark_cmd)

        ing_cmd = str(always_on_all["airflow-worker"]["command"])
        self.assertNotIn("silver", ing_cmd)

        # Speed layer không được dùng local[*]
        speed_cmd = str(always_on_all["spark-speed-layer"]["command"])
        self.assertNotIn("local[*]", speed_cmd)
        self.assertIn("local[2]", speed_cmd)
        self.assertIn("--driver-memory 768m", speed_cmd)

    def test_spark_internal_memory_defaults_are_bounded_to_2560m_worker(self) -> None:
        self.assertEqual(BATCH_SPARK_CONTAINER_MEMORY_LIMIT, "2560m")
        self.assertEqual(SPARK_DRIVER_MEMORY, "1024m")
        self.assertLessEqual(SPARK_MEMORY_FRACTION, 0.60)
        self.assertLessEqual(SPARK_MEMORY_STORAGE_FRACTION, 0.30)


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

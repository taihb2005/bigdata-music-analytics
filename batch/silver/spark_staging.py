"""Stage 1 cho Spark Silver: đọc streaming từng dòng, kiểm tra/chuẩn hóa và ghi staging Snappy Parquet theo chunk.

Mỗi file đầu vào chỉ được commit vào vùng staging khi đã đọc tới EOF sạch (không lỗi Gzip/IO),
nhờ vậy Python RAM luôn bị chặn bởi kích thước chunk (mặc định 5.000 dòng) và file hỏng bị cô lập hoàn toàn.
"""
from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from batch.silver.delta_writer import rows_to_pyarrow_table
from batch.silver.file_selector import CorruptedInputFileError, InputFileSpec, iter_file_lines
from batch.silver.schemas import ALL_TABLE_SPECS, get_pyarrow_schema
from batch.silver.transformer import transform_valid_event
from batch.silver.validator import parse_ingested_at, validate_raw_line

STAGED_DIM_TABLES = ("dim_user", "dim_track", "dim_artist", "dim_album", "user_item_stats")


def _staged_pyarrow_schema(table_name: str) -> pa.Schema:
    base = get_pyarrow_schema(table_name)
    if table_name == "listen_versions":
        return base.append(pa.field("_ingested_ts_float", pa.float64(), nullable=False))
    if table_name in STAGED_DIM_TABLES:
        return base.append(pa.field("_source_record_id", pa.string(), nullable=False)).append(
            pa.field("_ingested_ts_float", pa.float64(), nullable=False)
        )
    return base


def _valid_audit_base_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("pipeline_version", pa.string(), nullable=False),
            pa.field("source_record_id", pa.string(), nullable=False),
            pa.field("source_uri", pa.string(), nullable=False),
            pa.field("object_version", pa.string(), nullable=False),
            pa.field("line_number", pa.int64(), nullable=False),
            pa.field("source_event_id", pa.string(), nullable=True),
            pa.field("event_id", pa.string(), nullable=True),
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("processed_at", pa.int64(), nullable=False),
            pa.field("quality_flags", pa.list_(pa.field("item", pa.string(), nullable=False)), nullable=False),
        ]
    )


def _rows_to_staged_table(logical_name: str, rows: list[dict[str, Any]]) -> pa.Table:
    if logical_name == "valid_audit_base":
        return pa.Table.from_pylist(rows, schema=_valid_audit_base_schema())
    if logical_name in ALL_TABLE_SPECS:
        table = rows_to_pyarrow_table(logical_name, rows)
        if logical_name == "listen_versions":
            return table.append_column(
                "_ingested_ts_float",
                pa.array([float(r["_ingested_ts_float"]) for r in rows], type=pa.float64()),
            )
        if logical_name in STAGED_DIM_TABLES:
            return table.append_column(
                "_source_record_id",
                pa.array([str(r["_source_record_id"]) for r in rows], type=pa.string()),
            ).append_column(
                "_ingested_ts_float",
                pa.array([float(r["_ingested_ts_float"]) for r in rows], type=pa.float64()),
            )
        return table
    raise ValueError(f"Unknown staged table logical name: {logical_name}")


@dataclass
class StagedSilverBatch:
    """Thông tin kết quả Stage 1 trên đĩa tạm và các bộ đếm đối soát cấp file/dòng."""

    committed_dir: Path
    failed_files: list[str] = field(default_factory=list)
    completed_file_records: list[tuple[InputFileSpec, int]] = field(default_factory=list)
    input_records: int = 0
    excluded_records: int = 0
    rejected_records: int = 0
    valid_records: int = 0
    metadata_incomplete_records: int = 0
    nonempty_datasets: set[str] = field(default_factory=set)

    def dataset_dir(self, dataset_key: str) -> Path | None:
        if dataset_key not in self.nonempty_datasets:
            return None
        path = self.committed_dir / dataset_key
        return path if path.exists() else None


def stage_input_files_to_parquet(
    input_specs: list[InputFileSpec],
    *,
    stage_dir: Path,
    pipeline_version: str,
    run_id: str,
    started_at: int,
    future_threshold_seconds: int,
    chunk_rows: int = 5000,
) -> StagedSilverBatch:
    """Đọc streaming từng file Bronze, chuẩn hóa và flush Snappy Parquet theo chunk."""
    committed_root = stage_dir / "committed"
    pending_root = stage_dir / "pending"
    download_scratch = stage_dir / "downloads"
    committed_root.mkdir(parents=True, exist_ok=True)
    pending_root.mkdir(parents=True, exist_ok=True)
    download_scratch.mkdir(parents=True, exist_ok=True)

    result = StagedSilverBatch(committed_dir=committed_root)
    eff_chunk_rows = max(100, int(chunk_rows))

    for file_idx, spec in enumerate(input_specs):
        file_pending = pending_root / f"file_{file_idx:05d}"
        file_pending.mkdir(parents=True, exist_ok=True)

        buffers: dict[str, list[dict[str, Any]]] = {}
        part_counters: dict[str, int] = {}
        file_datasets: set[str] = set()

        file_line_count = 0
        file_excluded = 0
        file_rejected = 0
        file_valid = 0
        file_incomplete = 0

        def _flush(dataset_key: str, logical_name: str) -> None:
            buf = buffers.get(dataset_key)
            if not buf:
                return
            out_dir = file_pending / dataset_key
            out_dir.mkdir(parents=True, exist_ok=True)
            part_idx = part_counters.get(dataset_key, 0)
            part_counters[dataset_key] = part_idx + 1
            table = _rows_to_staged_table(logical_name, buf)
            pq.write_table(table, out_dir / f"part_{part_idx:05d}.parquet", compression="snappy")
            buf.clear()
            file_datasets.add(dataset_key)

        def _append(dataset_key: str, logical_name: str, row: dict[str, Any]) -> None:
            buf = buffers.setdefault(dataset_key, [])
            buf.append(row)
            if len(buf) >= eff_chunk_rows:
                _flush(dataset_key, logical_name)

        dataset_logical_map: dict[str, str] = {
            "listen_versions": "listen_versions",
            "valid_audit_base": "valid_audit_base",
            "quarantine": "quarantine",
            "rejected_excluded_audit": "record_audit",
            "dim_user": "dim_user",
            "dim_track": "dim_track",
            "dim_artist": "dim_artist",
            "dim_album": "dim_album",
            "user_item_stats": "user_item_stats",
            "demo_listen_versions": "listen_versions",
            "demo_dim_user": "dim_user",
            "demo_dim_track": "dim_track",
            "demo_dim_artist": "dim_artist",
            "demo_dim_album": "dim_album",
            "demo_user_item_stats": "user_item_stats",
        }

        try:
            for line_num, raw_bytes in iter_file_lines(spec, scratch_dir=download_scratch):
                file_line_count += 1
                outcome = validate_raw_line(
                    raw_bytes=raw_bytes,
                    source_uri=spec.source_uri,
                    object_version=spec.object_version,
                    line_number=line_num,
                    future_threshold_seconds=future_threshold_seconds,
                )
                if outcome.status == "EXCLUDED":
                    file_excluded += 1
                    _append(
                        "rejected_excluded_audit",
                        "record_audit",
                        {
                            "pipeline_version": pipeline_version,
                            "source_record_id": outcome.source_record_id,
                            "source_uri": outcome.source_uri,
                            "object_version": outcome.object_version,
                            "line_number": outcome.line_number,
                            "source_event_id": outcome.source_event_id,
                            "event_id": outcome.silver_event_id,
                            "run_id": run_id,
                            "processed_at": started_at,
                            "status": "EXCLUDED",
                            "is_selected": False,
                            "quality_flags": list(outcome.quality_flags),
                            "retained_fields": [],
                        },
                    )
                    if outcome.parsed_event is not None:
                        try:
                            c_at, ing_f = parse_ingested_at(outcome.parsed_event.get("ingested_at"))
                            sc = outcome.parsed_event.get("scrobble_event") or {}
                            l_at = int((sc.get("date") or {}).get("uts") or 0)
                            if c_at is not None and l_at > 0:
                                outcome.crawled_at = c_at
                                outcome.ingested_ts_float = ing_f or float(c_at)
                                outcome.listened_at = l_at
                                demo_rec = transform_valid_event(
                                    outcome=outcome,
                                    pipeline_version=pipeline_version,
                                    run_id=run_id,
                                    processed_at=started_at,
                                )
                                demo_lv = dict(demo_rec.listen_version)
                                demo_lv["_ingested_ts_float"] = float(outcome.ingested_ts_float)
                                _append("demo_listen_versions", "listen_versions", demo_lv)
                                _append_dim_rows(_append, demo_rec, is_demo=True)
                        except Exception:
                            pass
                elif outcome.status == "REJECTED":
                    file_rejected += 1
                    _append(
                        "quarantine",
                        "quarantine",
                        {
                            "pipeline_version": pipeline_version,
                            "source_record_id": outcome.source_record_id,
                            "source_uri": outcome.source_uri,
                            "object_version": outcome.object_version,
                            "line_number": outcome.line_number,
                            "source_event_id": outcome.source_event_id,
                            "event_id": outcome.silver_event_id,
                            "run_id": run_id,
                            "processed_at": started_at,
                            "status": "REJECTED",
                            "error_codes": list(outcome.error_codes),
                            "error_messages": list(outcome.error_messages),
                            "raw_payload": outcome.raw_payload,
                            "raw_bytes_b64": outcome.raw_bytes_b64,
                        },
                    )
                    _append(
                        "rejected_excluded_audit",
                        "record_audit",
                        {
                            "pipeline_version": pipeline_version,
                            "source_record_id": outcome.source_record_id,
                            "source_uri": outcome.source_uri,
                            "object_version": outcome.object_version,
                            "line_number": outcome.line_number,
                            "source_event_id": outcome.source_event_id,
                            "event_id": outcome.silver_event_id,
                            "run_id": run_id,
                            "processed_at": started_at,
                            "status": "REJECTED",
                            "is_selected": False,
                            "quality_flags": list(outcome.error_codes),
                            "retained_fields": [],
                        },
                    )
                else:
                    file_valid += 1
                    transformed = transform_valid_event(
                        outcome=outcome,
                        pipeline_version=pipeline_version,
                        run_id=run_id,
                        processed_at=started_at,
                    )
                    if transformed.metadata_incomplete:
                        file_incomplete += 1

                    lv = dict(transformed.listen_version)
                    lv["_ingested_ts_float"] = float(outcome.ingested_ts_float)
                    _append("listen_versions", "listen_versions", lv)
                    _append(
                        "valid_audit_base",
                        "valid_audit_base",
                        {
                            "pipeline_version": pipeline_version,
                            "source_record_id": outcome.source_record_id,
                            "source_uri": outcome.source_uri,
                            "object_version": outcome.object_version,
                            "line_number": outcome.line_number,
                            "source_event_id": outcome.source_event_id,
                            "event_id": transformed.fact_listen["event_id"],
                            "run_id": run_id,
                            "processed_at": started_at,
                            "quality_flags": list(transformed.quality_flags),
                        },
                    )
                    _append_dim_rows(_append, transformed, is_demo=False)

            for dataset_key in list(buffers.keys()):
                _flush(dataset_key, dataset_logical_map[dataset_key])

            # File đọc tới EOF sạch: di chuyển toàn bộ file parquet từ pending sang committed
            for dataset_key in file_datasets:
                src_dir = file_pending / dataset_key
                dst_dir = committed_root / dataset_key
                dst_dir.mkdir(parents=True, exist_ok=True)
                for pfile in src_dir.glob("*.parquet"):
                    shutil.move(str(pfile), str(dst_dir / f"f{file_idx:05d}_{pfile.name}"))
                result.nonempty_datasets.add(dataset_key)

            result.input_records += file_line_count
            result.excluded_records += file_excluded
            result.rejected_records += file_rejected
            result.valid_records += file_valid
            result.metadata_incomplete_records += file_incomplete
            result.completed_file_records.append((spec, file_line_count))
        except CorruptedInputFileError:
            result.failed_files.append(spec.source_uri)
        finally:
            shutil.rmtree(file_pending, ignore_errors=True)

    return result


def _append_dim_rows(append_fn, rec, *, is_demo: bool) -> None:
    prefix = "demo_" if is_demo else ""
    src_id = rec.outcome.source_record_id
    ing_f = float(rec.outcome.ingested_ts_float)

    for dim_name, raw_row in (
        ("dim_user", rec.dim_user),
        ("dim_track", rec.dim_track),
        ("dim_artist", rec.dim_artist),
        ("dim_album", rec.dim_album),
    ):
        if raw_row is None:
            continue
        row = dict(raw_row)
        row["_source_record_id"] = src_id
        row["_ingested_ts_float"] = ing_f
        append_fn(f"{prefix}{dim_name}", dim_name, row)

    for st in rec.user_item_stats:
        row = dict(st)
        row["_source_record_id"] = src_id
        row["_ingested_ts_float"] = ing_f
        append_fn(f"{prefix}user_item_stats", "user_item_stats", row)

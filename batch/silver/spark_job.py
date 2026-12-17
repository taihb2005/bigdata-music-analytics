"""Điều phối Job Làm Sạch Dữ Liệu Batch bằng Apache Spark + Delta Lake (Bronze -> Silver & Quality).

Kết hợp Stage 1 (streaming reader + chunked Parquet staging) và Stage 2 (Spark SQL + Delta MERGE thuần JVM)
để kiểm soát chặt chẽ RAM trong môi trường container giới hạn bộ nhớ, tuân thủ trọn vẹn 6 bước và
3 phương trình đối soát số lượng.
"""
from __future__ import annotations

import logging
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from common.locks import distributed_lock

from batch.common.config import BatchSilverConfig
from batch.datalake.storage import MinioStorageClient, StorageClient
from batch.silver.file_selector import InputFileSpec, select_storage_bronze_files
from batch.silver.minio_sync import push_local_silver_to_minio
from batch.silver.spark_delta_writer import SparkDeltaLakeManager
from batch.silver.spark_staging import STAGED_DIM_TABLES, stage_input_files_to_parquet

logger = logging.getLogger("batch.silver.spark_job")


class SparkBronzeToSilverJob:
    """Thực thi một lượt làm sạch dữ liệu Bronze -> Silver bằng Spark với ngân sách RAM giới hạn."""

    def __init__(
        self,
        config: BatchSilverConfig | None = None,
        storage: StorageClient | None = None,
        delta_manager: SparkDeltaLakeManager | None = None,
    ) -> None:
        self.config = config or BatchSilverConfig.from_env_and_args()
        self.storage = storage
        self.delta = delta_manager or SparkDeltaLakeManager(self.config)
        self._owns_delta = delta_manager is None

    def _get_minio_client(self) -> StorageClient:
        if self.storage is not None:
            return self.storage
        return MinioStorageClient(
            endpoint=self.config.minio_endpoint,
            access_key=self.config.minio_access_key,
            secret_key=self.config.minio_secret_key,
            secure=self.config.minio_secure,
        )

    def _discover_input_files(
        self,
        succeeded_keys: set[tuple[str, str, str]],
        custom_specs: list[InputFileSpec] | None = None,
    ) -> list[InputFileSpec]:
        if custom_specs is not None:
            return [
                spec
                for spec in custom_specs
                if (self.config.pipeline_version, spec.source_uri, spec.object_version) not in succeeded_keys
            ]

        minio_client = self._get_minio_client()
        specs = select_storage_bronze_files(
            storage=minio_client,
            bucket=self.config.bronze_bucket,
            prefix=self.config.bronze_prefix,
            pipeline_version=self.config.pipeline_version,
            succeeded_keys=succeeded_keys,
        )

        selected: list[InputFileSpec] = []
        seen_uris: set[str] = set()
        for sp in specs:
            if sp.source_uri not in seen_uris:
                seen_uris.add(sp.source_uri)
                selected.append(sp)
        return selected

    def _build_and_merge_record_audit(
        self,
        *,
        valid_audit_base_dir: Path | None,
        rejected_excluded_audit_dir: Path | None,
        listen_status_dir: Path | None,
        batch_retained_dir: Path | None,
        target_retained_notes: list[str],
    ) -> None:
        from pyspark.sql import functions as F
        from pyspark.sql.types import ArrayType, StringType

        spark = self.delta._get_spark()
        empty_str_arr = F.array().cast(ArrayType(StringType(), containsNull=False))

        audit_parts = []
        if rejected_excluded_audit_dir is not None and rejected_excluded_audit_dir.exists():
            audit_parts.append(spark.read.parquet(str(rejected_excluded_audit_dir)))

        if valid_audit_base_dir is not None and valid_audit_base_dir.exists():
            valid_df = spark.read.parquet(str(valid_audit_base_dir))
            if listen_status_dir is not None and listen_status_dir.exists():
                status_df = spark.read.parquet(str(listen_status_dir))
                valid_df = valid_df.join(status_df, on="source_record_id", how="left").withColumn(
                    "status", F.coalesce(F.col("status"), F.lit("VALID_SELECTED"))
                ).withColumn(
                    "is_selected", F.coalesce(F.col("is_selected"), F.lit(True))
                )
            else:
                valid_df = valid_df.withColumn("status", F.lit("VALID_SELECTED")).withColumn(
                    "is_selected", F.lit(True)
                )

            if batch_retained_dir is not None and batch_retained_dir.exists():
                batch_ret_df = (
                    spark.read.parquet(str(batch_retained_dir))
                    .groupBy("source_record_id")
                    .agg(F.array_distinct(F.flatten(F.collect_list("retained_fields"))).alias("retained_fields"))
                )
                valid_df = valid_df.join(batch_ret_df, on="source_record_id", how="left").withColumn(
                    "retained_fields", F.coalesce(F.col("retained_fields"), empty_str_arr)
                )
            else:
                valid_df = valid_df.withColumn("retained_fields", empty_str_arr)

            if target_retained_notes:
                dedup_target_notes = list(dict.fromkeys(target_retained_notes))
                first_row = (
                    valid_df.orderBy(F.col("source_uri").asc(), F.col("line_number").asc())
                    .select("source_record_id")
                    .limit(1)
                    .first()
                )
                if first_row is not None:
                    anchor_id = str(first_row["source_record_id"])
                    target_lit = F.array(*[F.lit(n) for n in dedup_target_notes]).cast(
                        ArrayType(StringType(), containsNull=False)
                    )
                    valid_df = valid_df.withColumn(
                        "retained_fields",
                        F.when(
                            F.col("source_record_id") == F.lit(anchor_id),
                            F.array_distinct(F.concat(F.col("retained_fields"), target_lit)),
                        ).otherwise(F.col("retained_fields")),
                    )

            audit_parts.append(valid_df)

        if not audit_parts:
            return
        combined_audit = audit_parts[0]
        for extra in audit_parts[1:]:
            combined_audit = combined_audit.unionByName(extra)
        self.delta.merge_quality_df("record_audit", combined_audit)

    def run(
        self,
        custom_specs: list[InputFileSpec] | None = None,
        fail_after_fact_merge: bool = False,
        reprocess_all: bool | None = None,
    ):
        """Thực thi quy trình 6 bước chuẩn trên Spark và tự đóng SparkSession khi kết thúc."""
        from batch.silver.job import PipelineRunReport

        with distributed_lock(
            "silver_job",
            fallback_path=self.config.lock_file_path,
            timeout=1800,
            blocking_timeout=60,
        ):
            try:
                self.delta.ensure_all_tables()

                do_reprocess = self.config.reprocess_all if reprocess_all is None else bool(reprocess_all)
                if do_reprocess:
                    logger.info(
                        "Chế độ --reprocess-all: đặt lại bảng Silver/Quality (giữ pipeline_runs) và chạy lại bằng Spark"
                    )
                    self.delta.reset_tables_for_reprocess()

                started_at = int(time.time())
                run_id = f"silver_{started_at}_{uuid.uuid4().hex[:10]}"

                succeeded_keys = (
                    set()
                    if do_reprocess
                    else self.delta.load_succeeded_file_keys(self.config.pipeline_version)
                )
                input_specs = self._discover_input_files(succeeded_keys, custom_specs=custom_specs)

                report = PipelineRunReport(
                    run_id=run_id,
                    pipeline_version=self.config.pipeline_version,
                    status="running",
                    started_at=started_at,
                    completed_at=None,
                    input_files=[sp.source_uri for sp in input_specs],
                )
                self.delta.merge_quality_rows("pipeline_runs", [report.to_delta_row()])

                try:
                    with tempfile.TemporaryDirectory(prefix="music-silver-stage-") as stage_tmp:
                        stage_root = Path(stage_tmp)

                        # Giai đoạn 1: Streaming read -> Validate -> Transform -> Chunked Snappy Parquet
                        staged = stage_input_files_to_parquet(
                            input_specs,
                            stage_dir=stage_root,
                            pipeline_version=self.config.pipeline_version,
                            run_id=run_id,
                            started_at=started_at,
                            future_threshold_seconds=self.config.future_event_threshold_seconds,
                            chunk_rows=self.config.parse_chunk_rows,
                        )
                        report.failed_files.extend(staged.failed_files)
                        report.input_records = staged.input_records
                        report.excluded_records = staged.excluded_records
                        report.rejected_records = staged.rejected_records
                        report.valid_records = staged.valid_records
                        report.metadata_incomplete_records = staged.metadata_incomplete_records

                        # Giai đoạn 2: Spark SQL + Delta MERGE thuần JVM (không fork Python worker)
                        q_dir = staged.dataset_dir("quarantine")
                        if q_dir is not None:
                            q_df = self.delta._get_spark().read.parquet(str(q_dir))
                            self.delta.merge_quality_df("quarantine", q_df)

                        listen_status_dir = stage_root / "listen_status"
                        listen_stats = self.delta.deduplicate_and_merge_listens(
                            staged.dataset_dir("listen_versions"),
                            is_demo=False,
                            fail_after_fact_merge=fail_after_fact_merge,
                            status_output_dir=listen_status_dir,
                        )
                        report.duplicate_in_batch = listen_stats["duplicate_in_batch"]
                        report.unique_valid_records = listen_stats["unique_valid_records"]
                        report.already_present_records = listen_stats["already_present_records"]
                        report.inserted_records = listen_stats["inserted_records"]

                        batch_retained_dir = stage_root / "batch_retained"
                        target_retained_notes: list[str] = []
                        for dim_name in STAGED_DIM_TABLES:
                            dim_dir = staged.dataset_dir(dim_name)
                            if dim_dir is not None:
                                notes = self.delta.coalesce_and_merge_dimension(
                                    dim_name,
                                    dim_dir,
                                    is_demo=False,
                                    retained_output_dir=batch_retained_dir,
                                )
                                target_retained_notes.extend(notes)

                        # Tách luồng demo sang bảng Delta demo riêng nếu có
                        demo_lv_dir = staged.dataset_dir("demo_listen_versions")
                        if demo_lv_dir is not None:
                            self.delta.deduplicate_and_merge_listens(demo_lv_dir, is_demo=True)
                            for dim_name in STAGED_DIM_TABLES:
                                demo_dim_dir = staged.dataset_dir(f"demo_{dim_name}")
                                if demo_dim_dir is not None:
                                    self.delta.coalesce_and_merge_dimension(
                                        dim_name,
                                        demo_dim_dir,
                                        is_demo=True,
                                    )

                        self._build_and_merge_record_audit(
                            valid_audit_base_dir=staged.dataset_dir("valid_audit_base"),
                            rejected_excluded_audit_dir=staged.dataset_dir("rejected_excluded_audit"),
                            listen_status_dir=listen_status_dir,
                            batch_retained_dir=batch_retained_dir,
                            target_retained_notes=target_retained_notes,
                        )

                    # Bước 5: Đối soát 3 phương trình số lượng bắt buộc
                    eq1 = report.input_records == (
                        report.excluded_records + report.rejected_records + report.valid_records
                    )
                    eq2 = report.valid_records == (
                        report.duplicate_in_batch + report.unique_valid_records
                    )
                    eq3 = report.unique_valid_records == (
                        report.already_present_records + report.inserted_records
                    )
                    report.reconciliation_passed = bool(eq1 and eq2 and eq3)
                    if not report.reconciliation_passed:
                        raise RuntimeError(
                            f"Đối soát số lượng thất bại: eq1={eq1}, eq2={eq2}, eq3={eq3} ({report.to_dict()})"
                        )

                    # Bước 6: Đánh dấu hoàn tất tập file và lưu báo cáo succeeded
                    completed_at = int(time.time())
                    processed_file_rows = [
                        {
                            "pipeline_version": self.config.pipeline_version,
                            "source_uri": spec.source_uri,
                            "object_version": spec.object_version,
                            "file_size": spec.file_size,
                            "etag": spec.etag,
                            "run_id": run_id,
                            "status": "succeeded",
                            "processed_at": completed_at,
                            "record_count": line_cnt,
                        }
                        for spec, line_cnt in staged.completed_file_records
                    ]
                    if processed_file_rows:
                        self.delta.merge_quality_rows("processed_files", processed_file_rows)

                    report.completed_at = completed_at
                    report.status = "succeeded"
                    report.table_versions = self.delta.all_table_versions()
                    self.delta.merge_quality_rows("pipeline_runs", [report.to_delta_row()])
                    if self.config.push_to_minio:
                        report.minio_sync = push_local_silver_to_minio(
                            self.config,
                            storage=self._get_minio_client(),
                            include_quality=self.config.push_include_quality,
                            include_demo=self.config.push_include_quality,
                            force=self.config.push_force,
                        )
                    return report
                except Exception:
                    report.completed_at = int(time.time())
                    report.status = "failed"
                    report.table_versions = self.delta.all_table_versions()
                    self.delta.merge_quality_rows("pipeline_runs", [report.to_delta_row()])
                    raise
            finally:
                if self._owns_delta:
                    self.delta.close()

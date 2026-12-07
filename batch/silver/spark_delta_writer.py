"""Quản lý lưu trữ và giao dịch MERGE/VACUUM trên Delta Lake 3.3.3 bằng Apache Spark cho tầng Silver & Quality.

Toàn bộ xử lý nặng (khử trùng, coalesce dimension, đối soát, MERGE, VACUUM) chạy thuần trên JVM Spark SQL
(không dùng Python UDF), kết hợp StorageLevel.DISK_ONLY để giữ mức RAM ổn định trong giới hạn container.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

from batch.common.config import BatchSilverConfig
from batch.common.spark import session as spark_session
from batch.common.spark import spark_uri, stop_all_sessions
from batch.datalake.storage import MinioStorageClient
from batch.silver.deduplicator import DIM_OPTIONAL_FIELDS
from batch.silver.delta_writer import has_local_files_older_than
from batch.silver.schemas import (
    ALL_TABLE_SPECS,
    QUALITY_TABLE_SPECS,
    SILVER_TABLE_SPECS,
    TABLE_PRIMARY_KEYS,
    get_spark_schema,
)

logger = logging.getLogger("batch.silver.spark_delta_writer")


def _join_table_uri(base_path: str | Path, table_name: str, *, create_dir: bool = True) -> str:
    base_str = str(base_path).rstrip("/\\")
    if base_str.startswith(("s3://", "s3a://")):
        return f"{spark_uri(base_str)}/{table_name}"
    path = Path(base_str) / table_name
    if create_dir:
        path.mkdir(parents=True, exist_ok=True)
    return path.resolve().as_uri()


def _local_dir_from_uri(uri: str) -> Path | None:
    if not uri.startswith("file://"):
        return None
    return Path(url2pathname(urlparse(uri).path))


def _strip_table_uri_prefix(candidate_path: str, table_uri: str) -> str:
    """Chuẩn hóa đường dẫn trả về từ Spark VACUUM DRY RUN thành đường dẫn tương đối trong bảng."""
    cand_norm = unquote(str(candidate_path).strip()).replace("\\", "/")
    uri_norm = unquote(str(table_uri).strip()).replace("\\", "/").rstrip("/")

    if cand_norm.startswith(uri_norm + "/"):
        return cand_norm[len(uri_norm) + 1 :]

    cand_parsed = urlparse(cand_norm)
    uri_parsed = urlparse(uri_norm)
    cand_p = cand_parsed.path if cand_parsed.scheme else cand_norm
    uri_p = (uri_parsed.path if uri_parsed.scheme else uri_norm).rstrip("/")
    if cand_p.startswith(uri_p + "/"):
        return cand_p[len(uri_p) + 1 :]
    return cand_norm.rsplit("/", 1)[-1]


def _spark_non_empty_expr(col_expr, dtype: str):
    from pyspark.sql import functions as F

    if dtype.startswith("array<"):
        return col_expr.isNotNull() & (F.size(col_expr) > 0)
    return col_expr.isNotNull()


def _align_df_to_table(df, table_name: str):
    """Chuẩn hóa tên cột, thứ tự và kiểu/nullability khớp chặt chẽ với schema Delta của bảng."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, StringType, StructField, StructType

    specs = ALL_TABLE_SPECS[table_name]
    select_exprs = []
    for col_spec in specs:
        c = F.col(col_spec.name)
        if not col_spec.nullable:
            if col_spec.dtype == "string":
                expr = F.coalesce(c.cast("string"), F.lit(""))
            elif col_spec.dtype == "long":
                expr = F.coalesce(c.cast("long"), F.lit(0).cast("long"))
            elif col_spec.dtype == "int":
                expr = F.coalesce(c.cast("int"), F.lit(0).cast("int"))
            elif col_spec.dtype == "boolean":
                expr = F.coalesce(c.cast("boolean"), F.lit(False))
            elif col_spec.dtype == "array<string>":
                empty_arr = F.array().cast(ArrayType(StringType(), containsNull=False))
                expr = F.transform(
                    F.filter(F.coalesce(c, empty_arr), lambda x: x.isNotNull()),
                    lambda x: F.coalesce(x.cast("string"), F.lit("")),
                )
            elif col_spec.dtype == "array<struct{artist_id;artist_name}>":
                arr_type = ArrayType(
                    StructType(
                        [
                            StructField("artist_id", StringType(), nullable=False),
                            StructField("artist_name", StringType(), nullable=False),
                        ]
                    ),
                    containsNull=False,
                )
                expr = F.transform(
                    F.filter(F.coalesce(c, F.array().cast(arr_type)), lambda x: x.isNotNull()),
                    lambda x: F.struct(
                        F.coalesce(x.getField("artist_id").cast("string"), F.lit("")).alias("artist_id"),
                        F.coalesce(x.getField("artist_name").cast("string"), F.lit("")).alias("artist_name"),
                    ),
                )
            else:
                expr = c
        else:
            if col_spec.dtype == "string":
                expr = c.cast("string")
            elif col_spec.dtype == "long":
                expr = c.cast("long")
            elif col_spec.dtype == "int":
                expr = c.cast("int")
            elif col_spec.dtype == "boolean":
                expr = c.cast("boolean")
            else:
                expr = c
        select_exprs.append(expr.alias(col_spec.name))
    return df.select(*select_exprs)


class SparkDeltaLakeManager:
    """Quản lý khởi tạo, MERGE, VACUUM và đối soát trên 11 bảng Delta Lake bằng Spark."""

    def __init__(self, config: BatchSilverConfig, spark=None) -> None:
        self.config = config
        self._spark = spark
        self._owns_spark = spark is None
        self._ensured_buckets: set[str] = set()

    def _get_spark(self):
        if self._spark is None:
            has_s3 = any(
                str(p).startswith(("s3://", "s3a://"))
                for p in (
                    self.config.silver_base_path,
                    self.config.quality_base_path,
                    self.config.demo_silver_base_path,
                )
            )
            self._spark = spark_session(
                "music-batch-silver",
                endpoint=self.config.minio_endpoint if has_s3 else None,
                access=self.config.minio_access_key if has_s3 else None,
                secret=self.config.minio_secret_key if has_s3 else None,
                secure=self.config.minio_secure if has_s3 else False,
            )
            self._owns_spark = True
        return self._spark

    def close(self) -> None:
        """Giải phóng SparkSession (và toàn bộ RAM JVM) nếu phiên do manager này khởi tạo."""
        if self._spark is not None and self._owns_spark:
            spark_ref = self._spark
            self._spark = None
            stop_all_sessions(spark_ref, shutdown_jvm=True)

    def _ensure_s3_bucket(self, uri: str) -> None:
        if not uri.startswith("s3a://"):
            return
        bucket = uri[len("s3a://") :].split("/", 1)[0]
        if not bucket or bucket in self._ensured_buckets:
            return
        client = MinioStorageClient(
            endpoint=self.config.minio_endpoint,
            access_key=self.config.minio_access_key,
            secret_key=self.config.minio_secret_key,
            secure=self.config.minio_secure,
        )
        client.ensure_bucket(bucket)
        self._ensured_buckets.add(bucket)

    def table_uri(self, table_name: str, is_demo: bool = False, *, create_dir: bool = True) -> str:
        if table_name in SILVER_TABLE_SPECS:
            base = self.config.demo_silver_base_path if is_demo else self.config.silver_base_path
            return _join_table_uri(base, table_name, create_dir=create_dir)
        if table_name in QUALITY_TABLE_SPECS:
            return _join_table_uri(self.config.quality_base_path, table_name, create_dir=create_dir)
        raise ValueError(f"Unknown table name: {table_name}")

    def _is_delta_table(self, uri: str) -> bool:
        from delta.tables import DeltaTable

        spark = self._get_spark()
        return bool(DeltaTable.isDeltaTable(spark, uri))

    def _open_or_create(
        self,
        table_name: str,
        is_demo: bool = False,
        partition_by: list[str] | None = None,
    ):
        from delta.tables import DeltaTable

        spark = self._get_spark()
        uri = self.table_uri(table_name, is_demo=is_demo)
        self._ensure_s3_bucket(uri)
        if DeltaTable.isDeltaTable(spark, uri):
            return DeltaTable.forPath(spark, uri)

        empty_df = spark.createDataFrame([], schema=get_spark_schema(table_name))
        writer = empty_df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(uri)
        return DeltaTable.forPath(spark, uri)

    def _overwrite_empty(
        self,
        table_name: str,
        is_demo: bool = False,
        partition_by: list[str] | None = None,
    ) -> None:
        spark = self._get_spark()
        uri = self.table_uri(table_name, is_demo=is_demo)
        self._ensure_s3_bucket(uri)
        empty_df = spark.createDataFrame([], schema=get_spark_schema(table_name))
        writer = empty_df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(uri)

    def ensure_all_tables(self) -> None:
        """Đảm bảo toàn bộ 7 bảng Silver và 4 bảng Quality đã tồn tại trên Delta Lake."""
        for tname in SILVER_TABLE_SPECS:
            part = ["listened_date"] if (tname == "fact_listen" and self.config.partition_fact_by_date) else None
            self._open_or_create(tname, is_demo=False, partition_by=part)
        for tname in QUALITY_TABLE_SPECS:
            self._open_or_create(tname, is_demo=False)

    def reset_tables_for_reprocess(self) -> None:
        """Đặt lại toàn bộ bảng Silver và bảng Quality (trừ pipeline_runs) để chạy làm sạch lại từ đầu."""
        for tname in SILVER_TABLE_SPECS:
            part = ["listened_date"] if (tname == "fact_listen" and self.config.partition_fact_by_date) else None
            self._overwrite_empty(tname, is_demo=False, partition_by=part)

            demo_uri = self.table_uri(tname, is_demo=True, create_dir=False)
            if self._is_delta_table(demo_uri):
                self._overwrite_empty(tname, is_demo=True, partition_by=part)

        for tname in QUALITY_TABLE_SPECS:
            if tname == "pipeline_runs":
                continue
            self._overwrite_empty(tname, is_demo=False)

    def table_version(self, table_name: str, is_demo: bool = False) -> int:
        dt = self._open_or_create(table_name, is_demo=is_demo)
        return int(dt.history(1).first()["version"])

    def all_table_versions(self) -> dict[str, int]:
        return {tname: self.table_version(tname) for tname in ALL_TABLE_SPECS}

    def read_rows(self, table_name: str, is_demo: bool = False) -> list[dict[str, Any]]:
        """Đọc các dòng của một bảng Delta thành danh sách dict (chỉ dùng cho inspect/test nhỏ)."""
        uri = self.table_uri(table_name, is_demo=is_demo, create_dir=False)
        if not self._is_delta_table(uri):
            return []
        df = self._get_spark().read.format("delta").load(uri)
        return [row.asDict(recursive=True) for row in df.toLocalIterator()]

    def load_succeeded_file_keys(self, pipeline_version: str) -> set[tuple[str, str, str]]:
        """Đọc tập khóa (pipeline_version, source_uri, object_version) đã hoàn tất (status='succeeded')."""
        from pyspark.sql import functions as F

        uri = self.table_uri("processed_files", is_demo=False, create_dir=False)
        if not self._is_delta_table(uri):
            return set()
        df = (
            self._get_spark()
            .read.format("delta")
            .load(uri)
            .where((F.col("pipeline_version") == pipeline_version) & (F.col("status") == "succeeded"))
            .select("pipeline_version", "source_uri", "object_version")
        )
        return {
            (str(r["pipeline_version"]), str(r["source_uri"]), str(r["object_version"]))
            for r in df.toLocalIterator()
        }

    def deduplicate_and_merge_listens(
        self,
        staged_versions_dir: Path | None,
        *,
        is_demo: bool = False,
        fail_after_fact_merge: bool = False,
        status_output_dir: Path | None = None,
    ) -> dict[str, int]:
        """Khử trùng lượt nghe trong batch bằng Spark Window và MERGE listen_versions + fact_listen."""
        from pyspark import StorageLevel
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        part = ["listened_date"] if self.config.partition_fact_by_date else None
        dt_versions = self._open_or_create("listen_versions", is_demo=is_demo)
        dt_fact = self._open_or_create("fact_listen", is_demo=is_demo, partition_by=part)

        if staged_versions_dir is None or not staged_versions_dir.exists():
            return {
                "valid_records": 0,
                "duplicate_in_batch": 0,
                "unique_valid_records": 0,
                "already_present_records": 0,
                "inserted_records": 0,
            }

        spark = self._get_spark()
        staged_df = spark.read.parquet(str(staged_versions_dir))

        w_event = Window.partitionBy("event_id").orderBy(
            F.col("_ingested_ts_float").desc(),
            F.col("crawled_at").desc(),
            F.col("source_uri").desc(),
            F.col("line_number").asc(),
        )
        ranked = (
            staged_df.withColumn("_rn", F.row_number().over(w_event))
            .withColumn("is_selected", F.col("_rn") == F.lit(1))
            .persist(StorageLevel.DISK_ONLY)
        )

        try:
            counts_row = ranked.agg(
                F.count("*").cast("long").alias("total_valid"),
                F.sum(F.when(F.col("is_selected"), F.lit(1)).otherwise(F.lit(0)))
                .cast("long")
                .alias("unique_valid"),
            ).first()
            total_valid = int(counts_row["total_valid"] or 0)
            unique_valid = int(counts_row["unique_valid"] or 0)
            dup_in_batch = total_valid - unique_valid

            if total_valid == 0:
                return {
                    "valid_records": 0,
                    "duplicate_in_batch": 0,
                    "unique_valid_records": 0,
                    "already_present_records": 0,
                    "inserted_records": 0,
                }

            lv_source = _align_df_to_table(ranked, "listen_versions")
            (
                dt_versions.alias("t")
                .merge(
                    lv_source.alias("s"),
                    "t.event_id = s.event_id AND t.source_record_id = s.source_record_id",
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

            winners = ranked.where(F.col("is_selected"))
            fact_source = _align_df_to_table(winners, "fact_listen")

            target_fact_ids = spark.read.format("delta").load(self.table_uri("fact_listen", is_demo=is_demo)).select("event_id")
            already_present = int(fact_source.select("event_id").join(target_fact_ids, on="event_id", how="left_semi").count())
            inserted = unique_valid - already_present

            (
                dt_fact.alias("t")
                .merge(fact_source.alias("s"), "t.event_id = s.event_id")
                .whenNotMatchedInsertAll()
                .execute()
            )

            if fail_after_fact_merge:
                raise RuntimeError("Simulated failure after fact_listen merge before dimension merge")

            if status_output_dir is not None:
                status_df = ranked.select(
                    F.col("source_record_id"),
                    F.when(F.col("is_selected"), F.lit("VALID_SELECTED"))
                    .otherwise(F.lit("DUPLICATE_IN_BATCH"))
                    .alias("status"),
                    F.col("is_selected").cast("boolean").alias("is_selected"),
                )
                status_df.write.mode("overwrite").option("compression", "snappy").parquet(str(status_output_dir))

            return {
                "valid_records": total_valid,
                "duplicate_in_batch": dup_in_batch,
                "unique_valid_records": unique_valid,
                "already_present_records": already_present,
                "inserted_records": inserted,
            }
        finally:
            ranked.unpersist(blocking=True)

    def coalesce_and_merge_dimension(
        self,
        table_name: str,
        staged_dim_dir: Path | None,
        *,
        is_demo: bool = False,
        retained_output_dir: Path | None = None,
    ) -> list[str]:
        """Chọn snapshot mới nhất, coalesce trong batch và với bảng đích trên Delta Lake."""
        from pyspark import StorageLevel
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        dt = self._open_or_create(table_name, is_demo=is_demo)
        if staged_dim_dir is None or not staged_dim_dir.exists():
            return []

        spark = self._get_spark()
        staged_df = spark.read.parquet(str(staged_dim_dir))
        if staged_df.limit(1).count() == 0:
            return []

        pk_cols = TABLE_PRIMARY_KEYS[table_name]
        opt_cols = DIM_OPTIONAL_FIELDS.get(table_name, ())
        dtype_by_col = {c.name: c.dtype for c in SILVER_TABLE_SPECS[table_name]}

        w_order = Window.partitionBy(*pk_cols).orderBy(
            F.col("crawled_at").desc(),
            F.col("_ingested_ts_float").desc(),
            F.col("_source_record_id").desc(),
        )
        w_full = w_order.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

        work_df = staged_df.withColumn("_rn", F.row_number().over(w_order))
        retained_note_cols = []
        coalesced_col_exprs: dict[str, Any] = {}

        for opt_col in opt_cols:
            dtype = dtype_by_col[opt_col]
            non_empty = _spark_non_empty_expr(F.col(opt_col), dtype)
            cand_struct = F.when(
                non_empty,
                F.struct(
                    F.col(opt_col).alias("val"),
                    F.col("_source_record_id").alias("src"),
                ),
            )
            best_struct = F.first(cand_struct, ignorenulls=True).over(w_full)
            work_df = work_df.withColumn(f"_best_{opt_col}", best_struct)

            best_col = F.col(f"_best_{opt_col}")
            coalesced_col_exprs[opt_col] = F.when(non_empty, F.col(opt_col)).otherwise(
                F.when(best_col.isNotNull(), best_col.getField("val")).otherwise(F.col(opt_col))
            )
            note_col = F.when(
                (~non_empty) & best_col.isNotNull() & (best_col.getField("src") != F.col("_source_record_id")),
                F.concat(
                    F.lit(f"{table_name}.{opt_col}:batch:"),
                    F.substring(best_col.getField("src"), 1, 8),
                ),
            ).cast("string")
            work_df = work_df.withColumn(f"_note_{opt_col}", note_col)
            retained_note_cols.append(F.col(f"_note_{opt_col}"))

        winners_df = work_df.where(F.col("_rn") == F.lit(1))
        for opt_col, expr in coalesced_col_exprs.items():
            winners_df = winners_df.withColumn(opt_col, expr)

        if retained_note_cols:
            winners_df = winners_df.withColumn(
                "_batch_retained",
                F.filter(F.array(*retained_note_cols), lambda x: x.isNotNull()),
            )
        else:
            winners_df = winners_df.withColumn("_batch_retained", F.array().cast("array<string>"))

        winners_persisted = winners_df.persist(StorageLevel.DISK_ONLY)

        try:
            if retained_output_dir is not None and opt_cols:
                notes_df = winners_persisted.where(F.size("_batch_retained") > 0).select(
                    F.col("_source_record_id").alias("source_record_id"),
                    F.col("_batch_retained").alias("retained_fields"),
                )
                if notes_df.limit(1).count() > 0:
                    notes_df.write.mode("append").option("compression", "snappy").parquet(str(retained_output_dir))

            # Kiểm tra nhanh các cột được giữ lại từ bảng đích bằng 1 truy vấn aggregate duy nhất (trả về 1 dòng)
            target_retained_notes: list[str] = []
            if opt_cols:
                target_df = spark.read.format("delta").load(self.table_uri(table_name, is_demo=is_demo))
                joined = (
                    winners_persisted.alias("s")
                    .join(target_df.alias("t"), on=list(pk_cols), how="inner")
                    .where(F.col("s.crawled_at") > F.col("t.crawled_at"))
                )
                agg_exprs = [
                    F.max(
                        F.when(
                            (~_spark_non_empty_expr(F.col(f"s.{c}"), dtype_by_col[c]))
                            & _spark_non_empty_expr(F.col(f"t.{c}"), dtype_by_col[c]),
                            F.lit(1),
                        ).otherwise(F.lit(0))
                    ).alias(f"ret_{c}")
                    for c in opt_cols
                ]
                ret_row = joined.agg(*agg_exprs).first()
                if ret_row is not None:
                    for c in opt_cols:
                        if int(ret_row[f"ret_{c}"] or 0) > 0:
                            target_retained_notes.append(f"{table_name}.{c}:target_delta")

            source_clean = _align_df_to_table(winners_persisted, table_name)
            predicate = " AND ".join(f"t.{col} = s.{col}" for col in pk_cols)

            update_set: dict[str, str] = {}
            opt_set = set(opt_cols)
            for col_spec in SILVER_TABLE_SPECS[table_name]:
                cname = col_spec.name
                if cname in pk_cols:
                    continue
                if cname in opt_set:
                    if col_spec.dtype.startswith("array<"):
                        update_set[cname] = f"CASE WHEN size(s.{cname}) > 0 THEN s.{cname} ELSE t.{cname} END"
                    else:
                        update_set[cname] = f"coalesce(s.{cname}, t.{cname})"
                else:
                    update_set[cname] = f"s.{cname}"

            (
                dt.alias("t")
                .merge(source_clean.alias("s"), predicate)
                .whenMatchedUpdate(condition="s.crawled_at > t.crawled_at", set=update_set)
                .whenNotMatchedInsertAll()
                .execute()
            )
            return target_retained_notes
        finally:
            winners_persisted.unpersist(blocking=True)

    def merge_quality_df(self, table_name: str, df) -> None:
        """MERGE DataFrame vào bảng Quality (quarantine, record_audit, processed_files, pipeline_runs)."""
        dt = self._open_or_create(table_name, is_demo=False)
        if df is None or df.limit(1).count() == 0:
            return
        pk_cols = TABLE_PRIMARY_KEYS[table_name]
        predicate = " AND ".join(f"t.{col} = s.{col}" for col in pk_cols)
        source_df = _align_df_to_table(df, table_name)
        (
            dt.alias("t")
            .merge(source_df.alias("s"), predicate)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def merge_quality_rows(self, table_name: str, rows: list[dict[str, Any]]) -> None:
        """MERGE danh sách nhỏ dict vào bảng Quality thông qua PyArrow/Parquet hoặc DataFrame trực tiếp."""
        if not rows:
            return
        spark = self._get_spark()
        df = spark.createDataFrame(rows, schema=get_spark_schema(table_name))
        self.merge_quality_df(table_name, df)

    def vacuum_table(
        self,
        table_name: str,
        *,
        retention_hours: int = 24,
        dry_run: bool = False,
        is_demo: bool = False,
    ) -> list[str]:
        """Chạy Delta VACUUM trên Spark cho một bảng để xóa các file không còn tham chiếu quá retention_hours."""
        if int(retention_hours) < 0:
            raise ValueError("retention_hours must be >= 0")

        uri = self.table_uri(table_name, is_demo=is_demo, create_dir=False)
        local_dir = _local_dir_from_uri(uri)
        if local_dir is not None:
            if not (local_dir / "_delta_log").is_dir():
                return []
            if not has_local_files_older_than(local_dir, int(retention_hours)):
                return []
        if not self._is_delta_table(uri):
            return []

        spark = self._get_spark()
        prev_check = spark.conf.get("spark.databricks.delta.retentionDurationCheck.enabled", "true")
        try:
            if int(retention_hours) < 168:
                spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

            dry_rows = spark.sql(f"VACUUM delta.`{uri}` RETAIN {int(retention_hours)} HOURS DRY RUN").collect()
            candidates = sorted(_strip_table_uri_prefix(row[0], uri) for row in dry_rows if row and row[0])
            if not dry_run and candidates:
                spark.sql(f"VACUUM delta.`{uri}` RETAIN {int(retention_hours)} HOURS")
            return candidates
        finally:
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", prev_check)

    def vacuum_silver_tables(
        self,
        *,
        retention_hours: int | None = None,
        dry_run: bool = False,
        include_quality: bool = True,
        include_demo: bool = True,
    ) -> dict[str, Any]:
        """Chạy VACUUM cho toàn bộ bảng Delta tầng Silver (và tùy chọn Quality / Demo)."""
        eff_retention = self.config.vacuum_retention_hours if retention_hours is None else int(retention_hours)
        if eff_retention < 0:
            raise ValueError("retention_hours must be >= 0")

        tables_report: dict[str, list[str]] = {}
        total_deleted = 0

        for tname in SILVER_TABLE_SPECS:
            deleted = self.vacuum_table(
                tname,
                retention_hours=eff_retention,
                dry_run=dry_run,
                is_demo=False,
            )
            tables_report[tname] = deleted
            total_deleted += len(deleted)

        if include_demo:
            demo_base = str(self.config.demo_silver_base_path)
            has_demo_root = demo_base.startswith(("s3://", "s3a://")) or Path(demo_base).is_dir()
            if has_demo_root:
                for tname in SILVER_TABLE_SPECS:
                    demo_uri = self.table_uri(tname, is_demo=True, create_dir=False)
                    local_demo_dir = _local_dir_from_uri(demo_uri)
                    if local_demo_dir is not None and not (local_demo_dir / "_delta_log").is_dir():
                        continue
                    if self._is_delta_table(demo_uri):
                        deleted_demo = self.vacuum_table(
                            tname,
                            retention_hours=eff_retention,
                            dry_run=dry_run,
                            is_demo=True,
                        )
                        tables_report[f"demo/{tname}"] = deleted_demo
                        total_deleted += len(deleted_demo)

        if include_quality:
            for tname in QUALITY_TABLE_SPECS:
                deleted = self.vacuum_table(
                    tname,
                    retention_hours=eff_retention,
                    dry_run=dry_run,
                    is_demo=False,
                )
                tables_report[tname] = deleted
                total_deleted += len(deleted)

        return {
            "retention_hours": eff_retention,
            "dry_run": bool(dry_run),
            "tables": tables_report,
            "total_deleted_files": total_deleted,
        }

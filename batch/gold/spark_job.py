"""Publish Spark reports from a pinned Silver Delta snapshot, manifest last."""
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from .spark import session, spark_uri, stop_all_sessions
from .spark_analytics import QUERIES, cleanup, prepare

PIPELINE_VERSION = 4

# Các bảng tổng hợp nhỏ được gom về 1 file Parquet để giảm phân mảnh & lượt gọi MinIO
_SINGLE_PART_TABLES = frozenset({
    "hour_distribution",
    "weekday_distribution",
    "weekday_hour_distribution",
    "day_type_distribution",
    "day_comparison",
    "user_genre_top",
    "global_genre",
    "genre_diversity",
    "genre_by_hour",
    "genre_by_weekday",
})


def _probe_silver_source_fast(cfg) -> dict[str, object] | None:
    """Đọc nhanh version và table_id của Silver bằng delta-rs mà không cần mở Spark JVM."""
    try:
        from deltalake import DeltaTable

        legacy_uri = cfg.silver.replace("s3a://", "s3://", 1)
        opts = cfg.delta_options() if legacy_uri.startswith("s3://") else None
        delta = DeltaTable(legacy_uri, storage_options=opts)
        return {
            "path": cfg.silver,
            "format": "delta",
            "version": int(delta.version()),
            "id": delta.metadata().id,
        }
    except Exception:  # noqa: BLE001
        return None


def refresh(store, spark=None):
    cfg = store.settings
    latest = store.latest()
    if spark is None and latest and latest.get("pipeline_version") == PIPELINE_VERSION:
        fast_source = _probe_silver_source_fast(cfg)
        if fast_source is not None and all(latest["source"].get(k) == v for k, v in fast_source.items()):
            return {"status": "unchanged", "run_id": latest["run_id"], "version": fast_source["version"]}

    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession

    preexisting = SparkSession.getActiveSession()
    owns_spark = spark is None and preexisting is None
    spark = spark or session("music-batch-gold", endpoint=cfg.endpoint, access=cfg.access,
                             secret=cfg.secret, secure=cfg.secure)
    prepared = False
    try:
        uri = spark_uri(cfg.silver)
        delta = DeltaTable.forPath(spark, uri)
        source = {"path": cfg.silver, "format": "delta", "version": int(delta.history(1).first()["version"]),
                  "id": delta.detail().first()["id"]}
        if (latest and latest.get("pipeline_version") == PIPELINE_VERSION
                and all(latest["source"].get(k) == v for k, v in source.items())):
            return {"status": "unchanged", "run_id": latest["run_id"], "version": source["version"]}
        run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:8]
        silver = spark.read.format("delta").option("versionAsOf", source["version"]).load(uri)
        store.ensure_bucket()
        tables = {}
        source.update(prepare(spark, silver))
        prepared = True
        with TemporaryDirectory(prefix="music-gold-spark-") as scratch:
            for name, query in QUERIES.items():
                path = Path(scratch) / name
                frame = spark.sql(query)
                out_frame = frame.coalesce(1) if name in _SINGLE_PART_TABLES else frame
                out_frame.write.mode("errorifexists").option("compression", "snappy").parquet(path.as_uri())
                tables[name] = store.put_dataset(run, name, path, frame.schema.jsonValue())
        store.commit({"status": "succeeded", "run_id": run, "pipeline_version": PIPELINE_VERSION,
                      "engine": "spark", "source": source, "timezone": "UTC", "format": "parquet",
                      "tables": tables, "completed_at_utc": datetime.now(timezone.utc).isoformat()})
        return {"status": "published", "run_id": run, "version": source["version"], "rows": source["rows"]}
    finally:
        if prepared:
            cleanup(spark)
        if owns_spark:
            stop_all_sessions(spark, shutdown_jvm=True)

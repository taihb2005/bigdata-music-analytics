"""Điều phối huấn luyện Spark ALS (xu hướng 7 ngày), lưu Delta Lake trên MinIO và dọn bảng Item-KNN cũ."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import DataFrame

from batch.common.config import (
    ALS_PIPELINE_VERSION,
    DEFAULT_ALS_PREFIX,
    DEFAULT_LEGACY_KNN_PREFIX,
    SPARK_ALS_SHUFFLE_PARTITIONS,
    AlsConfig,
)
from .catalog import Settings
from .spark import session, spark_uri

logger = logging.getLogger("batch.gold.als_job")


def _unpersist_all(cached: list[DataFrame]) -> None:
    while cached:
        frame = cached.pop()
        try:
            frame.unpersist(blocking=True)
        except Exception:  # noqa: BLE001
            pass


def _ensure_gold_bucket(settings: Settings) -> None:
    client = settings.client()
    if not client.bucket_exists(settings.bucket):
        try:
            client.make_bucket(settings.bucket)
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "code", None) != "BucketAlreadyOwnedByYou":
                raise


def purge_legacy_knn_tables(
    settings: Settings,
    *,
    legacy_prefix: str = DEFAULT_LEGACY_KNN_PREFIX,
) -> dict[str, object]:
    """Xóa toàn bộ bảng/manifest Item-KNN cũ trên bucket Gold của MinIO."""
    from minio.deleteobjects import DeleteObject

    client = settings.client()
    if not client.bucket_exists(settings.bucket):
        return {"bucket": settings.bucket, "prefix": legacy_prefix, "deleted_objects": 0}

    normalized = legacy_prefix.strip("/")
    prefix = f"{normalized}/" if normalized else ""
    targets = [
        DeleteObject(obj.object_name)
        for obj in client.list_objects(settings.bucket, prefix=prefix, recursive=True)
        if obj.object_name
    ]
    if not targets:
        return {"bucket": settings.bucket, "prefix": normalized, "deleted_objects": 0}

    errors = list(client.remove_objects(settings.bucket, targets))
    if errors:
        raise RuntimeError(f"Failed to delete legacy Item-KNN objects: {errors[0]}")

    logger.info(
        "Purged %d legacy Item-KNN objects from s3a://%s/%s",
        len(targets),
        settings.bucket,
        normalized,
    )
    return {"bucket": settings.bucket, "prefix": normalized, "deleted_objects": len(targets)}


def _read_existing_als_marker(spark, delta_uri: str) -> dict[str, object] | None:
    from delta.tables import DeltaTable

    try:
        if not DeltaTable.isDeltaTable(spark, delta_uri):
            return None
        row = (
            spark.read.format("delta")
            .load(delta_uri)
            .select("run_id", "silver_version", "generated_at_utc")
            .limit(1)
            .first()
        )
        if row is None:
            return None
        return {
            "run_id": row["run_id"],
            "silver_version": int(row["silver_version"]),
            "completed_at_utc": row["generated_at_utc"],
        }
    except Exception:  # noqa: BLE001
        return None


def resolve_als_delta_path(settings: Settings) -> str:
    """Xác định đường dẫn Delta Lake đích cho bảng gợi ý ALS trên MinIO."""
    import os

    override = (os.getenv("GOLD_ALS_DELTA_PATH") or "").strip()
    if override:
        return spark_uri(override)
    prefix = (os.getenv("MINIO_GOLD_ALS_PREFIX") or DEFAULT_ALS_PREFIX).strip("/")
    return f"s3a://{settings.bucket}/{prefix}" if prefix else f"s3a://{settings.bucket}"


def refresh_als_recommendations(
    settings: Settings | None = None,
    spark=None,
    config: AlsConfig | None = None,
    *,
    force: bool = False,
    purge_legacy_knn: bool = True,
) -> dict[str, object]:
    """Chạy Spark ALS theo xu hướng 7 ngày gần nhất và ghi Top-20 bài hát ra Delta Lake trên MinIO."""
    from delta.tables import DeltaTable

    from .als_recommender import (
        build_top_n_recommendations,
        build_trending_7d,
        fit_and_recommend_als,
        inspect_dim_user_source,
        inspect_silver_table_source,
        prepare_7d_interactions,
        resolve_all_users,
    )

    cfg = settings or Settings.for_als_recommendations()
    als_cfg = config or AlsConfig.from_env()
    spark = spark or session(
        "music-batch-gold-als",
        endpoint=cfg.endpoint,
        access=cfg.access,
        secret=cfg.secret,
        secure=cfg.secure,
    )

    if purge_legacy_knn and str(cfg.endpoint or "").strip():
        try:
            purge_legacy_knn_tables(cfg)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not purge legacy Item-KNN objects: %s", exc)

    silver_uri = spark_uri(cfg.silver)
    delta_silver = DeltaTable.forPath(spark, silver_uri)
    fact_version = int(delta_silver.history(1).first()["version"])
    dim_user_info = inspect_dim_user_source(spark, cfg.silver, als_cfg)
    dim_track_info = inspect_silver_table_source(spark, cfg.silver, "dim_track")
    dim_artist_info = inspect_silver_table_source(spark, cfg.silver, "dim_artist")

    delta_target_uri = resolve_als_delta_path(cfg)
    existing = _read_existing_als_marker(spark, delta_target_uri)
    if not force and existing and existing["silver_version"] == fact_version:
        return {
            "status": "unchanged",
            "run_id": existing["run_id"],
            "silver_version": fact_version,
            "delta_path": delta_target_uri,
        }

    now_utc = datetime.now(timezone.utc)
    now_utc7 = now_utc + timedelta(hours=7)
    run_id = now_utc.strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:8]
    run_date = now_utc7.strftime("%Y-%m-%d")
    generated_at_utc = now_utc.isoformat().replace("+00:00", "Z")

    prev_shuffle = spark.conf.get("spark.sql.shuffle.partitions", None)
    spark.conf.set("spark.sql.shuffle.partitions", str(SPARK_ALS_SHUFFLE_PARTITIONS))

    cached: list[DataFrame] = []
    if delta_target_uri.startswith("s3a://"):
        _ensure_gold_bucket(cfg)

    try:
        df_silver = spark.read.format("delta").option("versionAsOf", fact_version).load(silver_uri)
        df_dim_track = (
            spark.read.format("delta")
            .option("versionAsOf", int(dim_track_info["version"]))
            .load(str(dim_track_info["uri"]))
            if dim_track_info
            else None
        )
        df_dim_artist = (
            spark.read.format("delta")
            .option("versionAsOf", int(dim_artist_info["version"]))
            .load(str(dim_artist_info["uri"]))
            if dim_artist_info
            else None
        )
        df_interactions, df_catalog, win_stats = prepare_7d_interactions(
            df_silver,
            als_cfg,
            df_dim_track=df_dim_track,
            df_dim_artist=df_dim_artist,
        )
        df_interactions = df_interactions.persist(StorageLevel.DISK_ONLY)
        df_catalog = df_catalog.persist(StorageLevel.DISK_ONLY)
        cached.extend([df_interactions, df_catalog])

        df_trending = build_trending_7d(df_interactions, als_cfg).persist(StorageLevel.DISK_ONLY)
        df_all_users = resolve_all_users(
            spark,
            cfg.silver,
            df_interactions,
            als_cfg,
            dim_user_info=dim_user_info,
        ).persist(StorageLevel.DISK_ONLY)
        cached.extend([df_trending, df_all_users])

        df_als_recs = fit_and_recommend_als(df_interactions, als_cfg)
        df_final = build_top_n_recommendations(
            df_all_users,
            df_als_recs,
            df_trending,
            df_catalog,
            silver_version=fact_version,
            run_id=run_id,
            run_date=run_date,
            window_start_ts=win_stats["window_start_ts"],
            window_end_ts=win_stats["window_end_ts"],
            generated_at_utc=generated_at_utc,
            config=als_cfg,
        ).persist(StorageLevel.DISK_ONLY)
        cached.append(df_final)

        rows_written = df_final.count()
        users_count = df_all_users.count()

        (
            df_final.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("userMetadata", json.dumps({
                "pipeline_version": ALS_PIPELINE_VERSION,
                "algorithm": "spark_als_implicit_7d",
                "run_id": run_id,
                "silver_version": fact_version,
                "hyperparameters": als_cfg.to_metadata_dict(),
            }))
            .save(delta_target_uri)
        )

        logger.info(
            "Published Gold Spark ALS recommendations to %s (run_id=%s, users=%d, rows=%d, silver_version=%d)",
            delta_target_uri,
            run_id,
            users_count,
            rows_written,
            fact_version,
        )
        return {
            "status": "succeeded",
            "algorithm": "spark_als_implicit_7d",
            "run_id": run_id,
            "run_date": run_date,
            "silver_version": fact_version,
            "users_count": users_count,
            "rows_written": rows_written,
            "delta_path": delta_target_uri,
            "completed_at_utc": generated_at_utc,
        }
    finally:
        _unpersist_all(cached)
        if prev_shuffle is not None:
            spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle)

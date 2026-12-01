"""Điều phối xuất bản bảng gợi ý Item-KNN lên tầng Gold từ snapshot Silver cố định (<= 4GB RAM)."""
from __future__ import annotations

from datetime import datetime, timezone
import logging
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import DataFrame

from .item_knn import (
    build_global_popularity,
    build_item_similar_tracks,
    build_user_item_matrix,
    fit_item_knn,
    inspect_dim_user_source,
    prepare_clean_listens,
    resolve_all_datalake_users,
    write_all_user_recommendations,
    write_parquet_nonempty_parts,
)
from .knn_constants import (
    ITEM_SIMILAR_TRACKS_TABLE,
    KNN_PIPELINE_VERSION,
    USER_RECOMMENDATIONS_TABLE,
    ItemKnnConfig,
)
from .spark import session, spark_uri

logger = logging.getLogger("batch.gold.knn_job")


def _same_published_inputs(
    latest: dict[str, object] | None,
    source_key: dict[str, object],
    hyperparams: dict[str, object],
) -> bool:
    if not latest or latest.get("pipeline_version") != KNN_PIPELINE_VERSION:
        return False
    prev_source = latest.get("source")
    if not isinstance(prev_source, dict):
        return False
    if not all(prev_source.get(k) == v for k, v in source_key.items()):
        return False
    return latest.get("hyperparameters") == hyperparams


def _unpersist_all(cached: list[DataFrame]) -> None:
    while cached:
        frame = cached.pop()
        try:
            frame.unpersist(blocking=True)
        except Exception:  # noqa: BLE001
            pass


def refresh_recommendations(
    store,
    spark=None,
    config: ItemKnnConfig | None = None,
    *,
    force: bool = False,
) -> dict[str, object]:
    """Phân tích và tạo user_recommendations + item_similar_tracks lên MinIO Gold."""
    from delta.tables import DeltaTable

    cfg = store.settings
    knn_cfg = config or ItemKnnConfig.from_env()
    spark = spark or session(
        "music-batch-gold",
        endpoint=cfg.endpoint,
        access=cfg.access,
        secret=cfg.secret,
        secure=cfg.secure,
    )

    uri = spark_uri(cfg.silver)
    delta = DeltaTable.forPath(spark, uri)
    fact_version = int(delta.history(1).first()["version"])
    fact_id = delta.detail().first()["id"]

    dim_user_info = inspect_dim_user_source(spark, cfg.silver, knn_cfg)
    source_key: dict[str, object] = {
        "path": cfg.silver,
        "format": "delta",
        "version": fact_version,
        "id": fact_id,
        "dim_user_version": dim_user_info["version"] if dim_user_info else None,
        "dim_user_id": dim_user_info["id"] if dim_user_info else None,
    }
    hyperparams = knn_cfg.to_manifest_dict()

    latest = store.latest()
    if not force and _same_published_inputs(latest, source_key, hyperparams):
        return {
            "status": "unchanged",
            "run_id": latest["run_id"],
            "version": fact_version,
        }

    run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:8]
    prev_shuffle = spark.conf.get("spark.sql.shuffle.partitions", None)
    spark.conf.set("spark.sql.shuffle.partitions", str(knn_cfg.pair_partitions))

    cached: list[DataFrame] = []
    store.ensure_bucket()

    try:
        df_silver = spark.read.format("delta").option("versionAsOf", fact_version).load(uri)
        df_clean, df_catalog, hygiene_stats = prepare_clean_listens(df_silver, knn_cfg)
        cached.extend([df_clean, df_catalog])

        df_ui = build_user_item_matrix(
            df_clean,
            cutoff_ts=hygiene_stats["max_ts"],
            config=knn_cfg,
        ).persist(StorageLevel.DISK_ONLY)
        cached.append(df_ui)
        ui_pairs_count = int(df_ui.count())

        # Giải phóng ngay bảng sự kiện chi tiết sau khi đã tổng hợp sang ma trận (user, track)
        df_clean.unpersist(blocking=True)
        cached.remove(df_clean)

        df_all_users, user_stats = resolve_all_datalake_users(spark, df_ui, dim_user_info)
        if dim_user_info is not None:
            cached.append(df_all_users)

        df_knn_raw, df_item_norms, eligible_tracks = fit_item_knn(df_ui, knn_cfg)
        cached.append(df_item_norms)
        df_knn = df_knn_raw.persist(StorageLevel.DISK_ONLY)
        cached.append(df_knn)
        knn_edges = int(df_knn.count())

        df_item_norms.unpersist(blocking=True)
        cached.remove(df_item_norms)

        df_pop = build_global_popularity(df_ui, knn_cfg).persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(df_pop)
        _ = df_pop.count()

        tables: dict[str, object] = {}
        with TemporaryDirectory(prefix="music-gold-knn-") as scratch:
            scratch_dir = Path(scratch)

            sim_path = scratch_dir / ITEM_SIMILAR_TRACKS_TABLE
            df_sim = build_item_similar_tracks(df_knn, df_catalog, fact_version, knn_cfg).orderBy(
                "track_id", "rank"
            )
            sim_schema = write_parquet_nonempty_parts(
                df_sim,
                sim_path,
                mode="errorifexists",
                max_records_per_file=knn_cfg.output_parquet_max_records_per_file,
            )

            rec_path = scratch_dir / USER_RECOMMENDATIONS_TABLE
            rec_schema = write_all_user_recommendations(
                df_ui=df_ui,
                df_knn=df_knn,
                df_global_pop=df_pop,
                df_all_users=df_all_users,
                df_catalog=df_catalog,
                total_users=user_stats["users"],
                silver_version=fact_version,
                output_dir=rec_path,
                config=knn_cfg,
            )

            # Giải phóng toàn bộ bộ nhớ đệm Spark trước khi PyArrow mở kiểm tra và tải Parquet lên MinIO
            _unpersist_all(cached)

            tables[ITEM_SIMILAR_TRACKS_TABLE] = store.put_dataset(
                run, ITEM_SIMILAR_TRACKS_TABLE, sim_path, sim_schema
            )
            tables[USER_RECOMMENDATIONS_TABLE] = store.put_dataset(
                run, USER_RECOMMENDATIONS_TABLE, rec_path, rec_schema
            )

        source_meta = {
            **source_key,
            "rows": hygiene_stats["raw_rows"],
            "clean_rows": hygiene_stats["clean_rows"],
            "removed_or_dup_rows": hygiene_stats["removed_or_dup_rows"],
            "max_listened_at": hygiene_stats["max_ts"],
            "users": user_stats["users"],
            "active_users": user_stats["active_users"],
            "cold_start_users": user_stats["cold_start_users"],
            "tracks": hygiene_stats["tracks"],
            "ui_pairs": ui_pairs_count,
            "eligible_knn_tracks": eligible_tracks,
            "knn_edges": knn_edges,
        }
        manifest = {
            "status": "succeeded",
            "run_id": run,
            "pipeline_version": KNN_PIPELINE_VERSION,
            "model": "item_knn",
            "engine": "spark",
            "source": source_meta,
            "hyperparameters": hyperparams,
            "timezone": "UTC",
            "format": "parquet",
            "tables": tables,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        store.commit(manifest)
        return {
            "status": "published",
            "run_id": run,
            "version": fact_version,
            "users": user_stats["users"],
            "rows": tables[USER_RECOMMENDATIONS_TABLE]["rows"],
        }
    finally:
        _unpersist_all(cached)
        if prev_shuffle is not None:
            spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle)

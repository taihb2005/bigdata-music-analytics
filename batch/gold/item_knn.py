"""Mô hình gợi ý bài hát Pruned Item-KNN thuần PySpark cho tầng Batch Gold.

1. Đọc và khử trùng tự nhiên lịch sử nghe từ Silver fact_listen, trích xuất catalog bài hát.
2. Hợp nhất danh sách người dùng từ cả fact_listen lẫn dim_user (nếu có) để phủ 100% user
   trong Data Lake (bao gồm cả user cold-start chưa có lượt nghe hợp lệ).
3. Tính trọng số phản hồi ngầm định suy giảm theo thời gian + thưởng yêu thích, chuẩn hóa L2.
4. Huấn luyện đồ thị đồng xuất hiện cắt tỉa với khóa nén 64-bit BIGINT và Shrunk Cosine Top-K.
5. Chấm điểm Top-N kết hợp Khám phá & Nghe lặp lại theo từng lô người dùng (bounded batching)
   kèm bù thiếu chỉ trên nhóm thiếu hụt (shortfall-only popularity backfill).
"""
from __future__ import annotations

import logging
import math
import os
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .knn_constants import ItemKnnConfig
from .spark import spark_uri

logger = logging.getLogger("batch.gold.item_knn")

REQUIRED_FACT_COLUMNS = frozenset({
    "event_id",
    "user_id",
    "listened_at",
    "track_id",
    "track_name",
    "artist_id",
    "artist_name",
})

MAX_PACKED_ITEM_INDEX = (1 << 31) - 1


def prepare_clean_listens(
    df_raw: DataFrame,
    config: ItemKnnConfig | None = None,
) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """Làm sạch, cắt tỉa, khử trùng tự nhiên và trích xuất danh mục bài hát."""
    cfg = config or ItemKnnConfig()
    missing_cols = REQUIRED_FACT_COLUMNS - set(df_raw.columns)
    if missing_cols:
        raise ValueError(f"Silver fact_listen is missing required columns: {sorted(missing_cols)}")

    has_loved = "loved" in df_raw.columns
    base = df_raw.select(
        F.trim(F.col("user_id").cast("string")).alias("user_id"),
        F.col("listened_at").cast("long").alias("listened_at"),
        F.trim(F.col("track_id").cast("string")).alias("track_id"),
        F.col("track_name").cast("string").alias("track_name"),
        F.col("artist_id").cast("string").alias("artist_id"),
        F.col("artist_name").cast("string").alias("artist_name"),
        (F.coalesce(F.col("loved").cast("boolean"), F.lit(False)) if has_loved else F.lit(False)).alias("loved"),
    )

    valid = base.filter(
        F.col("user_id").isNotNull()
        & (F.length("user_id") > 0)
        & F.col("track_id").isNotNull()
        & (F.length("track_id") > 0)
        & F.col("listened_at").isNotNull()
        & F.col("listened_at").between(cfg.min_valid_listened_at, cfg.max_valid_listened_at)
    )

    dedup = (
        valid.groupBy("user_id", "listened_at", "track_id")
        .agg(
            F.first("track_name", ignorenulls=True).alias("track_name"),
            F.first("artist_id", ignorenulls=True).alias("artist_id"),
            F.first("artist_name", ignorenulls=True).alias("artist_name"),
            F.max("loved").alias("loved"),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    raw_rows = int(df_raw.count())
    clean_meta = dedup.agg(
        F.count("*").alias("clean_rows"),
        F.max("listened_at").alias("max_ts"),
    ).first()
    clean_rows = int(clean_meta["clean_rows"] or 0)
    if clean_rows == 0 or clean_meta["max_ts"] is None:
        dedup.unpersist(blocking=True)
        raise ValueError("Silver fact_listen is empty or has no valid listening interactions")

    catalog = (
        dedup.groupBy("track_id")
        .agg(
            F.max_by(
                F.struct("track_name", "artist_id", "artist_name"),
                F.col("listened_at"),
            ).alias("meta")
        )
        .select(
            "track_id",
            F.col("meta.track_name").alias("track_name"),
            F.col("meta.artist_id").alias("artist_id"),
            F.col("meta.artist_name").alias("artist_name"),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    n_tracks = int(catalog.count())

    stats = {
        "raw_rows": raw_rows,
        "clean_rows": clean_rows,
        "removed_or_dup_rows": raw_rows - clean_rows,
        "max_ts": int(clean_meta["max_ts"]),
        "tracks": n_tracks,
    }
    return dedup, catalog, stats


def derive_dim_user_path(silver_fact_path: str) -> str | None:
    """Suy ra đường dẫn bảng Delta dim_user cùng cấp với fact_listen (hoặc từ GOLD_DIM_USER_PATH)."""
    explicit = (os.getenv("GOLD_DIM_USER_PATH") or "").strip()
    if explicit:
        return explicit
    trimmed = str(silver_fact_path).rstrip("/\\")
    if trimmed.endswith("/fact_listen") or trimmed.endswith("\\fact_listen"):
        return trimmed[: -len("fact_listen")] + "dim_user"
    return None


def inspect_dim_user_source(spark: SparkSession, silver_fact_path: str, config: ItemKnnConfig) -> dict[str, object] | None:
    """Kiểm tra bảng Delta dim_user (nếu được bật và tồn tại) để ghim snapshot đồng bộ."""
    if not config.include_dim_user_cold_start:
        return None
    dim_path = derive_dim_user_path(silver_fact_path)
    if not dim_path:
        return None
    from delta.tables import DeltaTable

    dim_uri = spark_uri(dim_path)
    try:
        if not DeltaTable.isDeltaTable(spark, dim_uri):
            return None
        delta_dim = DeltaTable.forPath(spark, dim_uri)
        history_row = delta_dim.history(1).first()
        detail_row = delta_dim.detail().first()
        if history_row is None or detail_row is None:
            return None
        return {
            "path": dim_path,
            "uri": dim_uri,
            "version": int(history_row["version"]),
            "id": detail_row["id"],
        }
    except Exception as exc:  # noqa: BLE001
        logger.warning("Skipping optional dim_user lookup at %s (%s)", dim_path, type(exc).__name__)
        return None


def resolve_all_datalake_users(
    spark: SparkSession,
    df_ui: DataFrame,
    dim_user_info: dict[str, object] | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Hợp nhất toàn bộ user_id từ fact_listen và dim_user để phủ 100% user trong Data Lake."""
    fact_users = df_ui.select("user_id").distinct()
    fact_user_count = int(fact_users.count())

    if dim_user_info is None:
        return fact_users, {
            "users": fact_user_count,
            "active_users": fact_user_count,
            "cold_start_users": 0,
        }

    df_dim = (
        spark.read.format("delta")
        .option("versionAsOf", int(dim_user_info["version"]))
        .load(str(dim_user_info["uri"]))
    )
    if "user_id" not in df_dim.columns:
        return fact_users, {
            "users": fact_user_count,
            "active_users": fact_user_count,
            "cold_start_users": 0,
        }

    dim_users = (
        df_dim.select(F.trim(F.col("user_id").cast("string")).alias("user_id"))
        .filter(F.col("user_id").isNotNull() & (F.length("user_id") > 0))
        .distinct()
    )
    all_users = fact_users.union(dim_users).distinct().persist(StorageLevel.MEMORY_AND_DISK)
    total_users = int(all_users.count())
    return all_users, {
        "users": total_users,
        "active_users": fact_user_count,
        "cold_start_users": max(0, total_users - fact_user_count),
    }


def build_user_item_matrix(
    df_events: DataFrame,
    cutoff_ts: int,
    config: ItemKnnConfig | None = None,
) -> DataFrame:
    """Tổng hợp lịch sử nghe thành ma trận thưa (user_id, track_id) với trọng số r_ui và chuẩn hóa L2."""
    cfg = config or ItemKnnConfig()
    decay_lambda = math.log(2.0) / max(cfg.half_life_days, 1e-6)

    agg = (
        df_events.groupBy("user_id", "track_id")
        .agg(
            F.count("*").alias("play_count"),
            F.max(F.col("loved").cast("int")).alias("loved_flag"),
            F.max("listened_at").alias("last_listened_at"),
        )
        .withColumn(
            "days_ago",
            F.greatest(
                F.lit(0.0),
                (F.lit(float(cutoff_ts)) - F.col("last_listened_at").cast("double")) / F.lit(86400.0),
            ),
        )
        .withColumn(
            "r_ui",
            F.log1p(F.col("play_count").cast("double"))
            * (F.lit(1.0) + F.lit(float(cfg.alpha_love)) * F.col("loved_flag").cast("double"))
            * F.exp(-F.lit(decay_lambda) * F.col("days_ago")),
        )
    )

    w_user = Window.partitionBy("user_id")
    return (
        agg.withColumn("user_l2_norm", F.sqrt(F.sum(F.col("r_ui") * F.col("r_ui")).over(w_user)))
        .withColumn("user_max_r", F.max("r_ui").over(w_user))
        .withColumn("r_ui_sim", F.col("r_ui") / F.greatest(F.col("user_l2_norm"), F.lit(cfg.norm_epsilon)))
        .withColumn("norm_repeat_score", F.col("r_ui") / F.greatest(F.col("user_max_r"), F.lit(cfg.norm_epsilon)))
        .drop("days_ago", "user_l2_norm", "user_max_r")
    )


def compute_item_cooccurrence(
    df_ui: DataFrame,
    config: ItemKnnConfig | None = None,
) -> tuple[DataFrame, DataFrame, int]:
    """Tính bảng đồng xuất hiện gốc (track_i, track_j, co_users, cosine_raw) với khóa BIGINT 64-bit."""
    cfg = config or ItemKnnConfig()
    effective_min_users = max(int(cfg.min_users_per_item), int(cfg.min_cooccurrence))

    item_norms = (
        df_ui.groupBy("track_id")
        .agg(
            F.count("*").alias("n_users"),
            F.sqrt(F.sum(F.col("r_ui_sim") * F.col("r_ui_sim"))).alias("item_norm"),
        )
        .filter((F.col("n_users") >= F.lit(effective_min_users)) & (F.col("item_norm") > F.lit(0.0)))
        .coalesce(1)
        .sortWithinPartitions("track_id")
        .withColumn("item_idx", F.monotonically_increasing_id() + F.lit(1))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    eligible_cnt = int(item_norms.count())
    if eligible_cnt > MAX_PACKED_ITEM_INDEX:
        item_norms.unpersist(blocking=True)
        raise OverflowError(f"Eligible tracks ({eligible_cnt}) exceed 31-bit pair packing limit")

    if eligible_cnt < 2:
        empty_pairs = df_ui.sparkSession.createDataFrame(
            [],
            "track_i string, track_j string, co_users long, cosine_raw double",
        )
        return empty_pairs, item_norms, eligible_cnt

    ui_filtered = df_ui.join(item_norms.select("track_id", "item_idx"), on="track_id", how="inner")

    w_cap = Window.partitionBy("user_id").orderBy(
        F.desc("r_ui"), F.desc("last_listened_at"), F.asc("item_idx")
    )
    ui_capped = (
        ui_filtered.withColumn("_rn", F.row_number().over(w_cap))
        .filter(F.col("_rn") <= F.lit(int(cfg.max_user_items_for_sim)))
        .select("user_id", "item_idx", "r_ui_sim")
        .repartition(int(cfg.pair_partitions), "user_id")
    )

    left = ui_capped.select(
        F.col("user_id"),
        F.col("item_idx").alias("idx_i"),
        F.col("r_ui_sim").alias("w_i"),
    )
    right = ui_capped.select(
        F.col("user_id"),
        F.col("item_idx").alias("idx_j"),
        F.col("r_ui_sim").alias("w_j"),
    )

    co_pairs = (
        left.join(right, on="user_id", how="inner")
        .filter(F.col("idx_i") < F.col("idx_j"))
        .select(
            F.shiftleft(F.col("idx_i"), 32).bitwiseOR(F.col("idx_j")).alias("pair_key"),
            (F.col("w_i") * F.col("w_j")).alias("prod"),
        )
        .repartition(int(cfg.pair_partitions), "pair_key")
        .groupBy("pair_key")
        .agg(
            F.count("*").alias("co_users"),
            F.sum("prod").alias("dot_product"),
        )
        .filter(F.col("co_users") >= F.lit(int(cfg.min_cooccurrence)))
        .select(
            F.shiftright(F.col("pair_key"), 32).alias("idx_i"),
            F.col("pair_key").bitwiseAND(F.lit(0xFFFFFFFF)).alias("idx_j"),
            "co_users",
            "dot_product",
        )
    )

    meta_i = item_norms.select(
        F.col("item_idx").alias("idx_i"),
        F.col("track_id").alias("track_i"),
        F.col("item_norm").alias("norm_i"),
    )
    meta_j = item_norms.select(
        F.col("item_idx").alias("idx_j"),
        F.col("track_id").alias("track_j"),
        F.col("item_norm").alias("norm_j"),
    )

    raw_pairs = (
        co_pairs.join(meta_i, on="idx_i", how="inner")
        .join(meta_j, on="idx_j", how="inner")
        .withColumn(
            "cosine_raw",
            F.least(
                F.lit(1.0),
                F.col("dot_product")
                / F.greatest(F.col("norm_i") * F.col("norm_j"), F.lit(cfg.cosine_denom_epsilon)),
            ),
        )
        .select("track_i", "track_j", "co_users", "cosine_raw")
    )
    return raw_pairs, item_norms, eligible_cnt


def rank_knn_from_pairs(
    df_raw_pairs: DataFrame,
    config: ItemKnnConfig | None = None,
) -> DataFrame:
    """Áp dụng hệ số co rút beta và trích xuất Top-K láng giềng có hướng từ bảng cặp gốc."""
    cfg = config or ItemKnnConfig()
    scored_pairs = df_raw_pairs.withColumn(
        "similarity",
        F.col("cosine_raw")
        * (
            F.col("co_users").cast("double")
            / (F.col("co_users").cast("double") + F.lit(float(cfg.shrinkage_beta)))
        ),
    )

    directed = scored_pairs.select(
        F.col("track_i").alias("src_track_id"),
        F.col("track_j").alias("dst_track_id"),
        "co_users",
        "cosine_raw",
        "similarity",
    ).unionByName(
        scored_pairs.select(
            F.col("track_j").alias("src_track_id"),
            F.col("track_i").alias("dst_track_id"),
            "co_users",
            "cosine_raw",
            "similarity",
        )
    )

    w_knn = Window.partitionBy("src_track_id").orderBy(
        F.desc("similarity"), F.desc("co_users"), F.asc("dst_track_id")
    )
    return (
        directed.withColumn("neighbor_rank", F.row_number().over(w_knn))
        .filter(F.col("neighbor_rank") <= F.lit(int(cfg.knn_k)))
    )


def fit_item_knn(
    df_ui: DataFrame,
    config: ItemKnnConfig | None = None,
) -> tuple[DataFrame, DataFrame, int]:
    """Huấn luyện trọn gói đồ thị tương đồng bài-bài Top-K bằng PySpark."""
    cfg = config or ItemKnnConfig()
    raw_pairs, item_norms, eligible_cnt = compute_item_cooccurrence(df_ui, cfg)
    df_knn = rank_knn_from_pairs(raw_pairs, cfg)
    return df_knn, item_norms, eligible_cnt


def build_global_popularity(
    df_ui: DataFrame,
    config: ItemKnnConfig | None = None,
) -> DataFrame:
    """Bảng xếp hạng các bài hát phổ biến nhất toàn cục để bù thiếu và xử lý user cold-start."""
    cfg = config or ItemKnnConfig()
    pop = (
        df_ui.groupBy("track_id")
        .agg(
            F.count("*").alias("pop_users"),
            F.sum("play_count").alias("pop_plays"),
            F.sum("r_ui").alias("pop_weight"),
        )
        .orderBy(F.desc("pop_users"), F.desc("pop_weight"), F.asc("track_id"))
        .limit(int(cfg.global_popularity_limit))
    )
    w_pop = Window.partitionBy(F.lit(1)).orderBy(
        F.desc("pop_users"), F.desc("pop_weight"), F.asc("track_id")
    )
    return pop.withColumn("pop_rank", F.row_number().over(w_pop))


def _backfill_shortfall_with_popularity(
    df_primary: DataFrame,
    df_target_users: DataFrame,
    df_global_pop: DataFrame,
    df_user_hist: DataFrame,
    config: ItemKnnConfig,
) -> DataFrame:
    """Chỉ bù GlobalPopularity cho nhóm user chưa đủ top_n gợi ý (shortfall-only optimization)."""
    top_n = int(config.top_n)
    satisfied_users = (
        df_primary.groupBy("user_id")
        .count()
        .filter(F.col("count") >= F.lit(top_n))
        .select("user_id")
    )
    shortfall_users = df_target_users.select("user_id").join(
        satisfied_users, on="user_id", how="left_anti"
    )

    pop_limit = top_n * int(config.popularity_backfill_multiplier)
    pop_candidates = F.broadcast(
        df_global_pop.filter(F.col("pop_rank") <= F.lit(pop_limit)).select("track_id", "pop_rank")
    )
    pop_pool = shortfall_users.crossJoin(pop_candidates).join(
        df_primary.select("user_id", "track_id"),
        on=["user_id", "track_id"],
        how="left_anti",
    )

    shortfall_hist = df_user_hist.join(shortfall_users, on="user_id", how="inner").select(
        "user_id", "track_id"
    )
    if not config.allow_repeat:
        pop_pool = pop_pool.join(shortfall_hist, on=["user_id", "track_id"], how="left_anti")
        pop_with_flag = pop_pool.withColumn("is_repeat", F.lit(False))
    else:
        pop_with_flag = (
            pop_pool.join(
                shortfall_hist.withColumn("_in_hist", F.lit(True)),
                on=["user_id", "track_id"],
                how="left",
            )
            .withColumn("is_repeat", F.coalesce(F.col("_in_hist"), F.lit(False)))
            .drop("_in_hist")
        )

    fallback = pop_with_flag.select(
        "user_id",
        "track_id",
        (F.lit(float(config.popularity_fallback_base_score)) / F.col("pop_rank").cast("double")).alias(
            "final_score"
        ),
        F.lit(0.0).cast("double").alias("neighbor_score"),
        F.lit(0.0).cast("double").alias("repeat_score"),
        "is_repeat",
        F.lit("popularity_fallback").alias("rec_source"),
        F.lit(None).cast("string").alias("reason_track_id"),
        F.lit(1).alias("_tier"),
    )

    combined = df_primary.withColumn("_tier", F.lit(0)).unionByName(fallback)
    w_final = Window.partitionBy("user_id").orderBy(
        F.asc("_tier"), F.desc("final_score"), F.desc("neighbor_score"), F.asc("track_id")
    )
    return (
        combined.withColumn("rank", F.row_number().over(w_final))
        .filter(F.col("rank") <= F.lit(top_n))
        .drop("_tier")
    )


def recommend_item_knn(
    df_ui: DataFrame,
    df_knn: DataFrame,
    df_global_pop: DataFrame,
    df_target_users: DataFrame,
    config: ItemKnnConfig | None = None,
    *,
    use_popularity_backfill: bool = True,
) -> DataFrame:
    """Sinh danh sách gợi ý Top-N cho một tập người dùng đích bằng Item-KNN."""
    cfg = config or ItemKnnConfig()
    user_hist = df_ui.join(df_target_users.select("user_id"), on="user_id", how="inner")

    w_seed = Window.partitionBy("user_id").orderBy(
        F.desc("r_ui"), F.desc("last_listened_at"), F.asc("track_id")
    )
    seeds = (
        user_hist.withColumn("_seed_rn", F.row_number().over(w_seed))
        .filter(F.col("_seed_rn") <= F.lit(int(cfg.max_history_for_scoring)))
        .select(
            "user_id",
            F.col("track_id").alias("src_track_id"),
            "r_ui",
        )
    )

    knn_raw = (
        seeds.join(df_knn, on="src_track_id", how="inner")
        .withColumn("contrib", F.col("r_ui") * F.col("similarity"))
        .groupBy("user_id", F.col("dst_track_id").alias("track_id"))
        .agg(
            F.sum("contrib").alias("raw_knn_score"),
            F.max_by(F.col("src_track_id"), F.col("contrib")).alias("reason_track_id"),
        )
    )

    if not cfg.allow_repeat:
        knn_unseen = knn_raw.join(
            user_hist.select("user_id", "track_id"), on=["user_id", "track_id"], how="left_anti"
        )
        w_u = Window.partitionBy("user_id")
        scored = (
            knn_unseen.withColumn("_max_knn", F.max("raw_knn_score").over(w_u))
            .withColumn(
                "neighbor_score",
                F.col("raw_knn_score") / F.greatest(F.col("_max_knn"), F.lit(cfg.norm_epsilon)),
            )
            .withColumn("repeat_score", F.lit(0.0).cast("double"))
            .withColumn("final_score", F.col("neighbor_score"))
            .withColumn("is_repeat", F.lit(False))
            .withColumn("rec_source", F.lit("item_knn"))
            .select(
                "user_id",
                "track_id",
                "final_score",
                "neighbor_score",
                "repeat_score",
                "is_repeat",
                "rec_source",
                "reason_track_id",
            )
        )
    else:
        w_u = Window.partitionBy("user_id")
        knn_norm = (
            knn_raw.withColumn("_max_knn", F.max("raw_knn_score").over(w_u))
            .withColumn(
                "norm_knn",
                F.col("raw_knn_score") / F.greatest(F.col("_max_knn"), F.lit(cfg.norm_epsilon)),
            )
            .select("user_id", "track_id", "norm_knn", "reason_track_id")
        )
        hist_norm = user_hist.select("user_id", "track_id", "norm_repeat_score")

        gamma = float(cfg.repeat_gamma)
        scored = (
            knn_norm.join(hist_norm, on=["user_id", "track_id"], how="full_outer")
            .withColumn("is_repeat", F.col("norm_repeat_score").isNotNull())
            .withColumn("neighbor_score", F.coalesce(F.col("norm_knn"), F.lit(0.0)))
            .withColumn("repeat_score", F.coalesce(F.col("norm_repeat_score"), F.lit(0.0)))
            .withColumn(
                "final_score",
                F.lit(1.0 - gamma) * F.col("neighbor_score") + F.lit(gamma) * F.col("repeat_score"),
            )
            .filter(F.col("final_score") > F.lit(0.0))
            .withColumn(
                "reason_track_id",
                F.coalesce(F.col("reason_track_id"), F.when(F.col("is_repeat"), F.col("track_id"))),
            )
            .withColumn("rec_source", F.lit("item_knn"))
            .select(
                "user_id",
                "track_id",
                "final_score",
                "neighbor_score",
                "repeat_score",
                "is_repeat",
                "rec_source",
                "reason_track_id",
            )
        )

    w_rank = Window.partitionBy("user_id").orderBy(
        F.desc("final_score"), F.desc("neighbor_score"), F.asc("track_id")
    )
    top_primary = (
        scored.withColumn("rank", F.row_number().over(w_rank))
        .filter(F.col("rank") <= F.lit(int(cfg.top_n)))
        .drop("rank")
    )

    if use_popularity_backfill:
        return _backfill_shortfall_with_popularity(
            top_primary,
            df_target_users,
            df_global_pop,
            user_hist,
            cfg,
        )
    return top_primary.withColumn("rank", F.row_number().over(w_rank))


def format_user_recommendations(
    df_recs: DataFrame,
    df_catalog: DataFrame,
    silver_version: int,
    config: ItemKnnConfig | None = None,
) -> DataFrame:
    """Đính kèm metadata bài hát / lý do gợi ý và ép kiểu chuẩn bảng Gold user_recommendations."""
    cfg = config or ItemKnnConfig()
    decimals = int(cfg.score_round_decimals)
    return (
        df_recs.join(
            df_catalog.select("track_id", "track_name", "artist_id", "artist_name"),
            on="track_id",
            how="left",
        )
        .join(
            df_catalog.select(
                F.col("track_id").alias("reason_track_id"),
                F.col("track_name").alias("reason_track_name"),
            ),
            on="reason_track_id",
            how="left",
        )
        .select(
            "user_id",
            F.col("rank").cast("int").alias("rank"),
            "track_id",
            "track_name",
            "artist_id",
            "artist_name",
            F.round("final_score", decimals).cast("double").alias("final_score"),
            F.round("neighbor_score", decimals).cast("double").alias("neighbor_score"),
            F.round("repeat_score", decimals).cast("double").alias("repeat_score"),
            F.col("is_repeat").cast("boolean").alias("is_repeat"),
            "rec_source",
            "reason_track_id",
            "reason_track_name",
            F.lit(int(silver_version)).cast("long").alias("silver_version"),
        )
    )


def build_item_similar_tracks(
    df_knn: DataFrame,
    df_catalog: DataFrame,
    silver_version: int,
    config: ItemKnnConfig | None = None,
) -> DataFrame:
    """Đóng gói bảng Gold item_similar_tracks (giữ Top-M bài tương tự nhất mỗi bài gốc)."""
    cfg = config or ItemKnnConfig()
    decimals = int(cfg.score_round_decimals)
    return (
        df_knn.filter(F.col("neighbor_rank") <= F.lit(int(cfg.similar_tracks_top_k)))
        .join(
            df_catalog.select(
                F.col("track_id").alias("src_track_id"),
                F.col("track_name"),
                F.col("artist_name"),
            ),
            on="src_track_id",
            how="left",
        )
        .join(
            df_catalog.select(
                F.col("track_id").alias("dst_track_id"),
                F.col("track_name").alias("similar_track_name"),
                F.col("artist_name").alias("similar_artist_name"),
            ),
            on="dst_track_id",
            how="left",
        )
        .select(
            F.col("src_track_id").alias("track_id"),
            F.col("dst_track_id").alias("similar_track_id"),
            F.col("neighbor_rank").cast("int").alias("rank"),
            F.round("similarity", decimals).cast("double").alias("similarity"),
            F.col("co_users").cast("long").alias("co_users"),
            "track_name",
            "artist_name",
            "similar_track_name",
            "similar_artist_name",
            F.lit(int(silver_version)).cast("long").alias("silver_version"),
        )
    )


def write_parquet_nonempty_parts(
    frame: DataFrame,
    output_dir: Path,
    *,
    mode: str = "errorifexists",
    max_records_per_file: int = 100_000,
) -> dict[str, object]:
    """Ghi Parquet nén Snappy và đảm bảo luôn có ít nhất 1 part file kể cả khi bảng có 0 dòng."""
    schema_json = frame.schema.jsonValue()
    target = frame if frame.rdd.getNumPartitions() > 0 else frame.repartition(1)
    (
        target.write.mode(mode)
        .option("compression", "snappy")
        .option("maxRecordsPerFile", int(max_records_per_file))
        .parquet(output_dir.as_uri())
    )
    return schema_json


def write_all_user_recommendations(
    df_ui: DataFrame,
    df_knn: DataFrame,
    df_global_pop: DataFrame,
    df_all_users: DataFrame,
    df_catalog: DataFrame,
    total_users: int,
    silver_version: int,
    output_dir: Path,
    config: ItemKnnConfig | None = None,
) -> dict[str, object]:
    """Chấm điểm và ghi Parquet toàn bộ user theo từng lô cố định để giữ RAM luôn <= 4GB."""
    cfg = config or ItemKnnConfig()
    num_batches = max(1, math.ceil(max(1, int(total_users)) / int(cfg.user_scoring_batch_size)))

    if num_batches == 1:
        recs = recommend_item_knn(df_ui, df_knn, df_global_pop, df_all_users, cfg)
        formatted = format_user_recommendations(recs, df_catalog, silver_version, cfg).orderBy(
            "user_id", "rank"
        )
        return write_parquet_nonempty_parts(
            formatted,
            output_dir,
            mode="errorifexists",
            max_records_per_file=cfg.output_parquet_max_records_per_file,
        )

    bucketed_users = (
        df_all_users.select(
            "user_id",
            F.pmod(F.crc32(F.col("user_id").cast("binary")), F.lit(num_batches))
            .cast("int")
            .alias("_batch_id"),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    schema_json: dict[str, object] | None = None
    try:
        for batch_idx in range(num_batches):
            batch_users = bucketed_users.filter(F.col("_batch_id") == F.lit(batch_idx)).select(
                "user_id"
            )
            recs = recommend_item_knn(df_ui, df_knn, df_global_pop, batch_users, cfg)
            formatted = format_user_recommendations(recs, df_catalog, silver_version, cfg).orderBy(
                "user_id", "rank"
            )
            schema_json = write_parquet_nonempty_parts(
                formatted,
                output_dir,
                mode="errorifexists" if batch_idx == 0 else "append",
                max_records_per_file=cfg.output_parquet_max_records_per_file,
            )
    finally:
        bucketed_users.unpersist(blocking=True)

    assert schema_json is not None
    return schema_json

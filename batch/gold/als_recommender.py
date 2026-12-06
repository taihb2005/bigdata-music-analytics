"""Pipeline gợi ý âm nhạc tầng Gold bằng Spark ALS + bù cold-start thịnh hành."""
from __future__ import annotations

import logging
import math
from pyspark.sql import DataFrame, SparkSession, Window
import pyspark.sql.functions as F

from batch.common.config import AlsConfig

logger = logging.getLogger("batch.gold.als_recommender")

SECONDS_PER_DAY = 86400.0


def derive_silver_table_path(silver_fact_path: str, table_name: str) -> str | None:
    """Suy ra đường dẫn bảng Silver cùng cấp với `fact_listen` (ví dụ `dim_user`, `dim_track`, `dim_artist`)."""
    normalized = str(silver_fact_path).rstrip("/")
    if normalized.endswith("/fact_listen"):
        return normalized[: -len("/fact_listen")] + f"/{table_name}"
    return None


def derive_dim_user_path(silver_fact_path: str) -> str | None:
    """Suy ra đường dẫn bảng `dim_user` cùng cấp với `fact_listen`."""
    return derive_silver_table_path(silver_fact_path, "dim_user")


def inspect_silver_table_source(
    spark: SparkSession,
    silver_fact_path: str,
    table_name: str,
) -> dict[str, object] | None:
    """Kiểm tra phiên bản Delta của một bảng Silver cùng cấp với `fact_listen`."""
    table_path = derive_silver_table_path(silver_fact_path, table_name)
    if not table_path:
        return None
    from delta.tables import DeltaTable
    from .spark import spark_uri

    uri = spark_uri(table_path)
    try:
        if not DeltaTable.isDeltaTable(spark, uri):
            return None
        delta = DeltaTable.forPath(spark, uri)
        return {
            "path": table_path,
            "uri": uri,
            "version": int(delta.history(1).first()["version"]),
            "id": delta.detail().first()["id"],
        }
    except Exception as exc: 
        logger.info("Skipping Silver table %s (%s): %s", table_name, table_path, exc)
        return None


def inspect_dim_user_source(spark: SparkSession, silver_fact_path: str, config: AlsConfig) -> dict[str, object] | None:
    """Kiểm tra phiên bản Delta của `silver/dim_user` nếu cần phủ user cold-start."""
    if not config.include_dim_user_cold_start:
        return None
    return inspect_silver_table_source(spark, silver_fact_path, "dim_user")


def prepare_7d_interactions(
    df_silver: DataFrame,
    config: AlsConfig | None = None,
    *,
    anchor_ts: int | None = None,
    df_dim_track: DataFrame | None = None,
    df_dim_artist: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """Lọc tương tác 7 ngày gần nhất theo tập `dim_track`, tính trọng số xu hướng và trích catalog bài hát."""
    cfg = config or AlsConfig()
    df_valid = (
        df_silver.select(
            F.trim(F.col("user_id")).alias("user_id"),
            F.trim(F.col("track_id")).alias("track_id"),
            F.col("track_name"),
            F.col("artist_id"),
            F.col("artist_name"),
            F.col("listened_at").cast("long").alias("listened_at"),
            F.coalesce(F.col("loved").cast("boolean"), F.lit(False)).alias("loved"),
        )
        .where(
            F.col("user_id").isNotNull()
            & (F.col("user_id") != "")
            & F.col("track_id").isNotNull()
            & (F.col("track_id") != "")
            & F.col("listened_at").isNotNull()
            & (F.col("listened_at") > 0)
        )
    )

    df_dim_track_clean = None
    if df_dim_track is not None:
        df_dim_track_clean = (
            df_dim_track.select(
                F.trim(F.col("track_id")).alias("track_id"),
                F.col("track_name"),
                F.col("artist_id"),
            )
            .where(F.col("track_id").isNotNull() & (F.col("track_id") != ""))
            .dropDuplicates(["track_id"])
        )
        # Chỉ giữ các lượt nghe có track_id thuộc tập dim_track
        df_valid = df_valid.join(
            df_dim_track_clean.select("track_id"),
            on="track_id",
            how="left_semi",
        )

    # anchor_ts = max(listened_at)
    if anchor_ts is None:
        bounds = df_valid.agg(F.max("listened_at").alias("max_ts")).first()
        resolved_anchor = int(bounds["max_ts"]) if bounds and bounds["max_ts"] is not None else 0
    else:
        resolved_anchor = int(anchor_ts)

    # Cửa sổ thời gian tính toán = [max(0, anchor_ts - 7(ngày)*86400), anchor_ts]
    window_start = max(0, resolved_anchor - int(cfg.lookback_days) * int(SECONDS_PER_DAY))
    df_7d = df_valid.where(
        (F.col("listened_at") >= F.lit(window_start))
        & (F.col("listened_at") <= F.lit(resolved_anchor))
    )

    decay_lambda = math.log(2.0) / (float(cfg.half_life_days) * SECONDS_PER_DAY)
    age_seconds = F.greatest(F.lit(0.0), (F.lit(float(resolved_anchor)) - F.col("listened_at").cast("double")))
    love_mult = F.when(F.col("loved"), F.lit(1.0 + float(cfg.alpha_love))).otherwise(F.lit(1.0))
    event_weight = love_mult * F.exp(-F.lit(decay_lambda) * age_seconds)

    df_interactions = (
        df_7d.withColumn("event_weight", event_weight)
        .groupBy("user_id", "track_id")
        .agg(
            F.log1p(F.sum("event_weight")).cast("float").alias("rating"),
            F.count("*").cast("long").alias("play_count"),
            F.max("listened_at").cast("long").alias("last_listened_at"),
        )
    )

    if df_dim_track_clean is not None:
        if df_dim_artist is not None:
            df_artist_names = (
                df_dim_artist.select(
                    F.trim(F.col("artist_id")).alias("artist_id"),
                    F.col("artist_name"),
                )
                .where(F.col("artist_id").isNotNull() & (F.col("artist_id") != ""))
                .dropDuplicates(["artist_id"])
            )
            df_catalog = df_dim_track_clean.join(df_artist_names, on="artist_id", how="left")
        else:
            artist_win = Window.partitionBy("artist_id").orderBy(F.col("listened_at").desc())
            df_fact_artists = (
                df_valid.where(F.col("artist_id").isNotNull() & F.col("artist_name").isNotNull())
                .withColumn("_rn", F.row_number().over(artist_win))
                .where(F.col("_rn") == 1)
                .select("artist_id", "artist_name")
            )
            df_catalog = df_dim_track_clean.join(df_fact_artists, on="artist_id", how="left")
    else:
        # Fallback: trích catalog từ fact_listen nếu chưa có dim_track
        catalog_window = Window.partitionBy("track_id").orderBy(F.col("listened_at").desc(), F.col("track_name").asc())
        df_catalog = (
            df_valid.withColumn("_rn", F.row_number().over(catalog_window))
            .where(F.col("_rn") == 1)
            .select("track_id", "track_name", "artist_id", "artist_name")
        )

    stats = {
        "window_start_ts": window_start,
        "window_end_ts": resolved_anchor,
    }
    return df_interactions, df_catalog, stats


def build_trending_7d(df_interactions: DataFrame, config: AlsConfig | None = None) -> DataFrame:
    """Xếp hạng bài hát thịnh hành trong 7 ngày qua để dùng cho cold-start & bù thiếu."""
    cfg = config or AlsConfig()
    df_agg = df_interactions.groupBy("track_id").agg(
        F.sum("rating").cast("double").alias("trend_weight"),
        F.countDistinct("user_id").cast("long").alias("unique_users"),
        F.sum("play_count").cast("long").alias("total_plays"),
    )
    trend_win = Window.orderBy(
        F.col("trend_weight").desc(),
        F.col("unique_users").desc(),
        F.col("track_id").asc(),
    )
    return (
        df_agg.withColumn("trending_rank", F.row_number().over(trend_win))
        .where(F.col("trending_rank") <= F.lit(int(cfg.trending_limit)))
        .withColumn("fallback_score", (F.lit(1e-4) / F.col("trending_rank").cast("double")))
        .select("track_id", "trending_rank", "trend_weight", "unique_users", "fallback_score")
    )


def resolve_all_users(
    spark: SparkSession,
    silver_fact_path: str,
    df_interactions: DataFrame,
    config: AlsConfig | None = None,
    dim_user_info: dict[str, object] | None = None,
) -> DataFrame:
    """Hợp nhất user hoạt động 7 ngày với danh sách toàn bộ user từ `silver/dim_user`."""
    cfg = config or AlsConfig()
    active_users = df_interactions.select("user_id").distinct()
    if not cfg.include_dim_user_cold_start or not dim_user_info:
        return active_users

    df_dim = (
        spark.read.format("delta")
        .option("versionAsOf", int(dim_user_info["version"]))
        .load(str(dim_user_info["uri"]))
        .select(F.trim(F.col("user_id")).alias("user_id"))
        .where(F.col("user_id").isNotNull() & (F.col("user_id") != ""))
        .distinct()
    )
    return active_users.union(df_dim).distinct()


def fit_and_recommend_als(df_interactions: DataFrame, config: AlsConfig | None = None) -> DataFrame:
    """Huấn luyện Spark MLlib ALS (implicitPrefs=True) và sinh tối đa Top-N gợi ý mỗi user."""
    from pyspark.ml.recommendation import ALS

    cfg = config or AlsConfig()
    spark = df_interactions.sparkSession

    if df_interactions.limit(1).count() == 0:
        return spark.createDataFrame([], "user_id string, track_id string, als_score double")

    user_map = (
        df_interactions.select("user_id")
        .distinct()
        .withColumn("user_idx", F.row_number().over(Window.orderBy("user_id")).cast("int"))
    )
    item_map = (
        df_interactions.select("track_id")
        .distinct()
        .withColumn("item_idx", F.row_number().over(Window.orderBy("track_id")).cast("int"))
    )

    df_indexed = (
        df_interactions.join(user_map, on="user_id", how="inner")
        .join(item_map, on="track_id", how="inner")
        .select("user_idx", "item_idx", "rating")
    )

    als = ALS(
        userCol="user_idx",
        itemCol="item_idx",
        ratingCol="rating",
        implicitPrefs=True,
        nonnegative=True,
        rank=int(cfg.rank),
        maxIter=int(cfg.max_iter),
        regParam=float(cfg.reg_param),
        alpha=float(cfg.alpha),
        numUserBlocks=int(cfg.num_blocks),
        numItemBlocks=int(cfg.num_blocks),
        coldStartStrategy="drop",
        seed=42,
    )
    model = als.fit(df_indexed)
    raw_recs = model.recommendForAllUsers(int(cfg.top_n))

    exploded = raw_recs.select(
        F.col("user_idx"),
        F.explode("recommendations").alias("rec"),
    ).select(
        F.col("user_idx"),
        F.col("rec.item_idx").cast("int").alias("item_idx"),
        F.col("rec.rating").cast("double").alias("als_score"),
    )

    return (
        exploded.join(user_map, on="user_idx", how="inner")
        .join(item_map, on="item_idx", how="inner")
        .select("user_id", "track_id", "als_score")
    )


def build_top_n_recommendations(
    df_all_users: DataFrame,
    df_als_recs: DataFrame,
    df_trending: DataFrame,
    df_catalog: DataFrame,
    *,
    silver_version: int,
    run_id: str,
    run_date: str,
    window_start_ts: int,
    window_end_ts: int,
    generated_at_utc: str,
    config: AlsConfig | None = None,
) -> DataFrame:
    """Kết hợp gợi ý ALS và bài hát thịnh hành 7 ngày + cold start để luôn đủ Top-20 cho mỗi user."""
    cfg = config or AlsConfig()
    top_n = int(cfg.top_n)
    decimals = int(cfg.score_round_decimals)

    df_als_tagged = (
        df_als_recs.withColumn("rec_source", F.lit("als_7d"))
        .withColumn("priority", F.lit(1))
        .withColumn("score", F.col("als_score").cast("double"))
    )

    df_fallback_candidates = (
        df_all_users.crossJoin(F.broadcast(df_trending))
        .join(
            df_als_recs.select("user_id", "track_id"),
            on=["user_id", "track_id"],
            how="left_anti",
        )
        .select(
            "user_id",
            "track_id",
            F.lit("trending_7d_fallback").alias("rec_source"),
            F.lit(2).alias("priority"),
            F.col("fallback_score").cast("double").alias("score"),
        )
    )

    df_combined = df_als_tagged.select("user_id", "track_id", "rec_source", "priority", "score").unionByName(
        df_fallback_candidates
    )

    rank_win = Window.partitionBy("user_id").orderBy(
        F.col("priority").asc(),
        F.col("score").desc(),
        F.col("track_id").asc(),
    )

    return (
        df_combined.withColumn("rank", F.row_number().over(rank_win))
        .where(F.col("rank") <= F.lit(top_n))
        .join(
            df_catalog.select("track_id", "track_name", "artist_id", "artist_name"),
            on="track_id",
            how="left",
        )
        .select(
            "user_id",
            F.col("rank").cast("int").alias("rank"),
            "track_id",
            "track_name",
            "artist_id",
            "artist_name",
            F.round("score", decimals).cast("double").alias("score"),
            "rec_source",
            F.lit(run_id).alias("run_id"),
            F.lit(run_date).alias("run_date"),
            F.lit(int(window_start_ts)).cast("long").alias("window_start_ts"),
            F.lit(int(window_end_ts)).cast("long").alias("window_end_ts"),
            F.lit(int(silver_version)).cast("long").alias("silver_version"),
            F.lit(generated_at_utc).alias("generated_at_utc"),
        )
    )

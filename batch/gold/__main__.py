"""One-shot refresh for Gold analytics and Spark ALS recommendations (scheduled via Airflow)."""
from __future__ import annotations

import argparse
import logging

from common.env import load_env as load_dotenv

from batch.common.config import AlsConfig
from .als_job import purge_legacy_knn_tables, refresh_als_recommendations
from .catalog import Settings
from .job import refresh as refresh_analytics
from .parquet import GoldStore


class SharedSparkHolder:
    """Khởi tạo lười và tái sử dụng đúng 1 SparkSession cho cả analytics và Spark ALS."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._spark = None

    def get(self):
        if self._spark is None:
            from .spark import session

            s = self.settings
            self._spark = session(
                "music-batch-gold",
                endpoint=s.endpoint,
                access=s.access,
                secret=s.secret,
                secure=s.secure,
            )
        return self._spark

    def close(self) -> None:
        from .spark import stop_all_sessions

        spark_ref = self._spark
        self._spark = None
        if spark_ref is not None:
            stop_all_sessions(spark_ref, shutdown_jvm=True)


def _run_als_refresh(als_settings: Settings, spark, config: AlsConfig | None, *, force: bool = False):
    return refresh_als_recommendations(als_settings, spark=spark, config=config, force=force)


def run_once(
    target: str,
    analytics_store: GoldStore | None,
    als_settings: Settings | None,
    spark_holder: SharedSparkHolder,
    als_cfg: AlsConfig | None,
    *,
    force: bool = False,
) -> dict[str, object]:
    from .spark import engine

    results: dict[str, object] = {}
    if target in ("all", "analytics") and analytics_store is not None:
        try:
            spark = spark_holder.get() if engine() == "spark" else None
            results["analytics"] = refresh_analytics(analytics_store, spark=spark)
        finally:
            if target == "all":
                # Đóng hoàn toàn SparkSession/JVM của job analytics trước khi chạy ALS
                spark_holder.close()

    if target in ("all", "als") and als_settings is not None:
        try:
            results["recommendations"] = _run_als_refresh(
                als_settings,
                spark=spark_holder.get(),
                config=als_cfg,
                force=force,
            )
        finally:
            spark_holder.close()
    return results


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run", "purge-knn"))
    parser.add_argument(
        "--target",
        choices=("all", "analytics", "als"),
        default="all",
        help="Chọn chạy cả hai luồng (all), chỉ thống kê (analytics), hoặc chỉ gợi ý Spark ALS (als).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ép chạy lại Spark ALS kể cả khi snapshot Silver chưa đổi (dùng cho lệnh run).",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command == "purge-knn":
        summary = purge_legacy_knn_tables(Settings.for_als_recommendations())
        logging.info("Purged legacy Item-KNN Gold tables: %s", summary)
        return

    base_settings = Settings.from_env()
    analytics_store = GoldStore(base_settings) if args.target in ("all", "analytics") else None
    als_settings = Settings.for_als_recommendations() if args.target in ("all", "als") else None
    als_cfg = AlsConfig.from_env() if args.target in ("all", "als") else None

    spark_holder = SharedSparkHolder(base_settings)
    try:
        result = run_once(
            args.target,
            analytics_store,
            als_settings,
            spark_holder,
            als_cfg,
            force=args.force,
        )
        logging.info("%s", result["analytics"] if args.target == "analytics" else result)
    finally:
        spark_holder.close()


if __name__ == "__main__":
    main()

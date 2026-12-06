"""One-shot refresh or scheduled service for Gold analytics and daily 00:45 UTC+7 Spark ALS."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import logging
import os
import signal
from threading import Event

from common.env import load_env as load_dotenv

from batch.common.config import (
    ALS_UTC_OFFSET_HOURS,
    GOLD_POLL_INTERVAL_SECONDS,
    AlsConfig,
    AlsScheduleConfig,
)
from .als_job import (
    _read_existing_als_marker,
    purge_legacy_knn_tables,
    refresh_als_recommendations,
    resolve_als_delta_path,
)
from .catalog import Settings
from .job import refresh as refresh_analytics
from .parquet import GoldStore

RETRY_BACKOFF_SECONDS = 300
MAX_SLEEP_SLICE_SECONDS = 60.0


def daily_slot_utc(now_utc: datetime, hour_utc: int, minute_utc: int) -> datetime:
    """Trả về mốc giờ:phút cố định trong ngày UTC tương ứng với now_utc."""
    utc_now = now_utc.astimezone(timezone.utc)
    return utc_now.replace(hour=hour_utc, minute=minute_utc, second=0, microsecond=0)


def next_daily_run_utc(now_utc: datetime, hour_utc: int, minute_utc: int) -> datetime:
    """Tính mốc chạy hàng ngày tiếp theo theo UTC (mặc định 17:45 UTC = 00:45 UTC+7)."""
    utc_now = now_utc.astimezone(timezone.utc)
    slot = daily_slot_utc(utc_now, hour_utc, minute_utc)
    if utc_now < slot:
        return slot
    return slot + timedelta(days=1)


def _parse_completed_at(marker: dict[str, object]) -> datetime | None:
    raw = marker.get("completed_at_utc")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def should_run_als_on_startup(
    latest_marker: dict[str, object] | None,
    schedule_cfg: AlsScheduleConfig,
    now_utc: datetime,
) -> tuple[bool, str]:
    """Quyết định có cần chạy Spark ALS ngay lúc khởi động worker hay chờ tới 00:45 UTC+7 kế tiếp."""
    if latest_marker is None:
        if schedule_cfg.bootstrap_if_empty:
            return True, "bootstrap_empty_gold_als"
        return False, "waiting_for_schedule"

    if schedule_cfg.mode == "daily" and schedule_cfg.catchup_missed_daily:
        today_slot = daily_slot_utc(
            now_utc, schedule_cfg.daily_hour_utc, schedule_cfg.daily_minute_utc
        )
        completed_at = _parse_completed_at(latest_marker)
        if now_utc.astimezone(timezone.utc) >= today_slot and (
            completed_at is None or completed_at < today_slot
        ):
            return True, "catchup_missed_daily_slot"

    if schedule_cfg.mode == "interval":
        completed_at = _parse_completed_at(latest_marker)
        if completed_at is None:
            return True, "missing_completed_timestamp"
        if (now_utc.astimezone(timezone.utc) - completed_at).total_seconds() >= schedule_cfg.interval_seconds:
            return True, "interval_elapsed"

    return False, "waiting_for_schedule"


def next_als_deadline_after_success(
    now_utc: datetime,
    scheduled_due_utc: datetime,
    schedule_cfg: AlsScheduleConfig,
) -> datetime:
    """Tính mốc chạy tiếp theo sau khi một lượt Spark ALS hoàn tất thành công."""
    anchor = max(now_utc.astimezone(timezone.utc), scheduled_due_utc.astimezone(timezone.utc))
    if schedule_cfg.mode == "daily":
        return next_daily_run_utc(
            anchor + timedelta(seconds=1),
            schedule_cfg.daily_hour_utc,
            schedule_cfg.daily_minute_utc,
        )
    return now_utc.astimezone(timezone.utc) + timedelta(seconds=schedule_cfg.interval_seconds)


class SharedSparkHolder:
    """Khởi tạo lười và tái sử dụng đúng 1 SparkSession (<= 4GB) cho cả analytics và Spark ALS."""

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
        if self._spark is not None:
            try:
                self._spark.stop()
            finally:
                self._spark = None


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
        spark = spark_holder.get() if engine() == "spark" else None
        results["analytics"] = refresh_analytics(analytics_store, spark=spark)

    if target in ("all", "als") and als_settings is not None:
        results["recommendations"] = _run_als_refresh(
            als_settings,
            spark=spark_holder.get(),
            config=als_cfg,
            force=force,
        )
    return results


def watch_loop(
    *,
    target: str,
    analytics_store: GoldStore | None,
    als_settings: Settings | None,
    spark_holder: SharedSparkHolder,
    analytics_interval: int,
    als_cfg: AlsConfig | None,
    schedule_cfg: AlsScheduleConfig | None,
    stop: Event,
    clock=lambda: datetime.now(timezone.utc),
) -> None:
    from .spark import engine

    now = clock()
    next_analytics: datetime | None = now if target in ("all", "analytics") else None
    next_als: datetime | None = None

    if target in ("all", "als") and als_settings is not None and als_cfg is not None and schedule_cfg is not None:
        try:
            delta_uri = resolve_als_delta_path(als_settings)
            latest_marker = _read_existing_als_marker(spark_holder.get(), delta_uri)
        except Exception:
            logging.exception("Could not inspect latest Gold ALS Delta table on startup")
            latest_marker = None
        run_now, reason = should_run_als_on_startup(latest_marker, schedule_cfg, now)
        if run_now:
            next_als = now
            logging.info("Scheduling immediate Spark ALS run on startup (reason=%s)", reason)
        elif schedule_cfg.mode == "daily":
            next_als = next_daily_run_utc(
                now, schedule_cfg.daily_hour_utc, schedule_cfg.daily_minute_utc
            )
            local_hour = (schedule_cfg.daily_hour_utc + ALS_UTC_OFFSET_HOURS) % 24
            logging.info(
                "Spark ALS scheduled daily at %02d:%02d UTC+7 (%02d:%02d UTC); next run at %s",
                local_hour,
                schedule_cfg.daily_minute_utc,
                schedule_cfg.daily_hour_utc,
                schedule_cfg.daily_minute_utc,
                next_als.isoformat(),
            )
        else:
            next_als = now + timedelta(seconds=schedule_cfg.interval_seconds)
            logging.info(
                "Spark ALS scheduled by interval (%ds); next run at %s",
                schedule_cfg.interval_seconds,
                next_als.isoformat(),
            )

    while not stop.is_set():
        now = clock()

        if next_analytics is not None and now >= next_analytics and analytics_store is not None:
            try:
                spark = spark_holder.get() if engine() == "spark" else None
                logging.info("Gold analytics: %s", refresh_analytics(analytics_store, spark=spark))
            except Exception:
                logging.exception("Gold analytics refresh failed; retry in %d seconds", analytics_interval)
            next_analytics = clock() + timedelta(seconds=analytics_interval)

        if stop.is_set():
            break

        if (
            next_als is not None
            and now >= next_als
            and als_settings is not None
            and als_cfg is not None
            and schedule_cfg is not None
        ):
            due_slot = next_als
            try:
                summary = _run_als_refresh(
                    als_settings,
                    spark=spark_holder.get(),
                    config=als_cfg,
                )
                logging.info("Gold Spark ALS: %s", summary)
                next_als = next_als_deadline_after_success(clock(), due_slot, schedule_cfg)
                logging.info("Next Gold Spark ALS run scheduled at %s", next_als.isoformat())
            except Exception:
                retry_delay = min(RETRY_BACKOFF_SECONDS, max(1, schedule_cfg.interval_seconds))
                next_als = clock() + timedelta(seconds=retry_delay)
                logging.exception("Gold Spark ALS refresh failed; retry in %d seconds", retry_delay)

        if stop.is_set():
            break

        deadlines = [d for d in (next_analytics, next_als) if d is not None]
        if not deadlines:
            break
        remaining = max(0.0, (min(deadlines) - clock()).total_seconds())
        stop.wait(min(remaining, MAX_SLEEP_SLICE_SECONDS))


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run", "watch", "purge-knn"))
    parser.add_argument(
        "--target",
        choices=("all", "analytics", "als"),
        default=os.getenv("GOLD_TARGET", "all").strip().lower() or "all",
        help="Chọn chạy cả hai luồng (all), chỉ thống kê (analytics), hoặc chỉ gợi ý Spark ALS (als).",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.getenv("GOLD_INTERVAL_SECONDS", str(GOLD_POLL_INTERVAL_SECONDS))),
        help="Chu kỳ kiểm tra luồng thống kê batch_analysis (giây).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ép chạy lại Spark ALS kể cả khi snapshot Silver chưa đổi (dùng cho lệnh run).",
    )
    args = parser.parse_args(argv)
    if args.interval < 1:
        parser.error("interval must be positive")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command == "purge-knn":
        summary = purge_legacy_knn_tables(Settings.for_als_recommendations())
        logging.info("Purged legacy Item-KNN Gold tables: %s", summary)
        return

    base_settings = Settings.from_env()
    analytics_store = GoldStore(base_settings) if args.target in ("all", "analytics") else None
    als_settings = Settings.for_als_recommendations() if args.target in ("all", "als") else None
    als_cfg = AlsConfig.from_env() if args.target in ("all", "als") else None
    schedule_cfg = AlsScheduleConfig.from_env() if args.target in ("all", "als") else None

    spark_holder = SharedSparkHolder(base_settings)
    try:
        if args.command == "run":
            result = run_once(
                args.target,
                analytics_store,
                als_settings,
                spark_holder,
                als_cfg,
                force=args.force,
            )
            logging.info("%s", result["analytics"] if args.target == "analytics" else result)
            return

        stop = Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())

        watch_loop(
            target=args.target,
            analytics_store=analytics_store,
            als_settings=als_settings,
            spark_holder=spark_holder,
            analytics_interval=args.interval,
            als_cfg=als_cfg,
            schedule_cfg=schedule_cfg,
            stop=stop,
        )
    finally:
        spark_holder.close()


if __name__ == "__main__":
    main()

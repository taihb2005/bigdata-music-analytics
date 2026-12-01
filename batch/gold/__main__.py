"""One-shot refresh or scheduled service for Gold analytics and daily 00:45 UTC Item-KNN."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import logging
import os
import signal
from threading import Event

from common.env import load_env as load_dotenv

from .catalog import Settings
from .job import refresh as refresh_analytics
from .knn_constants import (
    GOLD_POLL_INTERVAL_SECONDS,
    ItemKnnConfig,
    KnnScheduleConfig,
)
from .parquet import GoldStore

RETRY_BACKOFF_SECONDS = 300
MAX_SLEEP_SLICE_SECONDS = 60.0


def daily_slot_utc(now_utc: datetime, hour_utc: int, minute_utc: int) -> datetime:
    """Trả về mốc giờ:phút cố định trong ngày UTC tương ứng với now_utc."""
    utc_now = now_utc.astimezone(timezone.utc)
    return utc_now.replace(hour=hour_utc, minute=minute_utc, second=0, microsecond=0)


def next_daily_run_utc(now_utc: datetime, hour_utc: int, minute_utc: int) -> datetime:
    """Tính mốc chạy hàng ngày tiếp theo theo UTC (mặc định 00:45 UTC)."""
    utc_now = now_utc.astimezone(timezone.utc)
    slot = daily_slot_utc(utc_now, hour_utc, minute_utc)
    if utc_now < slot:
        return slot
    return slot + timedelta(days=1)


def _parse_manifest_completed_at(manifest: dict[str, object]) -> datetime | None:
    raw = manifest.get("completed_at_utc")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def should_run_knn_on_startup(
    latest_manifest: dict[str, object] | None,
    current_hyperparams: dict[str, object],
    schedule_cfg: KnnScheduleConfig,
    now_utc: datetime,
) -> tuple[bool, str]:
    """Quyết định có cần chạy Item-KNN ngay lúc khởi động worker hay chờ tới 00:45 UTC kế tiếp."""
    if latest_manifest is None:
        if schedule_cfg.bootstrap_if_empty:
            return True, "bootstrap_empty_gold"
        return False, "waiting_for_schedule"

    if latest_manifest.get("hyperparameters") != current_hyperparams:
        return True, "hyperparameters_changed"

    if schedule_cfg.mode == "daily" and schedule_cfg.catchup_missed_daily:
        today_slot = daily_slot_utc(
            now_utc, schedule_cfg.daily_hour_utc, schedule_cfg.daily_minute_utc
        )
        completed_at = _parse_manifest_completed_at(latest_manifest)
        if now_utc.astimezone(timezone.utc) >= today_slot and (
            completed_at is None or completed_at < today_slot
        ):
            return True, "catchup_missed_daily_slot"

    if schedule_cfg.mode == "interval":
        completed_at = _parse_manifest_completed_at(latest_manifest)
        if completed_at is None:
            return True, "missing_completed_timestamp"
        if (now_utc.astimezone(timezone.utc) - completed_at).total_seconds() >= schedule_cfg.interval_seconds:
            return True, "interval_elapsed"

    return False, "waiting_for_schedule"


def next_knn_deadline_after_success(
    now_utc: datetime,
    scheduled_due_utc: datetime,
    schedule_cfg: KnnScheduleConfig,
) -> datetime:
    """Tính mốc chạy tiếp theo sau khi một lượt Item-KNN hoàn tất thành công."""
    anchor = max(now_utc.astimezone(timezone.utc), scheduled_due_utc.astimezone(timezone.utc))
    if schedule_cfg.mode == "daily":
        return next_daily_run_utc(
            anchor + timedelta(seconds=1),
            schedule_cfg.daily_hour_utc,
            schedule_cfg.daily_minute_utc,
        )
    return now_utc.astimezone(timezone.utc) + timedelta(seconds=schedule_cfg.interval_seconds)


class SharedSparkHolder:
    """Khởi tạo lười và tái sử dụng đúng 1 SparkSession (<= 4GB) cho cả analytics và Item-KNN."""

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


def _run_knn_refresh(rec_store, spark, config, *, force: bool = False):
    from .knn_job import refresh_recommendations

    return refresh_recommendations(rec_store, spark=spark, config=config, force=force)


def run_once(
    target: str,
    analytics_store: GoldStore | None,
    rec_store: GoldStore | None,
    spark_holder: SharedSparkHolder,
    knn_cfg: ItemKnnConfig | None,
    *,
    force: bool = False,
) -> dict[str, object]:
    from .spark import engine

    results: dict[str, object] = {}
    if target in ("all", "analytics") and analytics_store is not None:
        spark = spark_holder.get() if engine() == "spark" else None
        results["analytics"] = refresh_analytics(analytics_store, spark=spark)

    if target in ("all", "knn") and rec_store is not None:
        results["recommendations"] = _run_knn_refresh(
            rec_store,
            spark=spark_holder.get(),
            config=knn_cfg,
            force=force,
        )
    return results


def watch_loop(
    *,
    target: str,
    analytics_store: GoldStore | None,
    rec_store: GoldStore | None,
    spark_holder: SharedSparkHolder,
    analytics_interval: int,
    knn_cfg: ItemKnnConfig | None,
    schedule_cfg: KnnScheduleConfig | None,
    stop: Event,
    clock=lambda: datetime.now(timezone.utc),
) -> None:
    from .spark import engine

    now = clock()
    next_analytics: datetime | None = now if target in ("all", "analytics") else None
    next_knn: datetime | None = None

    if target in ("all", "knn") and rec_store is not None and knn_cfg is not None and schedule_cfg is not None:
        try:
            latest_rec = rec_store.latest()
        except Exception:
            logging.exception("Could not inspect latest Gold recommendations manifest on startup")
            latest_rec = None
        run_now, reason = should_run_knn_on_startup(
            latest_rec, knn_cfg.to_manifest_dict(), schedule_cfg, now
        )
        if run_now:
            next_knn = now
            logging.info("Scheduling immediate Item-KNN run on startup (reason=%s)", reason)
        elif schedule_cfg.mode == "daily":
            next_knn = next_daily_run_utc(
                now, schedule_cfg.daily_hour_utc, schedule_cfg.daily_minute_utc
            )
            logging.info("Item-KNN scheduled daily at %02d:%02d UTC; next run at %s",
                         schedule_cfg.daily_hour_utc, schedule_cfg.daily_minute_utc, next_knn.isoformat())
        else:
            next_knn = now + timedelta(seconds=schedule_cfg.interval_seconds)
            logging.info("Item-KNN scheduled by interval (%ds); next run at %s",
                         schedule_cfg.interval_seconds, next_knn.isoformat())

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
            next_knn is not None
            and now >= next_knn
            and rec_store is not None
            and knn_cfg is not None
            and schedule_cfg is not None
        ):
            due_slot = next_knn
            try:
                summary = _run_knn_refresh(
                    rec_store,
                    spark=spark_holder.get(),
                    config=knn_cfg,
                )
                logging.info("Gold Item-KNN: %s", summary)
                next_knn = next_knn_deadline_after_success(clock(), due_slot, schedule_cfg)
                logging.info("Next Gold Item-KNN run scheduled at %s", next_knn.isoformat())
            except Exception:
                retry_delay = min(RETRY_BACKOFF_SECONDS, max(1, schedule_cfg.interval_seconds))
                next_knn = clock() + timedelta(seconds=retry_delay)
                logging.exception("Gold Item-KNN refresh failed; retry in %d seconds", retry_delay)

        if stop.is_set():
            break

        deadlines = [d for d in (next_analytics, next_knn) if d is not None]
        if not deadlines:
            break
        remaining = max(0.0, (min(deadlines) - clock()).total_seconds())
        stop.wait(min(remaining, MAX_SLEEP_SLICE_SECONDS))


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run", "watch"))
    parser.add_argument(
        "--target",
        choices=("all", "analytics", "knn"),
        default=os.getenv("GOLD_TARGET", "all").strip().lower() or "all",
        help="Chọn chạy cả hai luồng (all), chỉ thống kê (analytics), hoặc chỉ gợi ý Item-KNN (knn).",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.getenv("GOLD_INTERVAL_SECONDS", str(GOLD_POLL_INTERVAL_SECONDS))),
        help="Chu kỳ kiểm tra luồng thống kê batch_analysis (giây).",
    )
    parser.add_argument(
        "--knn-daily-at",
        default=None,
        help="Giờ chạy cố định hàng ngày theo UTC của Item-KNN dạng HH:MM (mặc định 00:45).",
    )
    parser.add_argument(
        "--knn-interval",
        type=int,
        default=None,
        help="Ghi đè sang chế độ lặp theo chu kỳ giây cho Item-KNN.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ép chạy lại Item-KNN kể cả khi snapshot Silver chưa đổi (dùng cho lệnh run).",
    )
    args = parser.parse_args(argv)
    if args.interval < 1:
        parser.error("interval must be positive")
    if args.knn_interval is not None and args.knn_interval < 1:
        parser.error("knn-interval must be positive")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    base_settings = Settings.from_env()
    analytics_store = GoldStore(base_settings) if args.target in ("all", "analytics") else None
    rec_store = (
        GoldStore.for_recommendations(Settings.for_recommendations())
        if args.target in ("all", "knn")
        else None
    )
    knn_cfg = ItemKnnConfig.from_env() if args.target in ("all", "knn") else None
    schedule_cfg = (
        KnnScheduleConfig.from_env(daily_at=args.knn_daily_at, interval_seconds=args.knn_interval)
        if args.target in ("all", "knn")
        else None
    )

    spark_holder = SharedSparkHolder(base_settings)
    try:
        if args.command == "run":
            result = run_once(
                args.target,
                analytics_store,
                rec_store,
                spark_holder,
                knn_cfg,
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
            rec_store=rec_store,
            spark_holder=spark_holder,
            analytics_interval=args.interval,
            knn_cfg=knn_cfg,
            schedule_cfg=schedule_cfg,
            stop=stop,
        )
    finally:
        spark_holder.close()


if __name__ == "__main__":
    main()

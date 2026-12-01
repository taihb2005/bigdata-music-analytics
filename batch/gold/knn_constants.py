"""Tập trung toàn bộ hằng số cấu hình cho luồng gợi ý Item-KNN và giới hạn Spark 4GB ở tầng Gold.

Mọi siêu tham số của mô hình, ngưỡng cắt tỉa đồ thị, cấu hình chia lô người dùng,
lịch chạy tự động hàng ngày (00:45 UTC) và ngân sách bộ nhớ Spark <= 4GB đều được
khai báo tại đây để dễ dàng điều chỉnh tại một nơi duy nhất trong tương lai.
Module này không phụ thuộc PySpark để cả worker lẫn HTTP API nhẹ đều đọc trực tiếp được.
"""
from __future__ import annotations

from dataclasses import dataclass
import os


# ==============================================================================
# 1. NGÂN SÁCH BỘ NHỚ CONTAINER & SPARK RUNTIME (GIỚI HẠN CHẶT TRONG 4GB RAM)
# ==============================================================================
GOLD_CONTAINER_MEMORY_LIMIT = "4g"
SPARK_MASTER_DEFAULT = "local[2]"
SPARK_DRIVER_MEMORY = "2200m"
SPARK_DRIVER_MAX_RESULT_SIZE = "256m"
SPARK_JVM_EXTRA_OPTIONS = (
    "-XX:+UseG1GC "
    "-XX:MaxGCPauseMillis=200 "
    "-XX:MaxDirectMemorySize=384m "
    "-XX:MaxMetaspaceSize=256m "
    "-XX:ReservedCodeCacheSize=128m"
)
SPARK_MEMORY_FRACTION = 0.60
SPARK_MEMORY_STORAGE_FRACTION = 0.30
SPARK_ANALYTICS_SHUFFLE_PARTITIONS = 4
SPARK_KNN_SHUFFLE_PARTITIONS = 16
SPARK_BROADCAST_THRESHOLD = "2m"
SPARK_DELTA_SNAPSHOT_PARTITIONS = 4

S3A_CONNECTION_MAX = 32
S3A_THREADS_MAX = 16
S3A_READAHEAD_RANGE = "2M"
S3A_FAST_UPLOAD_BUFFER = "disk"


# ==============================================================================
# 2. HẰNG SỐ LÀM SẠCH TƯƠNG TÁC & TRỌNG SỐ PHẢN HỒI NGẦM ĐỊNH (IMPLICIT FEEDBACK)
# ==============================================================================
MIN_VALID_LISTENED_AT = 1
MAX_VALID_LISTENED_AT = 253402300799  # 9999-12-31T23:59:59Z
ALPHA_LOVE = 0.50                     # Hệ số thưởng khi user đánh dấu yêu thích (loved = True)
HALF_LIFE_DAYS = 7.0                  # Chu kỳ bán rã trọng số theo thời gian (ngày)
NORM_EPSILON = 1e-9
COSINE_DENOM_EPSILON = 1e-12


# ==============================================================================
# 3. HẰNG SỐ CẮT TỈA & HUẤN LUYỆN ĐỒ THỊ TƯƠNG ĐỒNG ITEM-KNN
# ==============================================================================
MIN_USERS_PER_ITEM = 2                # Số user nghe tối thiểu trên mỗi bài hát trước khi tự nối
MIN_COOCCURRENCE = 2                  # Số user nghe chung tối thiểu giữa cặp bài hát (i, j)
MAX_USER_ITEMS_FOR_SIM = 150          # Giới hạn top bài đại diện mỗi user khi nhân cặp đồng xuất hiện
PAIR_PARTITIONS = 16                  # Số phân vùng băm khi gom cặp khóa BIGINT 64-bit
KNN_K = 50                            # Số láng giềng gần nhất giữ lại cho mỗi bài hát khi chấm điểm
SHRINKAGE_BETA = 5.0                  # Hệ số co rút Empirical Bayes: sim = cosine * (n_ij / (n_ij + beta))
SIMILAR_TRACKS_TOP_K = 20             # Số bài tương tự xuất ra bảng Gold item_similar_tracks


# ==============================================================================
# 4. HẰNG SỐ CHẤM ĐIỂM TOP-N & PHỦ TOÀN BỘ USER TRONG DATALAKE
# ==============================================================================
MAX_HISTORY_FOR_SCORING = 150         # Số bài lịch sử mạnh nhất của user làm hạt giống gợi ý
REPEAT_GAMMA = 0.25                   # Hệ số pha trộn: (1 - gamma)*neighbor_score + gamma*repeat_score
ALLOW_REPEAT = True                   # Cho phép gợi ý kết hợp cả khám phá bài mới và nghe lặp lại
TOP_N_RECOMMENDATIONS = 20            # Số bài hát gợi ý cho mỗi user
GLOBAL_POPULARITY_LIMIT = 500         # Kích thước bảng bài phổ biến toàn cục để bù thiếu / cold-start
POPULARITY_BACKFILL_MULTIPLIER = 3    # Xét top_n * 3 ứng viên phổ biến khi lọc bài trùng
POPULARITY_FALLBACK_BASE_SCORE = 1e-4 # Điểm cơ sở cho bài bù phổ biến: 1e-4 / pop_rank
SCORE_ROUND_DECIMALS = 4
INCLUDE_DIM_USER_COLD_START = True    # Hợp nhất thêm user từ silver/dim_user (phủ cả cold-start user)
USER_SCORING_BATCH_SIZE = 2000        # Chấm điểm theo lô user để giữ RAM phẳng <= 4GB ở mọi quy mô
OUTPUT_PARQUET_MAX_RECORDS_PER_FILE = 100_000


# ==============================================================================
# 5. HẰNG SỐ LƯU TRỮ TẦNG GOLD & LẬP LỊCH HÀNG NGÀY (00:45 UTC)
# ==============================================================================
KNN_PIPELINE_VERSION = 1
DEFAULT_RECOMMENDATIONS_PREFIX = "recommendations"
USER_RECOMMENDATIONS_TABLE = "user_recommendations"
ITEM_SIMILAR_TRACKS_TABLE = "item_similar_tracks"
RECOMMENDATION_TABLES = (USER_RECOMMENDATIONS_TABLE, ITEM_SIMILAR_TRACKS_TABLE)

GOLD_POLL_INTERVAL_SECONDS = 900      # Chu kỳ kiểm tra bảng thống kê batch_analysis (15 phút)
KNN_SCHEDULE_MODE = "daily"           # "daily" (chạy mốc giờ cố định mỗi ngày) hoặc "interval"
KNN_DAILY_HOUR_UTC = 0                # Giờ chạy hàng ngày theo UTC (0h)
KNN_DAILY_MINUTE_UTC = 45             # Phút chạy hàng ngày theo UTC (45p -> 00:45 UTC, sau Silver 00:30)
KNN_SCHEDULE_INTERVAL_SECONDS = 86400 # Chu kỳ giây dự phòng khi KNN_SCHEDULE_MODE == "interval"
KNN_BOOTSTRAP_IF_EMPTY = True         # Chạy khởi tạo ngay nếu trên Gold chưa có bản gợi ý nào
KNN_CATCHUP_MISSED_DAILY = True       # Tự chạy bù nếu worker bật trễ sau 00:45 mà ngày đó chưa chạy


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return bool(default)
    val = raw.strip().lower()
    if val in ("1", "true", "yes", "on"):
        return True
    if val in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"{name} must be a boolean value, got {raw!r}")


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return int(default)
    return int(raw.strip())


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return float(default)
    return float(raw.strip())


def parse_daily_hhmm(value: str) -> tuple[int, int]:
    """Phân tích chuỗi giờ:phút UTC dạng 'HH:MM' (ví dụ '00:45')."""
    cleaned = value.strip()
    parts = cleaned.split(":")
    if len(parts) != 2:
        raise ValueError(f"Expected HH:MM format, got {value!r}")
    hour, minute = int(parts[0]), int(parts[1])
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"Invalid UTC time {value!r} (expected 00:00..23:59)")
    return hour, minute


@dataclass(frozen=True)
class ItemKnnConfig:
    """Cấu hình vận hành của mô hình Item-KNN trên tầng Batch Gold."""

    min_valid_listened_at: int = MIN_VALID_LISTENED_AT
    max_valid_listened_at: int = MAX_VALID_LISTENED_AT
    alpha_love: float = ALPHA_LOVE
    half_life_days: float = HALF_LIFE_DAYS
    norm_epsilon: float = NORM_EPSILON
    cosine_denom_epsilon: float = COSINE_DENOM_EPSILON

    min_users_per_item: int = MIN_USERS_PER_ITEM
    min_cooccurrence: int = MIN_COOCCURRENCE
    max_user_items_for_sim: int = MAX_USER_ITEMS_FOR_SIM
    pair_partitions: int = PAIR_PARTITIONS
    knn_k: int = KNN_K
    shrinkage_beta: float = SHRINKAGE_BETA
    similar_tracks_top_k: int = SIMILAR_TRACKS_TOP_K

    max_history_for_scoring: int = MAX_HISTORY_FOR_SCORING
    repeat_gamma: float = REPEAT_GAMMA
    allow_repeat: bool = ALLOW_REPEAT
    top_n: int = TOP_N_RECOMMENDATIONS
    global_popularity_limit: int = GLOBAL_POPULARITY_LIMIT
    popularity_backfill_multiplier: int = POPULARITY_BACKFILL_MULTIPLIER
    popularity_fallback_base_score: float = POPULARITY_FALLBACK_BASE_SCORE
    score_round_decimals: int = SCORE_ROUND_DECIMALS
    include_dim_user_cold_start: bool = INCLUDE_DIM_USER_COLD_START
    user_scoring_batch_size: int = USER_SCORING_BATCH_SIZE
    output_parquet_max_records_per_file: int = OUTPUT_PARQUET_MAX_RECORDS_PER_FILE

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        if self.min_valid_listened_at < 0 or self.max_valid_listened_at <= self.min_valid_listened_at:
            raise ValueError("Invalid listened_at timestamp bounds")
        if self.alpha_love < 0.0:
            raise ValueError("alpha_love must be >= 0")
        if self.half_life_days <= 0.0:
            raise ValueError("half_life_days must be > 0")
        if self.norm_epsilon <= 0.0 or self.cosine_denom_epsilon <= 0.0:
            raise ValueError("Normalization epsilons must be > 0")
        if self.min_users_per_item < 1 or self.min_cooccurrence < 1:
            raise ValueError("min_users_per_item and min_cooccurrence must be >= 1")
        if self.max_user_items_for_sim < 1 or self.pair_partitions < 1:
            raise ValueError("max_user_items_for_sim and pair_partitions must be >= 1")
        if self.knn_k < 1 or self.similar_tracks_top_k < 1:
            raise ValueError("knn_k and similar_tracks_top_k must be >= 1")
        if self.shrinkage_beta < 0.0:
            raise ValueError("shrinkage_beta must be >= 0")
        if self.max_history_for_scoring < 1:
            raise ValueError("max_history_for_scoring must be >= 1")
        if not 0.0 <= self.repeat_gamma <= 1.0:
            raise ValueError("repeat_gamma must be within [0.0, 1.0]")
        if self.top_n < 1 or self.global_popularity_limit < 1 or self.popularity_backfill_multiplier < 1:
            raise ValueError("top_n, global_popularity_limit, and popularity_backfill_multiplier must be >= 1")
        if self.popularity_fallback_base_score <= 0.0:
            raise ValueError("popularity_fallback_base_score must be > 0")
        if self.score_round_decimals < 0:
            raise ValueError("score_round_decimals must be >= 0")
        if self.user_scoring_batch_size < 1 or self.output_parquet_max_records_per_file < 1:
            raise ValueError("user_scoring_batch_size and output_parquet_max_records_per_file must be >= 1")

    @classmethod
    def from_env(cls) -> "ItemKnnConfig":
        """Đọc cấu hình mặc định từ các hằng số trong file này, cho phép ghi đè qua GOLD_KNN_*."""
        return cls(
            min_valid_listened_at=_env_int("GOLD_KNN_MIN_VALID_LISTENED_AT", MIN_VALID_LISTENED_AT),
            max_valid_listened_at=_env_int("GOLD_KNN_MAX_VALID_LISTENED_AT", MAX_VALID_LISTENED_AT),
            alpha_love=_env_float("GOLD_KNN_ALPHA_LOVE", ALPHA_LOVE),
            half_life_days=_env_float("GOLD_KNN_HALF_LIFE_DAYS", HALF_LIFE_DAYS),
            norm_epsilon=NORM_EPSILON,
            cosine_denom_epsilon=COSINE_DENOM_EPSILON,
            min_users_per_item=_env_int("GOLD_KNN_MIN_USERS_PER_ITEM", MIN_USERS_PER_ITEM),
            min_cooccurrence=_env_int("GOLD_KNN_MIN_COOCCURRENCE", MIN_COOCCURRENCE),
            max_user_items_for_sim=_env_int("GOLD_KNN_MAX_USER_ITEMS_FOR_SIM", MAX_USER_ITEMS_FOR_SIM),
            pair_partitions=_env_int(
                "GOLD_KNN_PAIR_PARTITIONS",
                _env_int("BATCH_SPARK_KNN_SHUFFLE_PARTITIONS", PAIR_PARTITIONS),
            ),
            knn_k=_env_int("GOLD_KNN_K", KNN_K),
            shrinkage_beta=_env_float("GOLD_KNN_SHRINKAGE_BETA", SHRINKAGE_BETA),
            similar_tracks_top_k=_env_int("GOLD_KNN_SIMILAR_TRACKS_TOP_K", SIMILAR_TRACKS_TOP_K),
            max_history_for_scoring=_env_int("GOLD_KNN_MAX_HISTORY_FOR_SCORING", MAX_HISTORY_FOR_SCORING),
            repeat_gamma=_env_float("GOLD_KNN_REPEAT_GAMMA", REPEAT_GAMMA),
            allow_repeat=_env_bool("GOLD_KNN_ALLOW_REPEAT", ALLOW_REPEAT),
            top_n=_env_int("GOLD_KNN_TOP_N", TOP_N_RECOMMENDATIONS),
            global_popularity_limit=_env_int("GOLD_KNN_GLOBAL_POPULARITY_LIMIT", GLOBAL_POPULARITY_LIMIT),
            popularity_backfill_multiplier=_env_int(
                "GOLD_KNN_POPULARITY_BACKFILL_MULTIPLIER", POPULARITY_BACKFILL_MULTIPLIER
            ),
            popularity_fallback_base_score=_env_float(
                "GOLD_KNN_POPULARITY_FALLBACK_BASE_SCORE", POPULARITY_FALLBACK_BASE_SCORE
            ),
            score_round_decimals=_env_int("GOLD_KNN_SCORE_ROUND_DECIMALS", SCORE_ROUND_DECIMALS),
            include_dim_user_cold_start=_env_bool(
                "GOLD_KNN_INCLUDE_DIM_USER_COLD_START", INCLUDE_DIM_USER_COLD_START
            ),
            user_scoring_batch_size=_env_int("GOLD_KNN_USER_SCORING_BATCH_SIZE", USER_SCORING_BATCH_SIZE),
            output_parquet_max_records_per_file=_env_int(
                "GOLD_KNN_OUTPUT_MAX_RECORDS_PER_FILE", OUTPUT_PARQUET_MAX_RECORDS_PER_FILE
            ),
        )

    def to_manifest_dict(self) -> dict[str, object]:
        """Trích xuất tập tham số ảnh hưởng trực tiếp tới kết quả đầu ra để đối chiếu tính lũy đẳng."""
        return {
            "min_valid_listened_at": self.min_valid_listened_at,
            "max_valid_listened_at": self.max_valid_listened_at,
            "alpha_love": self.alpha_love,
            "half_life_days": self.half_life_days,
            "min_users_per_item": self.min_users_per_item,
            "min_cooccurrence": self.min_cooccurrence,
            "max_user_items_for_sim": self.max_user_items_for_sim,
            "knn_k": self.knn_k,
            "shrinkage_beta": self.shrinkage_beta,
            "similar_tracks_top_k": self.similar_tracks_top_k,
            "max_history_for_scoring": self.max_history_for_scoring,
            "repeat_gamma": self.repeat_gamma,
            "allow_repeat": self.allow_repeat,
            "top_n": self.top_n,
            "global_popularity_limit": self.global_popularity_limit,
            "popularity_backfill_multiplier": self.popularity_backfill_multiplier,
            "popularity_fallback_base_score": self.popularity_fallback_base_score,
            "score_round_decimals": self.score_round_decimals,
            "include_dim_user_cold_start": self.include_dim_user_cold_start,
        }


@dataclass(frozen=True)
class KnnScheduleConfig:
    """Cấu hình lịch chạy định kỳ của luồng Item-KNN bên trong gold-worker."""

    mode: str = KNN_SCHEDULE_MODE
    daily_hour_utc: int = KNN_DAILY_HOUR_UTC
    daily_minute_utc: int = KNN_DAILY_MINUTE_UTC
    interval_seconds: int = KNN_SCHEDULE_INTERVAL_SECONDS
    bootstrap_if_empty: bool = KNN_BOOTSTRAP_IF_EMPTY
    catchup_missed_daily: bool = KNN_CATCHUP_MISSED_DAILY

    def __post_init__(self) -> None:
        if self.mode not in ("daily", "interval"):
            raise ValueError(f"KNN schedule mode must be 'daily' or 'interval', got {self.mode!r}")
        if not (0 <= self.daily_hour_utc <= 23 and 0 <= self.daily_minute_utc <= 59):
            raise ValueError("daily_hour_utc must be 0..23 and daily_minute_utc must be 0..59")
        if self.interval_seconds < 1:
            raise ValueError("interval_seconds must be >= 1")

    @classmethod
    def from_env(
        cls,
        *,
        daily_at: str | None = None,
        interval_seconds: int | None = None,
    ) -> "KnnScheduleConfig":
        mode = (os.getenv("GOLD_KNN_SCHEDULE_MODE") or KNN_SCHEDULE_MODE).strip().lower()
        if daily_at:
            hour, minute = parse_daily_hhmm(daily_at)
            mode = "daily"
        elif os.getenv("GOLD_KNN_DAILY_AT_UTC"):
            hour, minute = parse_daily_hhmm(os.getenv("GOLD_KNN_DAILY_AT_UTC", ""))
        else:
            hour = _env_int("GOLD_KNN_DAILY_HOUR_UTC", KNN_DAILY_HOUR_UTC)
            minute = _env_int("GOLD_KNN_DAILY_MINUTE_UTC", KNN_DAILY_MINUTE_UTC)

        if interval_seconds is not None:
            resolved_interval = int(interval_seconds)
            if not daily_at and not os.getenv("GOLD_KNN_SCHEDULE_MODE"):
                mode = "interval"
        else:
            resolved_interval = _env_int("GOLD_KNN_INTERVAL_SECONDS", KNN_SCHEDULE_INTERVAL_SECONDS)

        return cls(
            mode=mode,
            daily_hour_utc=hour,
            daily_minute_utc=minute,
            interval_seconds=resolved_interval,
            bootstrap_if_empty=_env_bool("GOLD_KNN_BOOTSTRAP_IF_EMPTY", KNN_BOOTSTRAP_IF_EMPTY),
            catchup_missed_daily=_env_bool("GOLD_KNN_CATCHUP_MISSED_DAILY", KNN_CATCHUP_MISSED_DAILY),
        )

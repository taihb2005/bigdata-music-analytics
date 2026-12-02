"""Speed layer: Kafka (events.bronze.lastfm) -> Spark Structured Streaming -> HBase (serving) + Redis (trạng thái nóng).

Đọc message của producer batch (schema: batch/bronze/producer/schema.py, hợp đồng: docs/architecture.md mục 3).
Message batch không có `user`/`event_type`: Spark lấy `user` từ `user_profile.name` và mặc định
`event_type = "scrobble"`, nên phần xử lý phía sau dùng chung được cho cả event định dạng cũ.

Spark chỉ đọc Kafka theo micro-batch rồi gọi stream.processing.pipeline.process_events cho từng
partition. KHÔNG có watermark hay cửa sổ stateful của Spark: khử trùng làm bằng Redis (SET NX), còn
các cửa sổ 5 phút/1 giờ theo thời gian sự kiện được cộng dồn trong Redis (xem realtime_store).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.bronze_event import BRONZE_TOPIC, DEMO_TOPIC
from common.env import load_env as load_dotenv
from stream.common.metadata_common import encode_message
from stream.processing.pipeline import (  # noqa: F401  (re-export cho test và công cụ khác)
    PipelineConfig,
    cached_track_duration,
    event_delay_seconds,
    process_events,
)
from stream.processing.realtime_store import APPLY_DURATION_LUA, UPDATE_LUA, USER_TTL_DAYS
from stream.storage.hbase_store import HBaseStore
from stream.storage.redis_utils import redis_password


def parse_args() -> argparse.Namespace:
    """Đọc cấu hình cho Spark Streaming, Kafka, HBase và Redis."""
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", BRONZE_TOPIC),
                        help=f"một hoặc nhiều topic, cách nhau bằng dấu phẩy (vd: {BRONZE_TOPIC},{DEMO_TOPIC})")
    parser.add_argument("--metadata-request-topic", default="metadata.request")
    parser.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    # Nguồn thứ hai (tùy chọn): topic demo trên một Kafka KHÁC, ví dụ Kafka cục bộ để replay, trong khi
    # --bootstrap-servers là Kafka chung của nhóm (đọc dữ liệu thật qua Tailscale). Bỏ trống = chỉ một nguồn.
    parser.add_argument("--demo-bootstrap-servers", default="",
                        help="Kafka của topic demo nếu khác --bootstrap-servers (rỗng = không đọc nguồn thứ hai)")
    parser.add_argument("--demo-topic", default=DEMO_TOPIC)
    parser.add_argument("--demo-starting-offsets", choices=["earliest", "latest"], default="earliest")
    # Thời gian chờ của Kafka client trong Spark; mặc định của Kafka (30s/60s) quá ngắn khi Kafka ở xa.
    parser.add_argument("--kafka-request-timeout-ms", type=int, default=120000)
    parser.add_argument("--kafka-api-timeout-ms", type=int, default=300000)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=2000)
    parser.add_argument("--late-after-seconds", type=int, default=1800,
                        help="Message batch: tính từ trigger_time (cửa sổ đóng); event cũ: tính từ lúc nghe")
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument(
        "--checkpoint",
        # v5: đổi topic sang events.bronze.lastfm, không dùng lại offset của scrobble.raw.
        # v6: Redis riêng (redis-speed) bắt đầu trống, nên đọc lại Kafka từ đầu để dựng lại realtime view
        # (HBase ghi lại cùng row key nên không sinh dòng trùng).
        # v8: tách topic thật và topic demo thành hai nguồn Kafka (có thể ở hai cluster khác nhau); số nguồn
        # đổi nên không dùng lại checkpoint v6/v7.
        default=str(PROJECT_ROOT / "dataset" / "state" / "spark-speed-layer-v8"),
    )
    parser.add_argument("--hbase-host", default=os.getenv("HBASE_HOST", "localhost"))
    parser.add_argument("--hbase-port", type=int, default=int(os.getenv("HBASE_THRIFT_PORT", "9090")))
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL", "redis://localhost:6380/0"))
    parser.add_argument("--recent-limit", type=int, default=50)
    parser.add_argument("--dedupe-days", type=int, default=7, help="TTL khóa khử trùng (ngày)")
    parser.add_argument("--daily-ttl-days", type=int, default=30, help="TTL thống kê theo ngày (ngày)")
    parser.add_argument("--user-ttl-days", type=int, default=USER_TTL_DAYS,
                        help="TTL thống kê cộng dồn ('gần đây') của user, gia hạn mỗi lần user nghe (ngày)")
    parser.add_argument("--metadata-sources", default="lastfm",
                        help="Chỉ yêu cầu metadata cho event có source thuộc danh sách này (phẩy); rỗng = mọi nguồn")
    parser.add_argument("--metadata-lock-ttl", type=int, default=86400)
    parser.add_argument(
        "--per-user-stats",
        action="store_true",
        help="Gọi getInfo kèm username để lấy userplaycount (mỗi cặp user x mục một request, rất tốn)",
    )
    parser.add_argument("--no-global-windows", action="store_true")
    parser.add_argument("--allow-offset-regression", action="store_true",
                        help="Bỏ qua kiểm tra checkpoint đi trước Kafka (chỉ dùng khi biết chắc mình đang làm gì)")
    return parser.parse_args()


def checkpoint_offsets(checkpoint: str | Path, topic: str) -> dict[int, int] | None:
    """Offset Kafka đã ghi trong batch mới nhất của checkpoint Spark (None nếu chưa có checkpoint)."""
    offsets_dir = Path(checkpoint) / "offsets"
    if not offsets_dir.is_dir():
        return None
    batches = sorted((int(p.name) for p in offsets_dir.iterdir() if p.name.isdigit()), reverse=True)
    for batch in batches:
        lines = (offsets_dir / str(batch)).read_text(encoding="utf-8").splitlines()
        for line in lines[2:]:  # dòng 1 là "v1", dòng 2 là metadata, sau đó là offset của từng nguồn
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict) and topic in value:
                return {int(partition): int(offset) for partition, offset in value[topic].items()}
    return None


def find_offset_regressions(saved: dict[int, int], end_offsets: dict[int, int]) -> list[tuple[int, int, int]]:
    """Các partition mà checkpoint đi TRƯỚC offset cuối của Kafka: (partition, checkpoint, kafka).

    Chỉ xảy ra khi topic bị tạo lại (mất dữ liệu Kafka). Khi đó Spark sẽ coi các message mới có offset
    nhỏ hơn checkpoint là đã xử lý và BỎ QUA chúng mà không báo lỗi.
    """
    return [
        (partition, offset, end_offsets.get(partition, 0))
        for partition, offset in sorted(saved.items())
        if offset > end_offsets.get(partition, 0)
    ]


def topic_list(value: str) -> list[str]:
    """`--topic` nhận một hoặc nhiều topic cách nhau bằng dấu phẩy (như option subscribe của Spark)."""
    return [name.strip() for name in str(value).split(",") if name.strip()]


def kafka_sources(args) -> list[tuple[str, list[str], str]]:
    """Các nguồn Kafka Spark đọc: (bootstrap, topics, startingOffsets)."""
    sources = [(args.bootstrap_servers, topic_list(args.topic), args.starting_offsets)]
    demo_bootstrap = (getattr(args, "demo_bootstrap_servers", "") or "").strip()
    if demo_bootstrap:
        demo_topics = [t for t in topic_list(args.demo_topic) if t not in sources[0][1]]
        if demo_topics:
            sources.append((demo_bootstrap, demo_topics, args.demo_starting_offsets))
    return sources


def guard_checkpoint(args) -> None:
    """Dừng nếu checkpoint không khớp topic hiện tại, thay vì lặng lẽ bỏ qua message."""
    if args.allow_offset_regression:
        return
    for bootstrap, topics, _ in kafka_sources(args):
        _guard_source(args.checkpoint, bootstrap, topics)


def _guard_source(checkpoint: str, bootstrap: str, topics: list[str]) -> None:
    checks = [(topic, checkpoint_offsets(checkpoint, topic)) for topic in topics]
    checks = [(topic, saved) for topic, saved in checks if saved]
    if not checks:
        return
    from kafka import KafkaConsumer, TopicPartition
    from kafka.errors import KafkaError

    # Kafka ở xa (Tailscale, đi qua relay) có lúc trả lời rất chậm. Đây chỉ là kiểm tra an toàn, nên không
    # trả lời kịp thì cảnh báo rồi chạy tiếp, thay vì làm Spark dừng sau 5 phút chờ.
    try:
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, request_timeout_ms=30000,
                                 api_version_auto_timeout_ms=15000)
    except KafkaError as exc:
        print(f"CẢNH BÁO: bỏ qua kiểm tra checkpoint, không kết nối được Kafka: {exc}", flush=True)
        return
    try:
        for topic, saved in checks:
            try:
                partitions = [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or [])]
                end = {tp.partition: offset for tp, offset in consumer.end_offsets(partitions).items()}
            except KafkaError as exc:
                print(f"CẢNH BÁO: bỏ qua kiểm tra checkpoint của {topic}, Kafka trả lời chậm: {exc}", flush=True)
                continue
            regressions = find_offset_regressions(saved, end)
            if regressions:
                detail = ", ".join(f"p{p}: checkpoint {c} > kafka {k}" for p, c, k in regressions)
                raise SystemExit(
                    f"Checkpoint {checkpoint} đi trước topic {topic} ({detail}). Topic đã bị tạo lại nên "
                    "Spark sẽ bỏ qua message mới. Dùng --checkpoint mới (hoặc đổi tên thư mục checkpoint cũ) "
                    "rồi chạy lại."
                )
    finally:
        consumer.close()


def bronze_event_schema():
    """Schema Spark cho message batch (batch/bronze/producer/schema.py), chỉ gồm các trường speed dùng.

    Kiểu phải khớp JSON thật, vì from_json gặp trường sai kiểu thì trả null (có thể cho cả dòng):
    schema_version là chuỗi "1.0"; image là mảng object; số liệu metadata là chuỗi.
    Các trường `user`, `event_type`, `url`, `now_playing` chỉ có ở event định dạng cũ.
    """
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        LongType,
        MapType,
        StringType,
        StructField,
        StructType,
    )

    named_entity = StructType([StructField("name", StringType()), StructField("mbid", StringType())])
    tag_list = StructType([StructField("tag", ArrayType(StructType([StructField("name", StringType())])))])
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("event_type", StringType()),
            StructField("source", StringType()),
            StructField("user", StringType()),
            StructField("trigger_time", LongType()),
            StructField("ingested_at", StringType()),
            StructField(
                "scrobble_event",
                StructType(
                    [
                        StructField("name", StringType()),
                        StructField("mbid", StringType()),
                        StructField("loved", StringType()),
                        StructField(
                            "date",
                            StructType([StructField("uts", StringType()), StructField("text", StringType())]),
                        ),
                        StructField("image", ArrayType(MapType(StringType(), StringType()))),
                        StructField("artist", named_entity),
                        StructField("album", named_entity),
                        StructField("url", StringType()),
                        StructField("now_playing", BooleanType()),
                    ]
                ),
            ),
            StructField(
                "user_profile",
                StructType([StructField("name", StringType()), StructField("country", StringType())]),
            ),
            StructField(
                "track_metadata",
                StructType([StructField("duration", StringType()), StructField("toptags", tag_list)]),
            ),
            StructField("artist_metadata", StructType([StructField("tags", tag_list)])),
        ]
    )


def main() -> None:
    """Khởi tạo Spark Structured Streaming và chạy luồng xử lý scrobble."""
    args = parse_args()
    from kafka import KafkaProducer
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import coalesce, col, from_json, lit
    from redis import Redis

    cfg = PipelineConfig(
        late_after_seconds=args.late_after_seconds,
        recent_limit=args.recent_limit,
        dedupe_days=args.dedupe_days,
        daily_ttl_days=args.daily_ttl_days,
        user_ttl_days=args.user_ttl_days,
        metadata_sources=tuple(part.strip() for part in args.metadata_sources.split(",") if part.strip()),
        metadata_lock_ttl=args.metadata_lock_ttl,
        metadata_request_topic=args.metadata_request_topic,
        per_user_stats=args.per_user_stats,
        global_windows=not args.no_global_windows,
    )

    guard_checkpoint(args)

    # Tạo bảng HBase đúng một lần khi khởi động (không làm lại ở mỗi micro-batch).
    bootstrap_store = HBaseStore(args.hbase_host, args.hbase_port)
    bootstrap_store.ensure_tables()
    bootstrap_store.close()

    event_schema = bronze_event_schema()

    spark = SparkSession.builder.appName("lastfm-speed-layer").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    def kafka_stream(bootstrap: str, topics: list[str], starting_offsets: str):
        reader = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "true")
            .option("kafka.request.timeout.ms", str(args.kafka_request_timeout_ms))
            .option("kafka.default.api.timeout.ms", str(args.kafka_api_timeout_ms))
        )
        if args.max_offsets_per_trigger > 0:
            reader = reader.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        return reader.load()

    sources = kafka_sources(args)
    for bootstrap, topics, starting in sources:
        print(f"Nguồn Kafka: {bootstrap} topic={','.join(topics)} startingOffsets={starting}", flush=True)
    kafka = kafka_stream(*sources[0])
    for source in sources[1:]:
        kafka = kafka.unionByName(kafka_stream(*source))
    parsed = (
        kafka.select(
            from_json(col("value").cast("string"), event_schema).alias("event"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
        )
        .select("event.*", "kafka_partition", "kafka_offset")
        # Message batch không có hai trường này; event định dạng cũ thì có sẵn.
        .withColumn("user", coalesce(col("user"), col("user_profile.name")))
        .withColumn("event_type", coalesce(col("event_type"), lit("scrobble")))
        .filter(
            (col("event_id").isNotNull())
            & (col("user").isNotNull())
            & (col("event_type") == "scrobble")
            & (col("scrobble_event.date.uts") != "")
            & col("scrobble_event.date.uts").cast("long").isNotNull()
        )
    )

    def process_batch(batch_df, batch_id: int) -> None:
        """Ghi một micro-batch vào HBase/Redis và yêu cầu metadata còn thiếu.

        Không gọi batch_df.isEmpty(): với nguồn Kafka, lệnh đó chạy thêm một job đọc Kafka, nên mỗi
        micro-batch bị đọc hai lần (rất chậm khi Kafka ở xa, ví dụ qua Tailscale). Partition rỗng tự bỏ qua.
        """

        def process_partition(rows) -> None:
            # Đọc hết dòng của partition TRƯỚC khi mở kết nối: đọc Kafka ở xa có thể mất vài phút, trong lúc đó
            # kết nối HBase Thrift/Redis mở sẵn sẽ bị server đóng vì nhàn rỗi ("TSocket read 0 bytes").
            events = [row.asDict(recursive=True) for row in rows]
            if not events:
                return
            store = HBaseStore(args.hbase_host, args.hbase_port)
            redis_client = Redis.from_url(
                args.redis_url, password=redis_password(), decode_responses=True
            )
            update_realtime = redis_client.register_script(UPDATE_LUA)
            apply_duration = redis_client.register_script(APPLY_DURATION_LUA)

            def producer_factory():
                return KafkaProducer(
                    bootstrap_servers=args.bootstrap_servers,
                    acks="all",
                    key_serializer=lambda value: value.encode("utf-8"),
                    value_serializer=encode_message,
                )

            try:
                stats = process_events(
                    events,
                    store,
                    redis_client,
                    update_realtime,
                    producer_factory,
                    cfg,
                    apply_duration=apply_duration,
                )
                if stats:
                    print(f"batch {batch_id}: {stats}", flush=True)
            finally:
                redis_client.close()
                store.close()

        batch_df.foreachPartition(process_partition)
        print(f"Spark micro-batch {batch_id} committed", flush=True)

    query = (
        parsed.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=args.trigger)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()

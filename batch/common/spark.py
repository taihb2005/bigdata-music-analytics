"""Shared Spark 3.5.x + Delta Lake 3.3.3 runtime with strict internal memory limits."""
from __future__ import annotations

import os
from pathlib import Path

from batch.common.config import (
    S3A_CONNECTION_MAX,
    S3A_FAST_UPLOAD_BUFFER,
    S3A_READAHEAD_RANGE,
    S3A_THREADS_MAX,
    SPARK_ANALYTICS_SHUFFLE_PARTITIONS,
    SPARK_BROADCAST_THRESHOLD,
    SPARK_DELTA_SNAPSHOT_PARTITIONS,
    SPARK_DRIVER_MAX_RESULT_SIZE,
    SPARK_DRIVER_MEMORY,
    SPARK_JVM_EXTRA_OPTIONS,
    SPARK_MASTER_DEFAULT,
    SPARK_MAX_PARTITION_BYTES,
    SPARK_MEMORY_FRACTION,
    SPARK_MEMORY_STORAGE_FRACTION,
)


def spark_uri(path: str | Path) -> str:
    """Normalize local paths and s3:// URIs into Spark-compatible URIs."""
    value = str(path)
    if value.startswith("s3://"):
        return "s3a://" + value[5:]
    if "://" in value:
        return value
    return Path(value).resolve().as_uri()


def session(
    app_name: str,
    *,
    endpoint: str | None = None,
    access: str | None = None,
    secret: str | None = None,
    secure: bool = False,
    shuffle_partitions: int | None = None,
    driver_memory: str | None = None,
    max_partition_bytes: str | None = None,
):
    """Build or get a memory-bounded Spark 3.5.x session with Delta 3.3.3 and optional S3A config."""
    from pyspark.sql import SparkSession

    master = os.getenv("BATCH_SPARK_MASTER", SPARK_MASTER_DEFAULT)
    if master.startswith("local"):
        # The local driver/executors also work in containers with networking disabled.
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    resolved_driver_memory = (
        str(driver_memory).strip()
        if driver_memory is not None and str(driver_memory).strip()
        else os.getenv("BATCH_SPARK_DRIVER_MEMORY", SPARK_DRIVER_MEMORY)
    )
    max_result_size = os.getenv("BATCH_SPARK_MAX_RESULT_SIZE", SPARK_DRIVER_MAX_RESULT_SIZE)
    extra_java_opts = os.getenv("BATCH_SPARK_EXTRA_JAVA_OPTIONS", SPARK_JVM_EXTRA_OPTIONS)
    broadcast_threshold = os.getenv("BATCH_SPARK_BROADCAST_THRESHOLD", SPARK_BROADCAST_THRESHOLD)
    resolved_max_part_bytes = (
        str(max_partition_bytes).strip()
        if max_partition_bytes is not None and str(max_partition_bytes).strip()
        else os.getenv("BATCH_SPARK_MAX_PARTITION_BYTES", SPARK_MAX_PARTITION_BYTES)
    )
    resolved_shuffle = (
        str(int(shuffle_partitions))
        if shuffle_partitions is not None
        else os.getenv("BATCH_SPARK_SHUFFLE_PARTITIONS", str(SPARK_ANALYTICS_SHUFFLE_PARTITIONS))
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", resolved_driver_memory)
        .config("spark.driver.maxResultSize", max_result_size)
        .config("spark.driver.extraJavaOptions", extra_java_opts)
        .config("spark.memory.fraction", str(SPARK_MEMORY_FRACTION))
        .config("spark.memory.storageFraction", str(SPARK_MEMORY_STORAGE_FRACTION))
        .config("spark.sql.autoBroadcastJoinThreshold", broadcast_threshold)
        .config("spark.sql.files.maxPartitionBytes", resolved_max_part_bytes)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", resolved_shuffle)
        .config("spark.databricks.delta.snapshotPartitions", str(SPARK_DELTA_SNAPSHOT_PARTITIONS))
        .config("spark.databricks.delta.vacuum.parallelDelete.parallelism", "2")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.enabled", "false")
    )
    # Docker contains these JARs already. Local development can resolve them through Ivy.
    if os.getenv("BATCH_SPARK_BUNDLED_JARS") != "1":
        builder = builder.config(
            "spark.jars.packages",
            ",".join(
                (
                    "io.delta:delta-spark_2.12:3.3.3",
                    "org.apache.hadoop:hadoop-aws:3.3.4",
                    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
                )
            ),
        )

    s3a_options = None
    if endpoint:
        url = endpoint if "://" in endpoint else ("https://" if secure else "http://") + endpoint
        s3a_options = {
            "fs.s3a.endpoint": url,
            "fs.s3a.access.key": access,
            "fs.s3a.secret.key": secret,
            "fs.s3a.path.style.access": "true",
            "fs.s3a.connection.ssl.enabled": str(secure).lower(),
            "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "fs.s3a.connection.maximum": str(S3A_CONNECTION_MAX),
            "fs.s3a.threads.max": str(S3A_THREADS_MAX),
            "fs.s3a.readahead.range": S3A_READAHEAD_RANGE,
            "fs.s3a.fast.upload": "true",
            "fs.s3a.fast.upload.buffer": S3A_FAST_UPLOAD_BUFFER,
        }
        for key, value in s3a_options.items():
            builder = builder.config("spark.hadoop." + key, value)

    spark = builder.getOrCreate()
    if not spark.version.startswith("3.5."):
        raise RuntimeError("Batch Spark runtime requires Spark 3.5.x with Delta 3.3.3")

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", resolved_shuffle)
    spark.conf.set("spark.sql.files.maxPartitionBytes", resolved_max_part_bytes)
    spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.parallelism", "2")
    if s3a_options:
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        for key, value in s3a_options.items():
            if value is not None:
                hadoop_conf.set(key, value)
    spark.sparkContext.setLogLevel("WARN")
    return spark

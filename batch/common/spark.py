"""Shared Spark 3.5.x + Delta Lake 3.3.3 runtime with strict internal memory limits."""
from __future__ import annotations

import gc
import logging
import os
from pathlib import Path
import sys

from batch.common.config import BatchSparkConfig, load_env

logger = logging.getLogger("batch.common.spark")


def stop_all_sessions(spark=None, *, shutdown_jvm: bool = True) -> None:
    """Dừng toàn bộ SparkSession / SparkContext và thu hồi RAM JVM."""
    try:
        from pyspark import SparkContext
        from pyspark.sql import SparkSession
    except ImportError:
        gc.collect()
        return

    candidates = []
    seen_ids: set[int] = set()

    def _add(obj) -> None:
        if obj is not None and id(obj) not in seen_ids:
            seen_ids.add(id(obj))
            candidates.append(obj)

    _add(spark)
    try:
        _add(SparkSession.getActiveSession())
    except Exception:  # noqa: BLE001
        pass
    _add(getattr(SparkSession, "_instantiatedSession", None))
    _add(getattr(SparkSession, "_defaultSession", None))

    for sess in candidates:
        try:
            catalog = getattr(sess, "catalog", None)
            if catalog is not None:
                catalog.clearCache()
        except Exception:  # noqa: BLE001
            pass
        try:
            sess.stop()
        except Exception as exc:  # noqa: BLE001
            logger.debug("Ignoring error stopping SparkSession: %s", exc)

    active_sc = getattr(SparkContext, "_active_spark_context", None)
    if active_sc is not None:
        try:
            active_sc.stop()
        except Exception as exc:  # noqa: BLE001
            logger.debug("Ignoring error stopping SparkContext: %s", exc)

    active_local = getattr(SparkSession, "_activeSession", None)
    if active_local is not None and hasattr(active_local, "session"):
        try:
            active_local.session = None
        except Exception:  # noqa: BLE001
            pass

    for attr in ("_instantiatedSession", "_defaultSession"):
        if hasattr(SparkSession, attr):
            try:
                setattr(SparkSession, attr, None)
            except Exception:  # noqa: BLE001
                pass

    if hasattr(SparkContext, "_active_spark_context"):
        try:
            SparkContext._active_spark_context = None
        except Exception:  # noqa: BLE001
            pass

    if shutdown_jvm:
        gateway = getattr(SparkContext, "_gateway", None)
        if gateway is not None:
            proc = getattr(gateway, "proc", None)
            try:
                gateway.shutdown()
            except Exception as exc:  # noqa: BLE001
                logger.debug("Ignoring error shutting down Py4J gateway: %s", exc)

            if proc is not None and proc.poll() is None:
                try:
                    proc.wait(timeout=5)
                except Exception:  # noqa: BLE001
                    try:
                        proc.terminate()
                        proc.wait(timeout=2)
                    except Exception:  # noqa: BLE001
                        pass

            try:
                SparkContext._gateway = None
            except Exception:  # noqa: BLE001
                pass

        if hasattr(SparkContext, "_jvm"):
            try:
                SparkContext._jvm = None
            except Exception:  # noqa: BLE001
                pass

    gc.collect()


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

    load_env()
    cfg = BatchSparkConfig.from_env()

    master = cfg.master
    if master.startswith("local"):
        # The local driver/executors also work in containers with networking disabled.
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    resolved_driver_memory = (
        str(driver_memory).strip()
        if driver_memory is not None and str(driver_memory).strip()
        else cfg.driver_memory
    )
    resolved_max_part_bytes = (
        str(max_partition_bytes).strip()
        if max_partition_bytes is not None and str(max_partition_bytes).strip()
        else cfg.max_partition_bytes
    )
    resolved_shuffle = (
        str(int(shuffle_partitions))
        if shuffle_partitions is not None
        else str(cfg.shuffle_partitions)
    )
    resolved_vacuum_parallelism = str(cfg.vacuum_parallelism)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", resolved_driver_memory)
        .config("spark.driver.maxResultSize", cfg.max_result_size)
        .config("spark.driver.extraJavaOptions", cfg.extra_java_options)
        .config("spark.memory.fraction", str(cfg.memory_fraction))
        .config("spark.memory.storageFraction", str(cfg.memory_storage_fraction))
        .config("spark.sql.autoBroadcastJoinThreshold", cfg.broadcast_threshold)
        .config("spark.sql.files.maxPartitionBytes", resolved_max_part_bytes)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", resolved_shuffle)
        .config("spark.databricks.delta.snapshotPartitions", str(cfg.delta_snapshot_partitions))
        .config("spark.databricks.delta.vacuum.parallelDelete.parallelism", resolved_vacuum_parallelism)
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
            "fs.s3a.connection.maximum": str(cfg.s3a_connection_max),
            "fs.s3a.threads.max": str(cfg.s3a_threads_max),
            "fs.s3a.readahead.range": cfg.s3a_readahead_range,
            "fs.s3a.fast.upload": "true",
            "fs.s3a.fast.upload.buffer": cfg.s3a_fast_upload_buffer,
        }
        for key, value in s3a_options.items():
            builder = builder.config("spark.hadoop." + key, value)

    spark = builder.getOrCreate()
    if not spark.version.startswith("3.5."):
        raise RuntimeError("Batch Spark runtime requires Spark 3.5.x with Delta 3.3.3")

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", resolved_shuffle)
    spark.conf.set("spark.sql.files.maxPartitionBytes", resolved_max_part_bytes)
    spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.parallelism", resolved_vacuum_parallelism)
    if s3a_options:
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        for key, value in s3a_options.items():
            if value is not None:
                hadoop_conf.set(key, value)
    spark.sparkContext.setLogLevel("WARN")
    return spark

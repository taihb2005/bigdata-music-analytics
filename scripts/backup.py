"""Automated backup utility pushing Data Lake, PostgreSQL, Redis, and HBase backups to a separate MinIO server."""
from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from minio import Minio
import redis

from common.env import load_env
from common.locks import distributed_lock

logger = logging.getLogger("scripts.backup")

DEFAULT_LAKE_BUCKETS = ("bronze", "silver", "gold", "quality", "silver-demo")
DEFAULT_HBASE_TABLES = (
    "music_user_metrics",
    "fact_listen",
    "music_scrobble_events",
    "music_late_events",
)
DATED_PREFIXES = ("postgres/", "redis/", "hbase/")


def _parse_bool(raw: str | None, default: bool = False) -> bool:
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _parse_csv(raw: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return default
    items = tuple(part.strip() for part in raw.split(",") if part.strip())
    return items or default


@dataclass(frozen=True)
class PostgresTarget:
    label: str
    host: str
    port: int
    user: str
    password: str
    database: str


@dataclass(frozen=True)
class RedisTarget:
    label: str
    url: str


@dataclass(frozen=True)
class BackupConfig:
    src_minio_endpoint: str
    src_minio_access_key: str
    src_minio_secret_key: str
    src_minio_secure: bool
    lake_buckets: tuple[str, ...]
    dst_minio_endpoint: str
    dst_minio_access_key: str
    dst_minio_secret_key: str
    dst_minio_secure: bool
    dst_bucket: str
    postgres_targets: tuple[PostgresTarget, ...]
    redis_targets: tuple[RedisTarget, ...]
    hbase_host: str
    hbase_port: int
    hbase_tables: tuple[str, ...]
    retention_days: int = 14

    @classmethod
    def from_env(cls, *, retention_days: int | None = None) -> BackupConfig:
        load_env()
        node1_host = os.getenv("NODE1_HOST", "").strip()
        src_endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").strip()
        src_access = (
            os.getenv("MINIO_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER") or "minio"
        ).strip()
        src_secret = (
            os.getenv("MINIO_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD") or ""
        ).strip()
        src_secure = _parse_bool(os.getenv("MINIO_SECURE"), False)

        dst_endpoint = os.getenv("BACKUP_MINIO_ENDPOINT", "").strip()
        if not dst_endpoint:
            raise ValueError("BACKUP_MINIO_ENDPOINT must be set to target a separate MinIO backup server")
        dst_access = os.getenv("BACKUP_MINIO_ACCESS_KEY", "").strip()
        dst_secret = os.getenv("BACKUP_MINIO_SECRET_KEY", "").strip()
        if not dst_access or not dst_secret:
            raise ValueError("BACKUP_MINIO_ACCESS_KEY and BACKUP_MINIO_SECRET_KEY must be set")

        pg_targets: list[PostgresTarget] = []
        af_pg_pass = os.getenv("AIRFLOW_POSTGRES_PASSWORD", "").strip()
        if af_pg_pass:
            pg_targets.append(
                PostgresTarget(
                    label="airflow",
                    host=os.getenv("AIRFLOW_POSTGRES_HOST") or node1_host or "airflow-postgres",
                    port=int(os.getenv("AIRFLOW_POSTGRES_PORT", "5432")),
                    user=os.getenv("AIRFLOW_POSTGRES_USER", "airflow"),
                    password=af_pg_pass,
                    database=os.getenv("AIRFLOW_POSTGRES_DB", "airflow"),
                )
            )
        bpr_pg_pass = os.getenv("BPR_POSTGRES_PASSWORD", "").strip()
        if bpr_pg_pass:
            pg_targets.append(
                PostgresTarget(
                    label="bpr",
                    host=os.getenv("BPR_POSTGRES_HOST") or node1_host or "bpr-postgres",
                    port=int(os.getenv("BPR_POSTGRES_PORT", "5432")),
                    user=os.getenv("BPR_POSTGRES_USER", "music_bpr"),
                    password=bpr_pg_pass,
                    database=os.getenv("BPR_POSTGRES_DB", "music_bpr"),
                )
            )

        redis_targets: list[RedisTarget] = []
        redis_pw = os.getenv("REDIS_PASSWORD", "").strip()
        celery_url = os.getenv("REDIS_CELERY_URL") or os.getenv("AIRFLOW__CELERY__BROKER_URL")
        if not celery_url and redis_pw:
            host = node1_host or "redis"
            port = os.getenv("CELERY_REDIS_HOST_PORT") or os.getenv("REDIS_PORT", "6379")
            celery_url = f"redis://:{redis_pw}@{host}:{port}/0"
        if celery_url:
            redis_targets.append(RedisTarget(label="redis-celery", url=celery_url))

        speed_url = os.getenv("SPEED_REDIS_URL") or os.getenv("REDIS_URL")
        if not speed_url and redis_pw:
            host = node1_host or "redis-speed"
            port = os.getenv("REDIS_SPEED_HOST_PORT", "6380")
            speed_url = f"redis://:{redis_pw}@{host}:{port}/0"
        if speed_url:
            redis_targets.append(RedisTarget(label="redis-speed", url=speed_url))

        eff_retention = (
            retention_days
            if retention_days is not None
            else int(os.getenv("BACKUP_RETENTION_DAYS", "14"))
        )

        return cls(
            src_minio_endpoint=src_endpoint,
            src_minio_access_key=src_access,
            src_minio_secret_key=src_secret,
            src_minio_secure=src_secure,
            lake_buckets=_parse_csv(os.getenv("BACKUP_LAKE_BUCKETS"), DEFAULT_LAKE_BUCKETS),
            dst_minio_endpoint=dst_endpoint,
            dst_minio_access_key=dst_access,
            dst_minio_secret_key=dst_secret,
            dst_minio_secure=_parse_bool(os.getenv("BACKUP_MINIO_SECURE"), False),
            dst_bucket=os.getenv("BACKUP_MINIO_BUCKET", "music-backups").strip(),
            postgres_targets=tuple(pg_targets),
            redis_targets=tuple(redis_targets),
            hbase_host=os.getenv("HBASE_HOST") or node1_host or "hbase",
            hbase_port=int(os.getenv("HBASE_PORT", "9090")),
            hbase_tables=_parse_csv(os.getenv("BACKUP_HBASE_TABLES"), DEFAULT_HBASE_TABLES),
            retention_days=max(1, eff_retention),
        )


def make_minio_client(endpoint: str, access_key: str, secret_key: str, secure: bool) -> Minio:
    clean_endpoint = endpoint.removeprefix("http://").removeprefix("https://")
    return Minio(clean_endpoint, access_key=access_key, secret_key=secret_key, secure=secure)


def ensure_bucket(client: Any, bucket: str, *, dry_run: bool = False) -> None:
    if client.bucket_exists(bucket):
        return
    if not dry_run:
        client.make_bucket(bucket)


def backup_minio_lake(
    src_client: Any,
    dst_client: Any,
    buckets: tuple[str, ...],
    dst_bucket: str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Incrementally mirror source MinIO buckets into dst_bucket under lake/<bucket>/."""
    ensure_bucket(dst_client, dst_bucket, dry_run=dry_run)

    existing: dict[str, tuple[int | None, str | None]] = {}
    if dst_client.bucket_exists(dst_bucket):
        for obj in dst_client.list_objects(dst_bucket, prefix="lake/", recursive=True):
            existing[obj.object_name] = (getattr(obj, "size", None), getattr(obj, "etag", None))

    copied = 0
    skipped = 0
    bytes_copied = 0
    processed_buckets: list[str] = []

    for bucket in buckets:
        if not src_client.bucket_exists(bucket):
            logger.info("Source bucket %s does not exist; skipping", bucket)
            continue
        processed_buckets.append(bucket)
        for obj in src_client.list_objects(bucket, recursive=True):
            if getattr(obj, "is_dir", False):
                continue
            dst_key = f"lake/{bucket}/{obj.object_name}"
            src_sig = (getattr(obj, "size", None), getattr(obj, "etag", None))
            if existing.get(dst_key) == src_sig and src_sig[0] is not None:
                skipped += 1
                continue
            size = int(getattr(obj, "size", 0) or 0)
            if not dry_run:
                response = src_client.get_object(bucket, obj.object_name)
                try:
                    dst_client.put_object(dst_bucket, dst_key, response, length=size)
                finally:
                    response.close()
                    if hasattr(response, "release_conn"):
                        response.release_conn()
            copied += 1
            bytes_copied += size

    return {
        "buckets": processed_buckets,
        "copied": copied,
        "skipped": skipped,
        "bytes_copied": bytes_copied,
        "dry_run": dry_run,
    }


def _run_pg_dump(target: PostgresTarget, out_path: Path) -> None:
    env = os.environ.copy()
    env["PGPASSWORD"] = target.password
    pg_dump_bin = shutil.which("pg_dump")
    if pg_dump_bin:
        cmd = [
            pg_dump_bin,
            "-Fc",
            "-h",
            target.host,
            "-p",
            str(target.port),
            "-U",
            target.user,
            "-d",
            target.database,
            "-f",
            str(out_path),
        ]
        subprocess.run(cmd, env=env, check=True, capture_output=True, text=True)
        return

    docker_bin = shutil.which("docker")
    if docker_bin:
        cmd = [
            docker_bin,
            "run",
            "--rm",
            "-e",
            f"PGPASSWORD={target.password}",
            "-v",
            f"{out_path.parent}:/backup",
            "postgres:16",
            "pg_dump",
            "-Fc",
            "-h",
            target.host,
            "-p",
            str(target.port),
            "-U",
            target.user,
            "-d",
            target.database,
            "-f",
            f"/backup/{out_path.name}",
        ]
        subprocess.run(cmd, check=True, capture_output=True, text=True)
        return

    raise RuntimeError("Neither pg_dump nor docker CLI is available to dump PostgreSQL")


def backup_postgres(
    dst_client: Any,
    dst_bucket: str,
    targets: tuple[PostgresTarget, ...],
    date_prefix: str,
    timestamp_tag: str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    ensure_bucket(dst_client, dst_bucket, dry_run=dry_run)
    uploaded: list[str] = []
    errors: dict[str, str] = {}

    for target in targets:
        object_name = f"postgres/{date_prefix}/{target.label}_{timestamp_tag}.dump"
        if dry_run:
            uploaded.append(object_name)
            continue
        with tempfile.TemporaryDirectory() as tmp_dir:
            dump_path = Path(tmp_dir) / f"{target.label}.dump"
            try:
                _run_pg_dump(target, dump_path)
                dst_client.fput_object(dst_bucket, object_name, str(dump_path))
                uploaded.append(object_name)
            except Exception as exc:
                logger.exception("PostgreSQL backup failed for %s", target.label)
                errors[target.label] = str(exc)

    return {"uploaded": uploaded, "errors": errors, "dry_run": dry_run}


def dump_redis_to_jsonl_gz(client: Any, out_path: Path) -> int:
    """Serialize all Redis keys via SCAN + DUMP (with typed fallback) into gzipped JSONL."""
    try:
        client.bgsave()
    except Exception:
        pass

    count = 0
    with gzip.open(out_path, "wt", encoding="utf-8") as fh:
        keys = client.scan_iter("*") if hasattr(client, "scan_iter") else client.keys("*")
        for raw_key in keys:
            key = raw_key.decode("utf-8", errors="replace") if isinstance(raw_key, bytes) else str(raw_key)
            pttl = int(client.pttl(raw_key)) if hasattr(client, "pttl") else -1
            if hasattr(client, "dump"):
                dumped = client.dump(raw_key)
                if dumped is None:
                    continue
                record = {
                    "key": key,
                    "pttl_ms": pttl,
                    "format": "rdb_dump",
                    "payload_b64": base64.b64encode(dumped).decode("ascii"),
                }
            else:
                key_type = client.type(raw_key) if hasattr(client, "type") else "unknown"
                if isinstance(key_type, bytes):
                    key_type = key_type.decode("utf-8")
                record = {"key": key, "pttl_ms": pttl, "format": "logical", "type": key_type}
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            count += 1
    return count


def backup_redis(
    dst_client: Any,
    dst_bucket: str,
    targets: tuple[RedisTarget, ...],
    date_prefix: str,
    timestamp_tag: str,
    *,
    dry_run: bool = False,
    client_factory: Any | None = None,
) -> dict[str, Any]:
    ensure_bucket(dst_client, dst_bucket, dry_run=dry_run)
    uploaded: dict[str, int] = {}
    errors: dict[str, str] = {}

    for target in targets:
        object_name = f"redis/{date_prefix}/{target.label}_{timestamp_tag}.jsonl.gz"
        if dry_run:
            uploaded[object_name] = 0
            continue
        with tempfile.TemporaryDirectory() as tmp_dir:
            gz_path = Path(tmp_dir) / f"{target.label}.jsonl.gz"
            try:
                rclient = (
                    client_factory(target.url)
                    if client_factory is not None
                    else redis.Redis.from_url(target.url, decode_responses=False, socket_connect_timeout=5)
                )
                key_count = dump_redis_to_jsonl_gz(rclient, gz_path)
                dst_client.fput_object(dst_bucket, object_name, str(gz_path))
                uploaded[object_name] = key_count
            except Exception as exc:
                logger.exception("Redis backup failed for %s", target.label)
                errors[target.label] = str(exc)

    return {"uploaded": uploaded, "errors": errors, "dry_run": dry_run}


def backup_hbase(
    dst_client: Any,
    dst_bucket: str,
    hbase_host: str,
    hbase_port: int,
    tables: tuple[str, ...],
    date_prefix: str,
    timestamp_tag: str,
    *,
    dry_run: bool = False,
    connection_factory: Any | None = None,
) -> dict[str, Any]:
    ensure_bucket(dst_client, dst_bucket, dry_run=dry_run)
    uploaded: dict[str, int] = {}
    errors: dict[str, str] = {}

    if dry_run:
        for table in tables:
            uploaded[f"hbase/{date_prefix}/{table}_{timestamp_tag}.jsonl.gz"] = 0
        return {"uploaded": uploaded, "errors": errors, "dry_run": True}

    try:
        if connection_factory is not None:
            conn = connection_factory(hbase_host, hbase_port)
        else:
            import happybase

            conn = happybase.Connection(host=hbase_host, port=hbase_port, timeout=15000)
    except Exception as exc:
        return {"uploaded": {}, "errors": {"connection": str(exc)}, "dry_run": False}

    try:
        available = {
            t.decode("utf-8", errors="replace") if isinstance(t, bytes) else str(t)
            for t in conn.tables()
        }
        for table_name in tables:
            if table_name not in available:
                continue
            object_name = f"hbase/{date_prefix}/{table_name}_{timestamp_tag}.jsonl.gz"
            with tempfile.TemporaryDirectory() as tmp_dir:
                gz_path = Path(tmp_dir) / f"{table_name}.jsonl.gz"
                row_count = 0
                try:
                    tbl = conn.table(table_name)
                    with gzip.open(gz_path, "wt", encoding="utf-8") as fh:
                        for row_key, cols in tbl.scan():
                            row_b64 = base64.b64encode(
                                row_key if isinstance(row_key, bytes) else str(row_key).encode("utf-8")
                            ).decode("ascii")
                            encoded_cols = {
                                (k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k)): base64.b64encode(
                                    v if isinstance(v, bytes) else str(v).encode("utf-8")
                                ).decode("ascii")
                                for k, v in cols.items()
                            }
                            fh.write(json.dumps({"row_b64": row_b64, "cols_b64": encoded_cols}) + "\n")
                            row_count += 1
                    dst_client.fput_object(dst_bucket, object_name, str(gz_path))
                    uploaded[object_name] = row_count
                except Exception as exc:
                    logger.exception("HBase backup failed for table %s", table_name)
                    errors[table_name] = str(exc)
    finally:
        if hasattr(conn, "close"):
            conn.close()

    return {"uploaded": uploaded, "errors": errors, "dry_run": False}


def cleanup_old_backups(
    dst_client: Any,
    dst_bucket: str,
    retention_days: int,
    *,
    now_utc: datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    if not dst_client.bucket_exists(dst_bucket):
        return {"deleted": [], "dry_run": dry_run}
    ref_date = (now_utc or datetime.now(timezone.utc)).date()
    cutoff: date = ref_date - timedelta(days=max(1, int(retention_days)))
    deleted: list[str] = []

    for prefix in DATED_PREFIXES:
        for obj in dst_client.list_objects(dst_bucket, prefix=prefix, recursive=True):
            parts = obj.object_name.split("/")
            if len(parts) < 3:
                continue
            try:
                folder_date = datetime.strptime(parts[1], "%Y-%m-%d").date()
            except ValueError:
                continue
            if folder_date < cutoff:
                if not dry_run:
                    dst_client.remove_object(dst_bucket, obj.object_name)
                deleted.append(obj.object_name)

    return {"deleted": deleted, "cutoff_date": cutoff.isoformat(), "dry_run": dry_run}


def run_backup(
    config: BackupConfig,
    *,
    components: tuple[str, ...] = ("lake", "postgres", "redis", "hbase"),
    dry_run: bool = False,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    date_prefix = now.strftime("%Y-%m-%d")
    timestamp_tag = now.strftime("%Y%m%dT%H%M%SZ")

    src_client = make_minio_client(
        config.src_minio_endpoint,
        config.src_minio_access_key,
        config.src_minio_secret_key,
        config.src_minio_secure,
    )
    dst_client = make_minio_client(
        config.dst_minio_endpoint,
        config.dst_minio_access_key,
        config.dst_minio_secret_key,
        config.dst_minio_secure,
    )

    report: dict[str, Any] = {
        "started_at_utc": now.isoformat(),
        "target_endpoint": config.dst_minio_endpoint,
        "target_bucket": config.dst_bucket,
        "dry_run": dry_run,
        "components": {},
    }

    with distributed_lock("daily_backup", timeout=3600, blocking_timeout=30):
        if "lake" in components:
            report["components"]["lake"] = backup_minio_lake(
                src_client,
                dst_client,
                config.lake_buckets,
                config.dst_bucket,
                dry_run=dry_run,
            )
        if "postgres" in components:
            report["components"]["postgres"] = backup_postgres(
                dst_client,
                config.dst_bucket,
                config.postgres_targets,
                date_prefix,
                timestamp_tag,
                dry_run=dry_run,
            )
        if "redis" in components:
            report["components"]["redis"] = backup_redis(
                dst_client,
                config.dst_bucket,
                config.redis_targets,
                date_prefix,
                timestamp_tag,
                dry_run=dry_run,
            )
        if "hbase" in components:
            report["components"]["hbase"] = backup_hbase(
                dst_client,
                config.dst_bucket,
                config.hbase_host,
                config.hbase_port,
                config.hbase_tables,
                date_prefix,
                timestamp_tag,
                dry_run=dry_run,
            )
        report["retention_cleanup"] = cleanup_old_backups(
            dst_client,
            config.dst_bucket,
            config.retention_days,
            now_utc=now,
            dry_run=dry_run,
        )

    return report


def run_backup_from_env(*, dry_run: bool = False) -> dict[str, Any]:
    config = BackupConfig.from_env()
    return run_backup(config, dry_run=dry_run)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Backup Music Analytics stack to external MinIO")
    parser.add_argument(
        "--components",
        default="lake,postgres,redis,hbase",
        help="Comma-separated components: lake,postgres,redis,hbase",
    )
    parser.add_argument("--retention-days", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    components = _parse_csv(args.components, ("lake", "postgres", "redis", "hbase"))
    config = BackupConfig.from_env(retention_days=args.retention_days)
    result = run_backup(config, components=components, dry_run=bool(args.dry_run))
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

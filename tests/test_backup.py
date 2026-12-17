from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from scripts.backup import (
    RedisTarget,
    backup_minio_lake,
    backup_redis,
    cleanup_old_backups,
)
from tests.fakes import FakeRedis


@dataclass
class _FakeObject:
    object_name: str
    size: int
    etag: str
    is_dir: bool = False


class _FakeResponse:
    def __init__(self, data: bytes):
        self._buf = io.BytesIO(data)

    def read(self, amt: int = -1) -> bytes:
        return self._buf.read(amt)

    def close(self) -> None:
        self._buf.close()

    def release_conn(self) -> None:
        pass


class _FakeMinio:
    def __init__(self, initial: dict[str, dict[str, tuple[bytes, str]]] | None = None):
        self.buckets: dict[str, dict[str, tuple[bytes, str]]] = initial or {}
        self.removed: list[tuple[str, str]] = []

    def bucket_exists(self, bucket: str) -> bool:
        return bucket in self.buckets

    def make_bucket(self, bucket: str) -> None:
        self.buckets.setdefault(bucket, {})

    def list_objects(self, bucket: str, prefix: str = "", recursive: bool = True):
        if bucket not in self.buckets:
            return
        for key, (data, etag) in sorted(self.buckets[bucket].items()):
            if key.startswith(prefix):
                yield _FakeObject(object_name=key, size=len(data), etag=etag)

    def get_object(self, bucket: str, key: str):
        data, _ = self.buckets[bucket][key]
        return _FakeResponse(data)

    def put_object(self, bucket: str, key: str, data_stream, length: int):
        payload = data_stream.read()
        self.make_bucket(bucket)
        self.buckets[bucket][key] = (payload, f"etag-{len(payload)}")

    def fput_object(self, bucket: str, key: str, file_path: str):
        payload = Path(file_path).read_bytes()
        self.make_bucket(bucket)
        self.buckets[bucket][key] = (payload, f"etag-{len(payload)}")

    def remove_object(self, bucket: str, key: str) -> None:
        self.buckets[bucket].pop(key, None)
        self.removed.append((bucket, key))


class BackupTests(TestCase):
    def test_backup_minio_lake_incremental_and_dry_run(self):
        src = _FakeMinio(
            {
                "bronze": {
                    "events/a.jsonl": (b"line1\n", "etag-1"),
                    "events/b.jsonl": (b"line2\n", "etag-2"),
                },
                "silver": {
                    "fact_listen/part-0.parquet": (b"parquet", "etag-p0"),
                },
            }
        )
        dst = _FakeMinio(
            {
                "music-backups": {
                    "lake/bronze/events/a.jsonl": (b"line1\n", "etag-1"),
                }
            }
        )

        dry = backup_minio_lake(src, dst, ("bronze", "silver", "missing"), "music-backups", dry_run=True)
        self.assertEqual(dry["copied"], 2)
        self.assertEqual(dry["skipped"], 1)
        self.assertNotIn("lake/bronze/events/b.jsonl", dst.buckets["music-backups"])

        real = backup_minio_lake(src, dst, ("bronze", "silver", "missing"), "music-backups", dry_run=False)
        self.assertEqual(real["copied"], 2)
        self.assertEqual(real["skipped"], 1)
        self.assertEqual(dst.buckets["music-backups"]["lake/bronze/events/b.jsonl"][0], b"line2\n")
        self.assertEqual(
            dst.buckets["music-backups"]["lake/silver/fact_listen/part-0.parquet"][0],
            b"parquet",
        )

    def test_backup_redis_dumps_keys_to_backup_minio(self):
        fake_r = FakeRedis()
        fake_r.set("user:alice", "123")
        fake_r.set("track:t1", "song")
        dst = _FakeMinio()

        res = backup_redis(
            dst,
            "music-backups",
            (RedisTarget(label="redis-speed", url="redis://fake:6380/0"),),
            "2026-12-17",
            "20261217T020000Z",
            client_factory=lambda _url: fake_r,
        )
        self.assertEqual(res["errors"], {})
        obj_name = "redis/2026-12-17/redis-speed_20261217T020000Z.jsonl.gz"
        self.assertEqual(res["uploaded"][obj_name], 2)
        raw_gz = dst.buckets["music-backups"][obj_name][0]
        with TemporaryDirectory() as tmp:
            p = Path(tmp) / "dump.jsonl.gz"
            p.write_bytes(raw_gz)
            with gzip.open(p, "rt", encoding="utf-8") as fh:
                rows = [json.loads(line) for line in fh]
        self.assertEqual(sorted(r["key"] for r in rows), ["track:t1", "user:alice"])

    def test_cleanup_old_backups_respects_retention_days(self):
        dst = _FakeMinio(
            {
                "music-backups": {
                    "postgres/2026-12-01/airflow.dump": (b"old", "e1"),
                    "redis/2026-12-02/redis.jsonl.gz": (b"old", "e2"),
                    "postgres/2026-12-10/airflow.dump": (b"keep", "e3"),
                    "lake/bronze/events/a.jsonl": (b"keep-lake", "e4"),
                }
            }
        )
        now = datetime(2026, 12, 17, 2, 0, tzinfo=timezone.utc)
        res = cleanup_old_backups(dst, "music-backups", retention_days=14, now_utc=now, dry_run=False)
        self.assertEqual(
            sorted(res["deleted"]),
            [
                "postgres/2026-12-01/airflow.dump",
                "redis/2026-12-02/redis.jsonl.gz",
            ],
        )
        self.assertIn("postgres/2026-12-10/airflow.dump", dst.buckets["music-backups"])
        self.assertIn("lake/bronze/events/a.jsonl", dst.buckets["music-backups"])

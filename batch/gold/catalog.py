"""Location and publication contract shared by the worker and the HTTP reader."""
from __future__ import annotations

import io
import json
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from minio import Minio
from minio.error import S3Error

from batch.common.config import (
    ALS_PIPELINE_VERSION,
    DEFAULT_LEGACY_KNN_PREFIX,
    RECOMMENDATION_TABLES,
)
from common.env import load_env, require_env, require_env_bool


DAILY_TABLES = (
    "hour_distribution", "weekday_distribution", "weekday_hour_distribution", "day_type_distribution", "day_comparison",
)
TABLES = DAILY_TABLES + ("user_genre_top", "global_genre", "genre_diversity", "genre_by_hour",
                        "genre_by_weekday", "genre_similarity", "genre_pairs")
LEGACY_TABLES = (
    "user_coverage", "hour_distribution", "weekday_distribution", "month_distribution",
    "day_type_distribution", "day_comparison", "listening_sessions", "weekly_trend", "hour_tags",
)
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{12}Z_[0-9a-f]{8}")
MISSING = {"NoSuchBucket", "NoSuchKey", "NoSuchObject"}


@dataclass(repr=False)
class Settings:
    endpoint: str
    secure: bool
    access: str
    secret: str
    bucket: str
    prefix: str
    silver: str

    @classmethod
    def from_env(cls, *, prefix: str | None = None):
        load_env()
        value = require_env("MINIO_ENDPOINT").rstrip("/")
        scheme = "https" if require_env_bool("MINIO_SECURE") else "http"
        url = urlsplit(value if "://" in value else f"{scheme}://{value}")
        if url.scheme not in ("http", "https") or not url.hostname or url.username or url.password or url.path or url.query or url.fragment:
            raise ValueError("Invalid Gold MinIO endpoint (expected host:port or HTTP(S) URL)")
        access = require_env("MINIO_ACCESS_KEY")
        secret = require_env("MINIO_SECRET_KEY")
        resolved_prefix = (
            prefix.strip("/")
            if prefix is not None
            else require_env("MINIO_GOLD_PREFIX").strip("/")
        )
        return cls(
            url.netloc,
            url.scheme == "https",
            access,
            secret,
            require_env("MINIO_GOLD_BUCKET"),
            resolved_prefix,
            require_env("GOLD_SILVER_PATH"),
        )

    @classmethod
    def for_als_recommendations(cls):
        load_env()
        return cls.from_env(prefix=require_env("MINIO_GOLD_ALS_PREFIX"))

    @classmethod
    def for_bpr_recommendations(cls):
        settings = cls.from_env()
        prefix = require_env("MINIO_GOLD_BPR_PREFIX").strip("/")
        for other in (settings.prefix, require_env("MINIO_GOLD_ALS_PREFIX").strip("/"), DEFAULT_LEGACY_KNN_PREFIX):
            if not prefix or not other or prefix == other or prefix.startswith(other + "/") or other.startswith(prefix + "/"):
                raise ValueError("MINIO_GOLD_BPR_PREFIX phải tách biệt với Gold analytics, ALS và Item-KNN cũ.")
        return settings.with_prefix(prefix)

    def delta_uri(self):
        return f"s3://{self.bucket}/{self.prefix}".rstrip("/")

    def with_prefix(self, prefix: str) -> "Settings":
        return Settings(
            self.endpoint,
            self.secure,
            self.access,
            self.secret,
            self.bucket,
            prefix.strip("/"),
            self.silver,
        )

    def client(self):
        return Minio(self.endpoint, access_key=self.access, secret_key=self.secret, secure=self.secure)

    def delta_options(self):
        return {"AWS_ACCESS_KEY_ID": self.access, "AWS_SECRET_ACCESS_KEY": self.secret,
                "AWS_ENDPOINT_URL": ("https://" if self.secure else "http://") + self.endpoint,
                "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": str(not self.secure).lower(),
                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false"}


class GoldCatalog:
    def __init__(
        self,
        settings: Settings,
        *,
        expected_tables: tuple[str, ...] | None = None,
        valid_pipeline_versions: tuple[int, ...] | None = None,
    ):
        self.settings = settings
        self.client = settings.client()
        self.bucket = settings.bucket
        self.prefix = settings.prefix + "/" if settings.prefix else ""
        self.expected_tables = tuple(expected_tables) if expected_tables is not None else None
        self.valid_pipeline_versions = (
            tuple(valid_pipeline_versions) if valid_pipeline_versions is not None else None
        )

    @classmethod
    def for_recommendations(cls, settings: Settings | None = None):
        resolved = settings or Settings.for_als_recommendations()
        return cls(
            resolved,
            expected_tables=RECOMMENDATION_TABLES,
            valid_pipeline_versions=(ALS_PIPELINE_VERSION,),
        )

    def key(self, run, suffix):
        return f"{self.prefix}{run}/{suffix}"

    def manifest(self, run):
        if not RUN_ID.fullmatch(run):
            return None
        try:
            response = self.client.get_object(self.bucket, self.key(run, "_manifest.json"))
        except S3Error as exc:
            if exc.code in MISSING:
                return None
            raise
        try:
            data = json.loads(response.read())
        finally:
            response.close()
            response.release_conn()
        if self.expected_tables is not None:
            if (
                data.get("status") != "succeeded"
                or data.get("run_id") != run
                or set(data.get("tables", {})) != set(self.expected_tables)
            ):
                return None
            if (
                self.valid_pipeline_versions is not None
                and data.get("pipeline_version") not in self.valid_pipeline_versions
            ):
                return None
            return data

        # v4 is Spark; v3 is DuckDB. Both publish the same complete table contract.
        valid_sets = (set(TABLES),) if data.get("pipeline_version") in (3, 4) else (set(DAILY_TABLES), set(LEGACY_TABLES))
        if (data.get("status") != "succeeded" or data.get("run_id") != run
                or set(data.get("tables", {})) not in valid_sets):
            return None
        return data

    def latest(self):
        # Nonrecursive listing returns one prefix per run, including notebook exports.
        try:
            runs = [o.object_name[len(self.prefix):].rstrip("/") for o in
                    self.client.list_objects(self.bucket, prefix=self.prefix) if o.is_dir]
        except S3Error as exc:
            if exc.code in MISSING:
                return None
            raise
        if self.expected_tables is not None:
            expected_set = set(self.expected_tables)
            for run in sorted(runs, reverse=True):
                manifest = self.manifest(run)
                if manifest and set(manifest["tables"]) == expected_set:
                    return manifest
            return None

        previous_daily = None
        for run in sorted(runs, reverse=True):
            manifest = self.manifest(run)
            if manifest and set(manifest["tables"]) == set(TABLES):
                return manifest
            if previous_daily is None and manifest and set(manifest["tables"]) == set(DAILY_TABLES):
                previous_daily = manifest
        return previous_daily

    def ensure_bucket(self):
        if not self.client.bucket_exists(self.bucket):
            try:
                self.client.make_bucket(self.bucket)
            except S3Error as exc:
                if exc.code != "BucketAlreadyOwnedByYou":
                    raise

    def commit(self, manifest):
        body = json.dumps(manifest, ensure_ascii=False).encode("utf-8")
        self.client.put_object(self.bucket, self.key(manifest["run_id"], "_manifest.json"),
                               io.BytesIO(body), len(body), content_type="application/json")

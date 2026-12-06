"""Đọc bảng gợi ý Spark ALS Top-20 từ Delta Lake trên MinIO cho tầng Serving API."""
from __future__ import annotations

import os
from typing import Any

from batch.common.config import DEFAULT_ALS_PREFIX, USER_RECOMMENDATIONS_TABLE
from .catalog import Settings


class DeltaRecommendationStore:
    """Đọc phân trang bảng Delta `user_recommendations` trên MinIO bằng `deltalake` + PyArrow."""

    def __init__(self, settings: Settings | None = None, table_uri: str | None = None) -> None:
        self.settings = settings or Settings.for_als_recommendations()
        if table_uri is not None:
            self.table_uri = table_uri
        else:
            override = (os.getenv("GOLD_ALS_DELTA_PATH") or "").strip()
            if override:
                self.table_uri = override
            else:
                prefix = (os.getenv("MINIO_GOLD_ALS_PREFIX") or self.settings.prefix or DEFAULT_ALS_PREFIX).strip("/")
                self.table_uri = (
                    f"s3://{self.settings.bucket}/{prefix}" if prefix else f"s3://{self.settings.bucket}"
                )

    def _storage_options(self) -> dict[str, str] | None:
        if "://" not in self.table_uri:
            return None
        return self.settings.delta_options()

    def _open_table(self):
        from deltalake import DeltaTable
        from deltalake.exceptions import TableNotFoundError

        uri = self.table_uri.replace("s3a://", "s3://", 1)
        try:
            return DeltaTable(uri, storage_options=self._storage_options())
        except TableNotFoundError:
            return None

    def latest(self) -> dict[str, Any] | None:
        dt = self._open_table()
        if dt is None:
            return None
        dataset = dt.to_pyarrow_dataset()
        total = dataset.count_rows()
        run_id = None
        run_date = None
        generated_at_utc = None
        silver_version = None
        for batch in dataset.to_batches(
            columns=["run_id", "run_date", "generated_at_utc", "silver_version"],
            batch_size=1,
        ):
            if batch.num_rows > 0:
                first = batch.slice(0, 1).to_pylist()[0]
                run_id = first.get("run_id")
                run_date = first.get("run_date")
                generated_at_utc = first.get("generated_at_utc")
                silver_version = first.get("silver_version")
                break
        return {
            "status": "succeeded",
            "algorithm": "spark_als_implicit_7d",
            "run_id": run_id,
            "run_date": run_date,
            "generated_at_utc": generated_at_utc,
            "silver_version": silver_version,
            "delta_version": dt.version(),
            "delta_path": self.table_uri,
            "tables": {
                USER_RECOMMENDATIONS_TABLE: {
                    "path": self.table_uri,
                    "rows": total,
                }
            },
        }

    def manifest(self, run: str | None = None) -> dict[str, Any] | None:
        latest_info = self.latest()
        if latest_info is None:
            return None
        if run is not None and latest_info.get("run_id") != run:
            return None
        return latest_info

    def page(
        self,
        manifest: dict[str, Any],
        table: str,
        offset: int,
        limit: int,
        *,
        user_id: str | None = None,
    ) -> dict[str, Any]:
        if table != USER_RECOMMENDATIONS_TABLE:
            raise KeyError(table)
        dt = self._open_table()
        if dt is None:
            raise FileNotFoundError(f"Delta recommendation table not found: {self.table_uri}")

        import pyarrow.dataset as ds

        dataset = dt.to_pyarrow_dataset()
        predicate = None
        if user_id:
            predicate = ds.field("user_id") == user_id
            total = dataset.count_rows(filter=predicate)
            if total == 0 and user_id != user_id.lower():
                lowered = ds.field("user_id") == user_id.lower()
                lowered_total = dataset.count_rows(filter=lowered)
                if lowered_total > 0:
                    predicate = lowered
                    total = lowered_total
        else:
            total = dataset.count_rows()

        if user_id:
            filtered = dataset.to_table(filter=predicate)
            rows_all = filtered.sort_by([("rank", "ascending")]).to_pylist()
            rows = rows_all[offset : offset + limit]
        else:
            rows = []
            if offset < total:
                skip = offset
                for batch in dataset.to_batches(batch_size=2048):
                    if skip >= batch.num_rows:
                        skip -= batch.num_rows
                        continue
                    rows.extend(batch.slice(skip, limit - len(rows)).to_pylist())
                    skip = 0
                    if len(rows) == limit:
                        break

        return {
            "run_id": manifest.get("run_id"),
            "table": table,
            "offset": offset,
            "limit": limit,
            "total": total,
            "next_offset": offset + len(rows) if offset + len(rows) < total else None,
            "rows": rows,
        }

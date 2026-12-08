"""Read published ALS and BPR recommendation snapshots from Delta Lake."""
from __future__ import annotations

from typing import Any

from batch.common.config import USER_RECOMMENDATIONS_TABLE
from .catalog import Settings


class DeltaRecommendationStore:
    """Đọc phân trang bảng Delta `user_recommendations` trên MinIO bằng `deltalake` + PyArrow."""

    def __init__(self, settings: Settings | None = None, table_uri: str | None = None, *, algorithm="spark_als_implicit_7d") -> None:
        self.settings = settings or Settings.for_als_recommendations()
        self.table_uri = table_uri or self.settings.delta_uri()
        self.algorithm = algorithm

    def _storage_options(self) -> dict[str, str] | None:
        if "://" not in self.table_uri:
            return None
        return self.settings.delta_options()

    def _open_table(self, version=None):
        from deltalake import DeltaTable
        from deltalake.exceptions import TableNotFoundError

        uri = self.table_uri.replace("s3a://", "s3://", 1)
        try:
            return DeltaTable(uri, version=version, storage_options=self._storage_options())
        except TableNotFoundError:
            return None

    def latest(self) -> dict[str, Any] | None:
        dt = self._open_table()
        if dt is None:
            return None
        if self.algorithm == "bpr":
            commit = next(iter(dt.history(1)))
            if commit["version"] != dt.version():
                dt = self._open_table(commit["version"])
            info = {key: commit[key] for key in ("run_id", "generated_at_utc", "model_sha256")}
            info.update({key: commit[key] for key in ("training_epoch", "scores_object") if key in commit})
        else:
            fields = ["run_id", "run_date", "generated_at_utc", "silver_version"]
            rows = dt.to_pyarrow_dataset().head(1, columns=fields).to_pylist()
            info = rows[0] if rows else dict.fromkeys(fields)
        total = dt.to_pyarrow_dataset().count_rows()
        return {
            "status": "succeeded",
            "algorithm": self.algorithm,
            **info,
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
        dt = self._open_table(manifest["delta_version"])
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

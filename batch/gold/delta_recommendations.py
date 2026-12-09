"""Read published ALS and BPR recommendation snapshots from Delta Lake."""
from __future__ import annotations

import threading
import time
from typing import Any

from batch.common.config import USER_RECOMMENDATIONS_TABLE
from .catalog import Settings


class DeltaRecommendationStore:
    """Đọc phân trang bảng Delta `user_recommendations` trên MinIO bằng `deltalake` + PyArrow."""

    # Bảng nhỏ (vài trăm KB) và chỉ đổi mỗi ngày một lần, nhưng mỗi lần mở/đọc Delta trên MinIO là hàng chục
    # lượt gọi S3; qua mạng chậm (Tailscale relay) một request lọc theo user mất ~40 s. API phục vụ nên bật
    # cache_seconds: giữ bản mới nhất (manifest + dữ liệu) trong RAM, quá hạn thì vẫn trả bản giữ và đọc lại ở nền.
    # Mặc định 0 (luôn đọc bản mới nhất), cho job ghi bảng cần biết ngay lần xuất vừa commit.
    SERVING_CACHE_SECONDS = 300

    def __init__(self, settings: Settings | None = None, table_uri: str | None = None, *, algorithm="spark_als_implicit_7d",
                 cache_seconds: float = 0, clock=time.monotonic) -> None:
        self.cache_seconds = cache_seconds
        self.clock = clock
        self._cache: tuple[float, dict[str, Any] | None, Any] | None = None  # (lúc đọc, manifest, dataset)
        self._cache_lock = threading.Lock()
        self._reloading = threading.Event()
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
        cache = self._cache
        if cache is None or self.cache_seconds <= 0:
            cache = self._reload()
        elif self.clock() - cache[0] >= self.cache_seconds and not self._reloading.is_set():
            self._reloading.set()
            threading.Thread(target=self._reload_in_background, daemon=True).start()
        return dict(cache[1]) if cache[1] is not None else None

    def _reload_in_background(self) -> None:
        try:
            self._reload()
        except Exception:  # noqa: BLE001 (MinIO lỗi: giữ bản cũ, lần sau thử lại)
            pass
        finally:
            self._reloading.clear()

    def _reload(self):
        started = self.clock()
        with self._cache_lock:
            # Luồng khác (đọc sẵn lúc khởi động, đọc lại ở nền) vừa đọc xong trong lúc chờ khóa: dùng luôn.
            if self.cache_seconds > 0 and self._cache is not None and self._cache[0] >= started:
                return self._cache
            manifest, dataset = self._read_latest()
            self._cache = (self.clock(), manifest, dataset)
            return self._cache

    def _cached_dataset(self, version):
        cache = self._cache
        if cache is not None and cache[1] is not None and cache[1]["delta_version"] == version:
            return cache[2]
        return None

    def users(self) -> list[str]:
        """Các user có gợi ý trong bản mới nhất (xếp theo tên), để UI cho chọn user."""
        manifest = self.latest()
        if manifest is None:
            raise FileNotFoundError(f"Delta recommendation table not found: {self.table_uri}")
        dataset = self._cached_dataset(manifest["delta_version"])
        if dataset is None:
            dataset = self._open_table(manifest["delta_version"]).to_pyarrow_dataset()
        import pyarrow.compute as pc

        column = dataset.to_table(columns=["user_id"]).column("user_id")
        return sorted(str(user) for user in pc.unique(column).to_pylist() if user)

    def _read_latest(self):
        """(manifest, dataset PyArrow trong RAM) của phiên bản mới nhất, hoặc (None, None) nếu chưa có bảng."""
        dt = self._open_table()
        if dt is None:
            return None, None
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
        import pyarrow.dataset as ds

        dataset = ds.dataset(dt.to_pyarrow_dataset().to_table())
        total = dataset.count_rows()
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
        }, dataset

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
        import pyarrow.dataset as ds

        dataset = self._cached_dataset(manifest["delta_version"])
        if dataset is None:
            dt = self._open_table(manifest["delta_version"])
            if dt is None:
                raise FileNotFoundError(f"Delta recommendation table not found: {self.table_uri}")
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

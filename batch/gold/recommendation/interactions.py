"""Build a sparse user-item matrix from Silver fact_listen rows."""
from __future__ import annotations

from dataclasses import dataclass
from math import log1p
from pathlib import Path
import tempfile
from typing import Any, Iterable, Mapping


@dataclass(frozen=True)
class InteractionMatrix:
    """Sparse matrix plus the stable id mappings required after training."""

    matrix: Any  # scipy.sparse.csr_matrix, kept optional for import-time friendliness
    user_ids: tuple[str, ...]
    item_ids: tuple[str, ...]

    @property
    def num_users(self) -> int:
        return len(self.user_ids)

    @property
    def num_items(self) -> int:
        return len(self.item_ids)


def _value(row: Mapping[str, Any], *names: str) -> Any:
    for name in names:
        if row.get(name) is not None:
            return row[name]
    return None


def build_interaction_matrix(
    rows: Iterable[Mapping[str, Any]],
    *,
    min_play_count: int = 1,
    weight_mode: str = "log1p",
) -> InteractionMatrix:
    """Aggregate Silver rows into a CSR user x item matrix.

    ``fact_listen`` is implicit feedback: every listen is positive feedback.  Repeated
    listens are aggregated and optionally transformed with log1p to reduce very heavy
    listeners' influence.
    """
    try:
        from scipy.sparse import csr_matrix
    except ImportError as exc:  # pragma: no cover - exercised by environment setup
        raise RuntimeError("Cần cài scipy để tạo user-item matrix") from exc

    counts: dict[tuple[str, str], int] = {}
    for row in rows:
        user = _value(row, "user_id", "username", "user")
        item = _value(row, "track_id", "track", "item_id")
        if user is None or item is None:
            continue
        user_key = str(user).strip()
        item_key = str(item).strip()
        if not user_key or not item_key:
            continue
        key = (user_key, item_key)
        counts[key] = counts.get(key, 0) + 1

    counts = {key: value for key, value in counts.items() if value >= min_play_count}
    user_ids = tuple(sorted({user for user, _ in counts}))
    item_ids = tuple(sorted({item for _, item in counts}))
    user_index = {value: index for index, value in enumerate(user_ids)}
    item_index = {value: index for index, value in enumerate(item_ids)}

    rows_idx: list[int] = []
    cols_idx: list[int] = []
    data: list[float] = []
    for (user, item), count in sorted(counts.items()):
        rows_idx.append(user_index[user])
        cols_idx.append(item_index[item])
        if weight_mode == "count":
            data.append(float(count))
        elif weight_mode == "log1p":
            data.append(log1p(count))
        else:
            raise ValueError("weight_mode phải là 'count' hoặc 'log1p'")

    matrix = csr_matrix((data, (rows_idx, cols_idx)), shape=(len(user_ids), len(item_ids)), dtype="float32")
    return InteractionMatrix(matrix=matrix, user_ids=user_ids, item_ids=item_ids)


def read_silver_rows(path: str) -> list[dict[str, Any]]:
    """Read a local Parquet/Delta Silver table into plain rows."""
    try:
        from deltalake import DeltaTable
        table = DeltaTable(path).to_pyarrow_table()
    except Exception:
        try:
            import pyarrow.parquet as pq
            table = pq.read_table(path)
        except Exception as exc:
            raise RuntimeError(f"Không đọc được Silver tại {path}: {exc}") from exc
    return table.to_pylist()


def read_silver_rows_from_minio(storage, *, bucket: str = "silver", prefix: str = "") -> list[dict[str, Any]]:
    """Download a Delta table from MinIO and read it without requiring S3 credentials in Delta."""
    clean_prefix = prefix.strip("/")
    with tempfile.TemporaryDirectory(prefix="recommendation-silver-") as temp_dir:
        root = Path(temp_dir)
        objects = storage.list_objects(bucket, prefix=clean_prefix)
        if not objects:
            raise FileNotFoundError(f"Không tìm thấy Silver trên MinIO: s3://{bucket}/{clean_prefix}")
        downloaded = 0
        for obj in objects:
            name = obj.object_name.strip("/")
            relative = name[len(clean_prefix):].lstrip("/") if clean_prefix and name.startswith(clean_prefix) else name
            if not relative:
                continue
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(storage.get_object_bytes(bucket, obj.object_name))
            downloaded += 1
        if downloaded == 0:
            raise FileNotFoundError(f"Silver prefix rỗng trên MinIO: s3://{bucket}/{clean_prefix}")
        return read_silver_rows(str(root))

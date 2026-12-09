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


# ---------------------------------------------------------------------------
# Đường đọc nhanh: đọc thẳng Delta trên MinIO (chỉ các cột cần) và gom bằng pyarrow.
# Đường cũ (tải cả thư mục Delta về đĩa rồi to_pylist) giữ lại làm dự phòng.
# ---------------------------------------------------------------------------

MATRIX_COLUMNS = ("user_id", "track_id")
METADATA_COLUMNS = ("track_id", "track_name", "artist_name", "album_name", "artist_id", "listened_at")


def delta_storage_options(endpoint: str, access_key: str, secret_key: str, secure: bool) -> dict[str, str]:
    """storage_options cho deltalake đọc MinIO qua giao thức S3."""
    return {
        "AWS_ENDPOINT_URL": f"{'https' if secure else 'http'}://{endpoint}",
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "false" if secure else "true",
    }


def read_silver_table(path: str, columns: Iterable[str], storage_options: Mapping[str, str] | None = None):
    """Đọc bản hiện hành của bảng Delta (local hoặc s3://) thành pyarrow.Table, chỉ các cột `columns`.

    Delta log quyết định file nào còn hiệu lực, nên file đã bị thay thế không bị tải; chỉ đọc các cột cần
    nên dung lượng tải nhỏ hơn nhiều so với tải cả thư mục.
    """
    from deltalake import DeltaTable

    table = DeltaTable(path, storage_options=dict(storage_options) if storage_options else None)
    return table.to_pyarrow_dataset().to_table(columns=list(columns))


def read_silver_table_from_minio(minio_config, *, bucket: str, prefix: str, columns: Iterable[str], storage=None):
    """Đọc Silver trên MinIO; nếu đọc thẳng qua S3 lỗi thì tải thư mục về đĩa như cách cũ."""
    import pyarrow as pa

    columns = list(columns)
    options = delta_storage_options(minio_config.endpoint, minio_config.access_key,
                                    minio_config.secret_key, minio_config.secure)
    try:
        return read_silver_table(f"s3://{bucket}/{prefix.strip('/')}", columns, options)
    except Exception:  # noqa: BLE001 (đọc thẳng không được, ví dụ deltalake thiếu S3: dùng đường cũ)
        if storage is None:
            raise
        rows = read_silver_rows_from_minio(storage, bucket=bucket, prefix=prefix)
        return pa.Table.from_pylist([{name: row.get(name) for name in columns} for row in rows])


def build_interaction_matrix_from_arrow(table, *, min_play_count: int = 1, weight_mode: str = "log1p") -> InteractionMatrix:
    """Giống build_interaction_matrix nhưng gom bằng pyarrow (không tạo dict cho từng lượt nghe).

    Thứ tự user/item và trọng số y hệt bản dùng dict, nên kết quả train không đổi.
    """
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    try:
        from scipy.sparse import csr_matrix
    except ImportError as exc:  # pragma: no cover - exercised by environment setup
        raise RuntimeError("Cần cài scipy để tạo user-item matrix") from exc
    if weight_mode not in {"count", "log1p"}:
        raise ValueError("weight_mode phải là 'count' hoặc 'log1p'")

    users = pc.utf8_trim_whitespace(pc.cast(table["user_id"], pa.string()))
    items = pc.utf8_trim_whitespace(pc.cast(table["track_id"], pa.string()))
    pairs = pa.table({"u": users, "i": items})
    valid = pc.and_(pc.greater(pc.fill_null(pc.utf8_length(users), 0), 0),
                    pc.greater(pc.fill_null(pc.utf8_length(items), 0), 0))
    grouped = pairs.filter(valid).group_by(["u", "i"]).aggregate([("u", "count")])
    grouped = grouped.filter(pc.greater_equal(grouped["u_count"], min_play_count))

    user_ids = tuple(sorted(pc.unique(grouped["u"]).to_pylist()))
    item_ids = tuple(sorted(pc.unique(grouped["i"]).to_pylist()))
    rows_idx = pc.index_in(grouped["u"], value_set=pa.array(user_ids, pa.string())).to_numpy(zero_copy_only=False)
    cols_idx = pc.index_in(grouped["i"], value_set=pa.array(item_ids, pa.string())).to_numpy(zero_copy_only=False)
    counts = grouped["u_count"].to_numpy(zero_copy_only=False).astype("float64")
    data = np.log1p(counts) if weight_mode == "log1p" else counts
    matrix = csr_matrix((data.astype("float32"), (rows_idx, cols_idx)),
                        shape=(len(user_ids), len(item_ids)), dtype="float32")
    return InteractionMatrix(matrix=matrix, user_ids=user_ids, item_ids=item_ids)


def track_metadata_from_arrow(table, track_ids: Iterable[str]) -> dict[str, dict[str, str]]:
    """Tên bài/nghệ sĩ/album mới nhất của các track_id cần hiển thị (để speed không bỏ bài thiếu metadata)."""
    import pyarrow as pa
    import pyarrow.compute as pc

    wanted = pa.array(sorted(set(track_ids)), pa.string())
    if not len(wanted):
        return {}
    # Match the keys used by build_interaction_matrix_from_arrow for older Silver rows.
    track_column = table.schema.get_field_index("track_id")
    table = table.set_column(track_column, "track_id", pc.utf8_trim_whitespace(pc.cast(table["track_id"], pa.string())))
    subset = table.filter(pc.is_in(table["track_id"], value_set=wanted)).sort_by("listened_at")
    names = ["track_name", "artist_name", "album_name", "artist_id"]
    latest = subset.group_by("track_id", use_threads=False).aggregate([(name, "last") for name in names])
    meta: dict[str, dict[str, str]] = {}
    for row in latest.to_pylist():
        meta[row["track_id"]] = {
            "track": row["track_name_last"] or "", "artist": row["artist_name_last"] or "",
            "album": row["album_name_last"] or "", "artist_id": row["artist_id_last"] or "",
        }
    return meta

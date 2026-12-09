"""Bộ chọn file đầu vào và trình đọc dòng streaming an toàn cho Pipeline Bronze -> Silver.

Tuân thủ những điều sau:
- Chỉ chọn file .jsonl.gz đã hoàn tất; bỏ qua file .tmp và thư mục dead_letter.
- Với file producer trên máy (data/producer/runs/<run_id>/events.jsonl), kiểm tra summary.json
  chỉ nhận trạng thái extracted, published hoặc publish_failed.
- Đối chiếu sổ theo dõi processed_files theo khóa (pipeline_version, source_uri, object_version);
  chỉ bỏ qua file đã có trạng thái succeeded.
- Đọc streaming từng dòng (không nạp toàn bộ file giải nén vào RAM) và phát hiện file Gzip hỏng
  để tách riêng vào failed_files, không trộn dòng đọc dở vào đối soát.
"""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import shutil
import tempfile
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator

from batch.datalake.storage import StorageClient

VALID_PRODUCER_RUN_STATUSES = {"extracted", "published", "publish_failed"}
_HASH_CHUNK_BYTES = 64 * 1024


class CorruptedInputFileError(OSError):
    """Ngoại lệ khi file đầu vào (đặc biệt là Gzip) bị hỏng hoặc không đọc hết được."""


@dataclass(frozen=True)
class InputFileSpec:
    """Đặc tả cố định của một file đầu vào được chọn khi bắt đầu job."""

    source_uri: str
    object_version: str
    file_size: int
    etag: str
    is_gzip: bool
    reader: Callable[[], bytes]
    downloader: Callable[[Path], None] | None = None


def _hash_file_streaming(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(_HASH_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest()[:32], size


def select_local_producer_files(
    runs_dir: Path | str,
    pipeline_version: str,
    succeeded_keys: set[tuple[str, str, str]],
) -> list[InputFileSpec]:
    """Chọn các file events.jsonl từ các run đã hoàn tất trong data/producer/runs/."""
    rdir = Path(runs_dir)
    if not rdir.exists():
        return []

    selected: list[InputFileSpec] = []
    for summary_path in sorted(rdir.glob("*/summary.json")):
        run_folder = summary_path.parent
        events_path = run_folder / "events.jsonl"
        if not events_path.is_file():
            continue
        if events_path.name.endswith(".tmp"):
            continue
        try:
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        status = summary.get("status")
        if status not in VALID_PRODUCER_RUN_STATUSES:
            continue

        etag, size = _hash_file_streaming(events_path)
        object_version = f"{etag}:{size}"
        source_uri = f"local://runs/{run_folder.name}/events.jsonl"

        if (pipeline_version, source_uri, object_version) in succeeded_keys:
            continue

        selected.append(
            InputFileSpec(
                source_uri=source_uri,
                object_version=object_version,
                file_size=size,
                etag=etag,
                is_gzip=False,
                reader=lambda p=events_path: p.read_bytes(),
                downloader=lambda dest, p=events_path: shutil.copy2(p, dest),
            )
        )
    return selected


def select_storage_bronze_files(
    storage: StorageClient,
    bucket: str,
    prefix: str,
    pipeline_version: str,
    succeeded_keys: set[tuple[str, str, str]],
) -> list[InputFileSpec]:
    """Chọn các file .jsonl.gz đã hoàn tất trên tầng Bronze (MinIO / S3 / LocalDiskStorage)."""
    objects = storage.list_completed_objects(bucket=bucket, prefix=prefix)
    has_downloader = hasattr(storage, "download_to_file")
    selected: list[InputFileSpec] = []
    for obj in objects:
        source_uri = f"s3a://{bucket}/{obj.object_name.lstrip('/')}"
        object_version = obj.object_version
        if (pipeline_version, source_uri, object_version) in succeeded_keys:
            continue

        downloader = (
            (lambda dest, b=bucket, k=obj.object_name: storage.download_to_file(b, k, dest))
            if has_downloader
            else None
        )
        selected.append(
            InputFileSpec(
                source_uri=source_uri,
                object_version=object_version,
                file_size=obj.size,
                etag=obj.etag,
                is_gzip=obj.object_name.endswith(".jsonl.gz") or obj.object_name.endswith(".gz"),
                reader=lambda b=bucket, k=obj.object_name: storage.get_object_bytes(b, k),
                downloader=downloader,
            )
        )
    return selected


def iter_file_lines(spec: InputFileSpec, scratch_dir: Path | None = None) -> Iterator[tuple[int, bytes]]:
    """Đọc streaming từng dòng của một file đầu vào thành (line_number, raw_line_bytes).

    Không giải nén toàn bộ file vào RAM. Nếu file Gzip bị hỏng ở header, phần thân hoặc
    CRC cuối file, ném CorruptedInputFileError để caller loại toàn bộ file khỏi đối soát.
    """
    tmp_path: Path | None = None
    try:
        if spec.downloader is not None:
            fd, raw_tmp = tempfile.mkstemp(
                prefix="silver_src_",
                suffix=".gz" if spec.is_gzip else ".jsonl",
                dir=str(scratch_dir) if scratch_dir else None,
            )
            import os

            os.close(fd)
            tmp_path = Path(raw_tmp)
            spec.downloader(tmp_path)
            raw_stream = tmp_path.open("rb")
        else:
            raw_stream = io.BytesIO(spec.reader())

        with raw_stream:
            if spec.is_gzip:
                with gzip.GzipFile(fileobj=raw_stream, mode="rb") as gz:
                    for idx, raw_line in enumerate(gz, start=1):
                        yield idx, raw_line.removesuffix(b"\n").removesuffix(b"\r")
            else:
                for idx, raw_line in enumerate(raw_stream, start=1):
                    yield idx, raw_line.removesuffix(b"\n").removesuffix(b"\r")
    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
        raise CorruptedInputFileError(f"Không thể đọc hoặc giải nén file {spec.source_uri}: {exc}") from exc
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def read_file_lines(spec: InputFileSpec) -> list[tuple[int, bytes]]:
    """Đọc toàn bộ một file đầu vào thành danh sách (line_number, raw_line_bytes)."""
    return list(iter_file_lines(spec))

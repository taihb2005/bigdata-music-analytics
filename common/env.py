"""Tiện ích nạp biến môi trường thống nhất và đọc nghiêm ngặt từ file .env tại thư mục gốc dự án."""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_env(path: Path | None = None) -> None:
    """Nạp các biến môi trường chưa tồn tại từ file .env ở gốc dự án."""
    env_path = path if path is not None else PROJECT_ROOT / ".env"
    if not env_path.exists():
        return
    try:
        from dotenv import load_dotenv

        load_dotenv(dotenv_path=env_path)
    except ImportError:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def require_env(key: str, *, allow_empty: bool = False) -> str:
    """Đọc biến môi trường bắt buộc (không dùng fallback)."""
    raw = os.getenv(key)
    if raw is None:
        raise ValueError(f"Missing required environment variable '{key}'. Please define it in .env")
    val = raw.strip()
    if not allow_empty and not val:
        raise ValueError(f"Environment variable '{key}' must not be empty in .env")
    return val


def require_env_int(key: str, *, minimum: int | None = None, maximum: int | None = None) -> int:
    """Đọc biến môi trường số nguyên bắt buộc (không dùng fallback)."""
    raw = require_env(key)
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable '{key}' must be an integer, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"{key} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{key} must be <= {maximum}")
    return value


def require_env_float(
    key: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float:
    """Đọc biến môi trường số thực bắt buộc (không dùng fallback)."""
    raw = require_env(key)
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable '{key}' must be a float, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"{key} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{key} must be <= {maximum}")
    return value


def require_env_bool(key: str) -> bool:
    """Đọc biến môi trường boolean bắt buộc (không dùng fallback)."""
    raw = require_env(key).lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"Environment variable '{key}' must be a boolean, got {raw!r}")

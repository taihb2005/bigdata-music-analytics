"""Distributed lock helper backed by Redis with optional FileLock fallback."""
from __future__ import annotations

from contextlib import contextmanager
import logging
import os
from pathlib import Path
import tempfile
import time
from typing import Any, Iterator
import uuid

from filelock import FileLock
import redis

logger = logging.getLogger(__name__)

_RELEASE_LUA = (
    "if redis.call('get', KEYS[1]) == ARGV[1] then "
    "return redis.call('del', KEYS[1]) "
    "else return 0 end"
)


class LockTimeoutError(TimeoutError):
    """Raised when a distributed lock cannot be acquired before blocking_timeout."""


def _release_redis_lock(client: Any, key: str, token: str) -> None:
    """Release a Redis lock only if the caller still owns its token."""
    try:
        try:
            client.eval(_RELEASE_LUA, 1, key, token)
            return
        except (AttributeError, NotImplementedError, redis.exceptions.ResponseError):
            pass
        current = client.get(key)
        if isinstance(current, bytes):
            current = current.decode("utf-8", errors="replace")
        if current == token:
            client.delete(key)
    except (redis.exceptions.RedisError, OSError) as exc:
        logger.warning("Failed to release Redis lock %s: %s", key, exc)


@contextmanager
def distributed_lock(
    name: str,
    *,
    fallback_path: Path | str | None = None,
    timeout: int = 1800,
    blocking_timeout: float | None = 60,
    redis_url: str | None = None,
    client: Any | None = None,
) -> Iterator[None]:
    """Acquire a cross-node Redis lock with optional FileLock fallback.

    Lock backend resolution:
    - LOCK_BACKEND=redis (default): uses ``redis_url``, ``REDIS_LOCK_URL``, or
      ``AIRFLOW__CELERY__BROKER_URL``. If no Redis URL/client is configured or
      Redis cannot be reached, falls back to ``FileLock`` when
      ``LOCK_FALLBACK_TO_FILE`` is true (default), or raises when false.
    - LOCK_BACKEND=file: always uses ``FileLock`` on ``fallback_path``.
    """
    backend = os.getenv("LOCK_BACKEND", "redis").strip().lower()
    fallback_enabled = os.getenv("LOCK_FALLBACK_TO_FILE", "true").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    url = (
        redis_url
        or os.getenv("REDIS_LOCK_URL")
        or os.getenv("AIRFLOW__CELERY__BROKER_URL")
    )

    if backend == "redis" and (client is not None or url):
        key = f"music:lock:{name}"
        token = uuid.uuid4().hex
        ex = max(1, int(timeout))
        acquired = False
        redis_client = client
        try:
            if redis_client is None:
                redis_client = redis.Redis.from_url(
                    url,
                    decode_responses=True,
                    socket_connect_timeout=3,
                    socket_timeout=5,
                )
                redis_client.ping()

            deadline = (
                None
                if blocking_timeout is None
                else time.monotonic() + max(0.0, float(blocking_timeout))
            )
            while True:
                if redis_client.set(key, token, nx=True, ex=ex):
                    acquired = True
                    break
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise LockTimeoutError(f"Could not acquire Redis distributed lock: {name}")
                    time.sleep(min(0.1, remaining))
                else:
                    time.sleep(0.1)
        except LockTimeoutError:
            raise
        except (redis.exceptions.RedisError, OSError) as exc:
            if not fallback_enabled:
                raise
            logger.warning(
                "Redis distributed lock unavailable (%s); falling back to FileLock for %s",
                exc,
                name,
            )

        if acquired:
            try:
                yield
            finally:
                _release_redis_lock(redis_client, key, token)
            return

    lock_path = (
        Path(fallback_path)
        if fallback_path is not None
        else Path(tempfile.gettempdir()) / f"music_{name.replace(':', '_')}.lock"
    )
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    file_timeout = -1 if blocking_timeout is None else blocking_timeout
    with FileLock(str(lock_path), timeout=file_timeout):
        yield

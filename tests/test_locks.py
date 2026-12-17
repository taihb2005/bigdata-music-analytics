from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from filelock import FileLock, Timeout
import redis

from common.locks import LockTimeoutError, distributed_lock
from tests.fakes import FakeRedis


class _FakeLockRedis(FakeRedis):
    """Extend FakeRedis with minimal ping/set(nx, ex)/eval support for distributed_lock."""

    def ping(self):
        return True

    def set(self, key, value, ex=None, nx=False):
        if nx and key in self.kv and self._alive(self.kv[key]):
            return False
        return super().set(key, value, ex=ex, nx=nx)

    def delete(self, *keys):
        removed = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                removed += 1
        return removed

    def eval(self, script, numkeys, *args):
        key, token = args[0], args[1]
        if self.get(key) == token:
            return self.delete(key)
        return 0


class _BrokenRedis:
    def ping(self):
        raise redis.exceptions.ConnectionError("redis down")

    def set(self, *args, **kwargs):
        raise redis.exceptions.ConnectionError("redis down")


class DistributedLockTests(TestCase):
    def test_redis_lock_acquire_release_and_contention_timeout(self):
        client = _FakeLockRedis()
        with patch.dict(os.environ, {"LOCK_BACKEND": "redis"}, clear=False):
            with distributed_lock("silver_job", client=client, blocking_timeout=0):
                self.assertIn("music:lock:silver_job", client.kv)
                with self.assertRaises(LockTimeoutError):
                    with distributed_lock("silver_job", client=client, blocking_timeout=0):
                        pass
            self.assertNotIn("music:lock:silver_job", client.kv)

    def test_redis_lock_does_not_fallback_on_application_error(self):
        client = _FakeLockRedis()
        with TemporaryDirectory() as tmp:
            fallback = Path(tmp) / "app.lock"
            with patch.dict(
                os.environ,
                {"LOCK_BACKEND": "redis", "LOCK_FALLBACK_TO_FILE": "true"},
                clear=False,
            ):
                with self.assertRaises(RuntimeError):
                    with distributed_lock("job", client=client, fallback_path=fallback, blocking_timeout=0):
                        raise RuntimeError("boom inside lock")
            self.assertNotIn("music:lock:job", client.kv)

    def test_redis_unavailable_falls_back_to_filelock_when_enabled(self):
        with TemporaryDirectory() as tmp:
            fallback = Path(tmp) / "fallback.lock"
            with patch.dict(
                os.environ,
                {
                    "LOCK_BACKEND": "redis",
                    "LOCK_FALLBACK_TO_FILE": "true",
                    "REDIS_LOCK_URL": "redis://localhost:6379/1",
                },
                clear=False,
            ):
                with patch("common.locks.redis.Redis.from_url", return_value=_BrokenRedis()):
                    with FileLock(str(fallback)):
                        with self.assertRaises(Timeout):
                            with distributed_lock("job", fallback_path=fallback, blocking_timeout=0):
                                pass

    def test_redis_unavailable_raises_when_fallback_disabled(self):
        with TemporaryDirectory() as tmp:
            fallback = Path(tmp) / "fallback.lock"
            with patch.dict(
                os.environ,
                {
                    "LOCK_BACKEND": "redis",
                    "LOCK_FALLBACK_TO_FILE": "false",
                    "REDIS_LOCK_URL": "redis://localhost:6379/1",
                },
                clear=False,
            ):
                with patch("common.locks.redis.Redis.from_url", return_value=_BrokenRedis()):
                    with self.assertRaises(redis.exceptions.ConnectionError):
                        with distributed_lock("job", fallback_path=fallback, blocking_timeout=0):
                            pass

    def test_file_backend_uses_filelock(self):
        with TemporaryDirectory() as tmp:
            fallback = Path(tmp) / "direct.lock"
            with patch.dict(os.environ, {"LOCK_BACKEND": "file"}, clear=False):
                with FileLock(str(fallback)):
                    with self.assertRaises(Timeout):
                        with distributed_lock("job", fallback_path=fallback, blocking_timeout=0):
                            pass

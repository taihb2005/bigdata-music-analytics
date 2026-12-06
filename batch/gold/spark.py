"""Spark runtime for reading Silver snapshots and producing Gold reports within the shared batch RAM budget."""
from __future__ import annotations

import os

from batch.common.spark import session as common_session
from batch.common.spark import spark_uri


def engine():
    value = os.getenv("BATCH_ENGINE", "spark").lower()
    if value not in ("spark", "legacy"):
        raise ValueError("BATCH_ENGINE must be spark or legacy")
    return value


def session(app_name, *, endpoint=None, access=None, secret=None, secure=False, shuffle_partitions=None):
    return common_session(
        app_name,
        endpoint=endpoint,
        access=access,
        secret=secret,
        secure=secure,
        shuffle_partitions=shuffle_partitions,
    )

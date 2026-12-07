"""TTL của các bảng HBase tăng theo thời gian (stream/storage/hbase_store.py)."""
from __future__ import annotations

import io
import os
import unittest
from contextlib import redirect_stdout
from unittest import mock

from stream.storage.hbase_store import NO_TTL, TABLE_FAMILIES, TTL_TABLES, HBaseStore, table_families

DAYS_30 = 30 * 86400


class _Table:
    def __init__(self, families: dict) -> None:
        self._families = families

    def families(self) -> dict:
        return self._families


class _Connection:
    """Giả lập happybase: families() trả descriptor, như happybase thật."""

    def __init__(self, existing: dict[str, dict] | None = None) -> None:
        self.existing = existing or {}
        self.created: dict[str, dict] = {}

    def tables(self):
        return [name.encode() for name in self.existing]

    def table(self, name):
        return _Table(self.existing[name])

    def create_table(self, name, families):
        self.created[name] = families

    def close(self):
        pass


def _descriptors(table: str, ttl: int) -> dict:
    return {f"{family}:".encode(): {"time_to_live": ttl, "max_versions": 3} for family in TABLE_FAMILIES[table]}


class HBaseTtlTests(unittest.TestCase):
    def test_default_ttl_only_on_growing_tables(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("HBASE_EVENT_TTL_DAYS", None)
            families = table_families()
        for table, columns in families.items():
            for options in columns.values():
                if table in TTL_TABLES:
                    self.assertEqual(options["time_to_live"], DAYS_30)
                else:
                    self.assertNotIn("time_to_live", options)

    def test_zero_days_disables_ttl(self) -> None:
        with mock.patch.dict(os.environ, {"HBASE_EVENT_TTL_DAYS": "0"}):
            families = table_families()
        self.assertTrue(all("time_to_live" not in o for c in families.values() for o in c.values()))

    def test_new_tables_are_created_with_ttl(self) -> None:
        connection = _Connection()
        with redirect_stdout(io.StringIO()):
            alter = HBaseStore(connection=connection).ensure_tables()
        self.assertEqual(alter, [])
        self.assertEqual(set(connection.created), set(TABLE_FAMILIES))
        self.assertEqual(connection.created["fact_listen"]["d"]["time_to_live"], DAYS_30)
        self.assertNotIn("time_to_live", connection.created["music_user_profile"]["profile"])

    def test_existing_table_without_ttl_gets_alter_commands(self) -> None:
        existing = {table: _descriptors(table, NO_TTL) for table in TABLE_FAMILIES}
        existing["music_late_events"] = _descriptors("music_late_events", DAYS_30)  # đã đúng
        out = io.StringIO()
        with redirect_stdout(out):
            alter = HBaseStore(connection=_Connection(existing)).ensure_tables()
        self.assertIn("alter 'fact_listen', {NAME => 'd', TTL => 2592000}", alter)
        self.assertEqual({cmd.split("'")[1] for cmd in alter},
                         {"music_scrobble_events", "fact_listen", "music_user_metrics_realtime"})
        self.assertIn("docker exec -i hbase hbase shell", out.getvalue())

    def test_missing_family_still_raises(self) -> None:
        existing = {table: _descriptors(table, DAYS_30) for table in TABLE_FAMILIES}
        existing["fact_listen"] = {}
        with self.assertRaises(RuntimeError):
            HBaseStore(connection=_Connection(existing)).ensure_tables()


if __name__ == "__main__":
    unittest.main()

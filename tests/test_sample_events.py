"""Dữ liệu mẫu của speed (gen_sample_events + replay) phải giống message thật của producer batch."""
from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from stream.common.bronze_event import bronze_event_id, event_username, is_bronze_event
from stream.producer.replay_scrobbles import prepare_event, shift_to_now_offset
from stream.tools.gen_sample_events import generate

NOW = 1_800_000_000


def _batch_schema():
    if not (importlib.util.find_spec("jsonschema") and importlib.util.find_spec("requests")):
        return None
    from batch.bronze.producer import schema

    return schema


class SampleEventTests(unittest.TestCase):
    def setUp(self) -> None:
        self.events = generate(users=4, events=60, days=3, seed=5, end_ts=NOW)

    def test_events_are_batch_messages(self) -> None:
        for event in self.events:
            self.assertTrue(is_bronze_event(event))
            self.assertEqual(event["source"], "demo")
            self.assertNotIn("user", event)
            uts = int(event["scrobble_event"]["date"]["uts"])
            self.assertEqual(event["trigger_time"] % 3600, 0)
            self.assertTrue(event["trigger_time"] - 3600 <= uts < event["trigger_time"])

    @unittest.skipUnless(_batch_schema(), "cần jsonschema và requests (batch/requirements.txt)")
    def test_matches_batch_json_schema_and_event_id(self) -> None:
        schema = _batch_schema()
        for event in self.events:
            schema.VALIDATOR.validate(event)
            scrobble = event["scrobble_event"]
            self.assertEqual(event["event_id"], schema.event_identity(event_username(event), scrobble))

    @unittest.skipUnless(_batch_schema(), "cần jsonschema và requests (batch/requirements.txt)")
    def test_bronze_event_id_matches_producer_with_unicode_and_missing_album(self) -> None:
        schema = _batch_schema()
        raw = {"name": "Lạc Trôi", "artist": {"#text": "Sơn Tùng M-TP"}, "album": {"#text": None},
               "date": {"uts": "1700000000"}}
        normalized = {"name": "Lạc Trôi", "artist": {"name": "Sơn Tùng M-TP"}, "album": {"name": None},
                      "date": {"uts": "1700000000"}}
        self.assertEqual(bronze_event_id("ALICE", normalized), schema.event_identity("ALICE", raw))

    def test_shift_to_now_keeps_trigger_window_and_recomputes_event_id(self) -> None:
        event = self.events[0]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log.jsonl"
            path.write_text("".join(json.dumps(e) + "\n" for e in self.events), encoding="utf-8")
            offset = shift_to_now_offset(path, now=NOW + 86400)
        moved = prepare_event(event, offset)
        uts = int(moved["scrobble_event"]["date"]["uts"])
        self.assertEqual(uts, int(event["scrobble_event"]["date"]["uts"]) + offset)
        self.assertEqual(moved["trigger_time"], (uts // 3600 + 1) * 3600)
        old_delay = datetime.fromisoformat(event["ingested_at"]).timestamp() - event["trigger_time"]
        new_delay = datetime.fromisoformat(moved["ingested_at"]).timestamp() - moved["trigger_time"]
        self.assertEqual(new_delay, old_delay)
        self.assertEqual(moved["event_id"], bronze_event_id(event_username(moved), moved["scrobble_event"]))
        self.assertNotEqual(moved["event_id"], event["event_id"])
        self.assertEqual(prepare_event(event)["event_id"], event["event_id"])  # không dời thì giữ nguyên id


class ProducerRunsReplayTests(unittest.TestCase):
    def test_directory_merges_runs_dedupes_and_sorts(self) -> None:
        events = generate(users=3, events=20, days=1, seed=9, end_ts=NOW)
        late, early = events[10:], events[:10]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, chunk in (("run_b", late), ("run_a", early + late[:3])):  # run_a chồng 3 event với run_b
                (root / name).mkdir()
                (root / name / "events.jsonl").write_text(
                    "".join(json.dumps(e) + "\n" for e in chunk), encoding="utf-8")
                (root / name / "dead_letter.jsonl").write_text(json.dumps({"bad": True}) + "\n", encoding="utf-8")
            from stream.producer.replay_scrobbles import iter_events

            merged = list(iter_events(root))
            self.assertEqual([e["event_id"] for e in merged], [e["event_id"] for e in events])
            self.assertEqual(len(list(iter_events(root, limit=5))), 5)
            self.assertEqual(shift_to_now_offset(root, now=NOW + 100),
                             NOW + 100 - int(events[-1]["scrobble_event"]["date"]["uts"]))


class LiveReplayTests(unittest.TestCase):
    def test_last_minutes_keeps_tail_sorted(self) -> None:
        from stream.producer.replay_scrobbles import last_minutes

        events = generate(users=3, events=40, days=1, seed=3, end_ts=NOW)
        tail = last_minutes(list(reversed(events)), 120)
        uts = [int(e["scrobble_event"]["date"]["uts"]) for e in tail]
        last = max(int(e["scrobble_event"]["date"]["uts"]) for e in events)
        self.assertEqual(uts, sorted(uts))
        self.assertTrue(tail and all(value > last - 7200 for value in uts))
        self.assertEqual(len(last_minutes(events, 0)), len(events))

    def test_live_schedule_listen_time_equals_send_time_and_not_late(self) -> None:
        from stream.processing.pipeline import event_delay_seconds
        from stream.producer.replay_scrobbles import last_minutes, live_schedule

        events = last_minutes(generate(users=3, events=40, days=1, seed=3, end_ts=NOW), 0)
        start = NOW + 5000
        schedule = list(live_schedule(events, start, speed=2))
        first = int(events[0]["scrobble_event"]["date"]["uts"])
        self.assertEqual(schedule[0][2], start)
        for event, offset, send_at in schedule:
            uts = int(event["scrobble_event"]["date"]["uts"])
            self.assertAlmostEqual(send_at, start + (uts - first) / 2)
            moved = prepare_event(event, offset)
            self.assertEqual(int(moved["scrobble_event"]["date"]["uts"]), int(send_at))
            moved["ingested_at"] = datetime.fromtimestamp(send_at, tz=timezone.utc).isoformat()
            self.assertEqual(event_delay_seconds(moved), 0)


class BronzeReplayTests(unittest.TestCase):
    def _full_event(self, **kwargs) -> dict:
        from tests.test_bronze_event import bronze_event

        event = bronze_event(**kwargs)
        # Thêm các trường nặng mà speed không dùng, như message thật của producer.
        event["track_metadata"]["wiki"] = {"content": "x" * 5000}
        event["artist_metadata"]["bio"] = {"content": "y" * 5000}
        event["album_metadata"]["tracks"]["track"] = [{"name": f"t{i}"} for i in range(30)]
        return event

    def test_slim_event_gives_same_fact_listen_and_is_much_smaller(self) -> None:
        from stream.common.bronze_event import slim_event
        from stream.common.fact_listen import to_fact_listen

        event = self._full_event()
        slim = slim_event(event)
        self.assertEqual(to_fact_listen(slim, now=1), to_fact_listen(event, now=1))
        self.assertLess(len(json.dumps(slim)), len(json.dumps(event)) / 5)
        self.assertNotIn("album_metadata", slim)

    def test_build_replay_file_dedupes_sorts_and_skips_bad_lines(self) -> None:
        import gzip

        from stream.tools.fetch_bronze import build_replay_file

        early, late = self._full_event(uts=1_700_000_000, track="A"), self._full_event(uts=1_700_000_500, track="B")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = []
            for name, rows in (("p0.jsonl.gz", [late, early]), ("p1.jsonl.gz", [early])):  # early bị trùng
                path = root / name
                with gzip.open(path, "wt", encoding="utf-8") as handle:
                    handle.write("".join(json.dumps(r) + "\n" for r in rows) + "không phải json\n")
                files.append(path)
            out = root / "replay.jsonl"
            stats = build_replay_file(files, out)
            rows = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([r["event_id"] for r in rows], [early["event_id"], late["event_id"]])
        self.assertEqual(stats["unique"], 2)
        self.assertEqual(stats["duplicates"], 1)


class KafkaSourcesTests(unittest.TestCase):
    def test_demo_source_on_another_cluster(self) -> None:
        from argparse import Namespace

        from stream.processing.spark_speed_layer import kafka_sources

        args = Namespace(bootstrap_servers="100.72.238.14:9092", topic="events.bronze.lastfm",
                         starting_offsets="latest", demo_bootstrap_servers="kafka:9094",
                         demo_topic="events.demo.lastfm", demo_starting_offsets="earliest")
        self.assertEqual(kafka_sources(args), [
            ("100.72.238.14:9092", ["events.bronze.lastfm"], "latest"),
            ("kafka:9094", ["events.demo.lastfm"], "earliest"),
        ])
        args.demo_bootstrap_servers = ""
        self.assertEqual(len(kafka_sources(args)), 1)


if __name__ == "__main__":
    unittest.main()

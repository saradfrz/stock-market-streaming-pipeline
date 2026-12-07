import gzip
import json
import os
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, Mock, call, patch

import main
from settings import SYMBOL
from source import capture
from session import producer, DURATION, INTERVALS, INTERVAL_SECONDS
from session_launcher import launch
from source.feed import instant
from session import build as session_build

ORIGIN = instant("2026-12-02T15:00:00Z")


def event(second):
    return {"symbol": SYMBOL, "trade": {"t": (ORIGIN + timedelta(seconds=second)).isoformat().replace("+00:00", "Z"),
            "i": second + 1, "x": "V", "p": 101.0, "s": 3}}


class SessionChecks(unittest.TestCase):
    def test_capture_and_paced_playback(self):
        events = [event(t) for t in (0, 179, 180, 540, 719)]
        container = Mock()
        blob = container.get_blob_client.return_value
        stored = {}
        def save(stream, metadata, overwrite):
            stored["body"] = stream.read()
            blob.get_blob_properties.return_value.metadata = metadata
        blob.upload_blob.side_effect = save
        blob.download_blob.return_value.readinto.side_effect = lambda out: out.write(stored["body"])
        container.list_blobs.return_value = [type("Blob", (), {"name": capture.PREFIX + ORIGIN.strftime(capture.FILENAME)})()]
        with patch.object(capture.archive, "bucket", return_value=container), patch.object(
                capture.feed, "events", return_value=[json.dumps(e).encode() for e in events]) as feed:
            capture.save(ORIGIN + DURATION)
            feed.assert_called_once_with(ORIGIN, ORIGIN + DURATION)
            self.assertEqual(gzip.decompress(stored["body"]).count(b"\n"), 5)
        clock = [0]
        intervals = []
        def emit(events):
            intervals.append([json.loads(e) for e in events])
        with tempfile.TemporaryDirectory() as tmp, patch.object(producer, "STATUS", Path(tmp)), \
                patch.object(capture.archive, "bucket", return_value=container), \
                patch.dict(os.environ, SESSION_MODE="historical", SESSION_ID="test"), \
                patch.object(producer, "publish", emit), patch.object(producer.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(producer, "wait_until", side_effect=lambda t: clock.__setitem__(0,t)):
            (Path(tmp) / "ready").touch()
            producer.run()
            self.assertTrue(all((Path(tmp) / f"interval-{n}").exists() for n in range(1, INTERVALS + 1)))
        self.assertEqual(clock[0], DURATION.total_seconds())
        expected = [0] * INTERVALS
        for second in (0, 179, 180, 540, 719):
            expected[second // INTERVAL_SECONDS] += 1
        self.assertEqual([len(batch) for batch in intervals], expected)
        self.assertTrue(all(e["interval"] == n and e["run_id"] == "test"
                            for n, batch in enumerate(intervals, 1) for e in batch))

    def test_live_session_publishes_one_unbounded_stream_without_intervals(self):
        events = iter([{"symbol": SYMBOL, "trade": {"i": 1}}, {"symbol": SYMBOL, "trade": {"i": 2}}])
        published = []
        live = MagicMock()
        live.__enter__ = Mock(return_value=lambda: events)
        live.__exit__ = Mock(return_value=False)
        with tempfile.TemporaryDirectory() as tmp, patch.object(producer, "STATUS", Path(tmp)), \
                patch.object(producer, "live", return_value=live), \
                patch.dict(os.environ, SESSION_MODE="live", SESSION_ID="test"), \
                patch.object(producer, "publish",
                             side_effect=lambda items: published.extend(json.loads(item) for item in items)) as send:
            (Path(tmp) / "ready").touch()
            producer.run()
        send.assert_called_once()
        self.assertEqual([item["trade"]["i"] for item in published], [1, 2])
        self.assertTrue(all(item["run_id"] == "test" for item in published))
        self.assertFalse(any(Path(tmp).glob("interval-*")))

    def test_live_spark_starts_bronze_silver_and_gold_continuously(self):
        bronze_source, silver_source = Mock(), Mock()
        spark = Mock()
        spark.readStream.format.return_value.load.side_effect = [bronze_source, silver_source]
        spark.streams.awaitAnyTermination.side_effect = RuntimeError("test stream stopped")
        paths = {"data": "data-root", "checkpoints": "checkpoint-root"}
        rows, raw_silver, gold = Mock(), Mock(), Mock()
        clean, time_windows = Mock(return_value=raw_silver), Mock(return_value=gold)
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(session_build, "STATUS", Path(tmp)), \
                patch.object(session_build, "start_stream") as start_stream, \
                patch.object(session_build, "drain") as drain:
            with self.assertRaisesRegex(RuntimeError, "test stream stopped"):
                session_build.run_continuous(
                    spark, paths, Mock(return_value=rows), clean, time_windows)
            self.assertTrue((Path(tmp) / "ready").exists())

        self.assertEqual(start_stream.call_args_list, [
            call(rows, paths, "bronze"),
            call(raw_silver, paths, "silver"),
            call(gold, paths, "gold_streaming", output_mode="complete"),
        ])
        drain.assert_not_called()
        spark.streams.awaitAnyTermination.assert_called_once_with()

    def test_session_job_shapes(self):
        from scripts import cluster, monitor
        for mode in ("live", "historical", "download-history"):
            with self.subTest(mode=mode), patch.object(cluster, "kube", return_value='{"metadata":{"uid":"abc"}}') as kube, patch.object(monitor, "observe") as observe, patch("session_launcher.clear_finished"), patch("session_launcher.prepare_capture", return_value="test.jsonl.gz"):
                launch(mode, ORIGIN)
                obj = json.loads(kube.call_args.kwargs["data"])
                pod = obj["spec"]["template"]["spec"]
                self.assertEqual("alpaca-env" in str(pod), mode != "historical")
                self.assertEqual(len(pod["containers"]), 1 if mode == "download-history" else 2)
                self.assertEqual("activeDeadlineSeconds" in obj["spec"], mode != "live")
                observe.assert_called_once_with("market-session", "abc", mode == "download-history")

    def test_ctrl_c_deletes_the_continuous_live_job(self):
        from scripts import cluster, monitor
        with patch.object(cluster, "kube", return_value='{"metadata":{"uid":"abc"}}') as kube, \
                patch.object(cluster, "alpaca_credentials"), \
                patch.object(monitor, "observe", side_effect=KeyboardInterrupt), \
                patch("session_launcher.clear_finished"):
            launch("live", ORIGIN)
        self.assertEqual(kube.call_args.args[:3], ("delete", "job", "market-session"))
        self.assertIn("--wait=true", kube.call_args.args)

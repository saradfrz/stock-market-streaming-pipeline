import gzip
import json
import os
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import main
from settings import SYMBOL
from source import capture
from session import producer
from session_launcher import launch
from source.feed import instant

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
            capture.save(ORIGIN + timedelta(minutes=12))
            feed.assert_called_once_with(ORIGIN, ORIGIN + timedelta(minutes=12))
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
            self.assertTrue(all((Path(tmp) / f"interval-{n}").exists() for n in range(1, 5)))
        self.assertEqual(clock[0], 720)
        self.assertEqual([len(batch) for batch in intervals], [2, 1, 0, 2])
        self.assertTrue(all(e["interval"] == n and e["run_id"] == "test"
                            for n, batch in enumerate(intervals, 1) for e in batch))

    def test_empty_live_session_completes_four_intervals(self):
        from unittest.mock import MagicMock
        clock = [0.0]
        control = iter([[{"T":"success","msg":"connected"}], [{"T":"success","msg":"authenticated"}],
                        [{"T":"subscription","trades":[SYMBOL]}]])
        def recv(timeout):
            message = next(control, None)
            if message is not None:
                return json.dumps(message)
            clock[0] += timeout
            raise TimeoutError()
        socket = MagicMock()
        socket.__enter__.return_value.recv.side_effect = recv
        batches = []
        with tempfile.TemporaryDirectory() as tmp, patch.object(producer, "STATUS", Path(tmp)), \
                patch("websockets.sync.client.connect", return_value=socket), \
                patch.dict(os.environ, SESSION_MODE="live", SESSION_ID="test", ALPACA_API_KEY="key", ALPACA_API_SECRET="secret"), \
                patch.object(producer, "publish", side_effect=lambda items: batches.append(list(items))), \
                patch.object(producer.time, "monotonic", side_effect=lambda: clock[0]):
            (Path(tmp) / "ready").touch()
            producer.run()
        self.assertEqual(batches, [[], [], [], []])
        self.assertEqual(clock[0], 720)

    def test_session_job_shapes(self):
        from scripts import cluster, monitor
        for mode in ("live", "historical", "download-history"):
            with self.subTest(mode=mode), patch.object(cluster, "kube", return_value='{"metadata":{"uid":"abc"}}') as kube, patch.object(monitor, "observe") as observe, patch("session_launcher.clear_finished"):
                launch(mode, ORIGIN)
                obj = json.loads(kube.call_args.kwargs["data"])
                pod = obj["spec"]["template"]["spec"]
                self.assertEqual("alpaca-env" in str(pod), mode != "historical")
                self.assertEqual(len(pod["containers"]), 1 if mode == "download-history" else 2)
                observe.assert_called_once_with("market-session", "abc", mode == "download-history")

class IntervalExportChecks(unittest.TestCase):
    def test_csv_membership_duplicate_replay_and_header_only_interval(self):
        import csv
        try:
            from pyspark.sql import SparkSession
        except ImportError:
            self.skipTest("install pyspark==3.5.3")
        from silver.build import clean
        from session.build import interval_bars, write_csv
        spark = SparkSession.builder.master("local[2]").appName("interval-export-check").config(
            "spark.sql.shuffle.partitions", 1).config("spark.ui.enabled", "false").config(
            "spark.sql.session.timeZone", "UTC").getOrCreate()
        try:
            raw = spark.createDataFrame([(json.dumps(dict(event(t), run_id=run, interval=n)),)
                for run, n, t in [("old",1,0), ("new",1,0), ("new",1,0), ("new",2,180), ("old",1,45)]], ["payload"])
            silver = clean(raw)
            blob = Mock()
            files = []
            def capture(path):
                with open(path, newline="") as f:
                    files.append(list(csv.reader(f)))
            blob.uploadFromFile.side_effect = capture
            for n in range(1, 5):
                write_csv(interval_bars(raw, silver, "new", n), blob)
            self.assertEqual([len(content) - 1 for content in files], [1,1,0,0])
            header, values = files[0]
            self.assertEqual(values[header.index("trade_count")], "1")
            self.assertEqual(values[header.index("volume")], "3")
        finally:
            spark.stop()

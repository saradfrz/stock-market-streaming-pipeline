import gzip
import json
import os
import tempfile
import unittest
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import lab
import history_s3
from session import producer
from session_launcher import launch
from source.feed import instant

ORIGIN = instant("2026-12-02T15:00:00Z")


def event(second):
    return {"symbol": "NVDA", "trade": {"t": (ORIGIN + timedelta(seconds=second)).isoformat().replace("+00:00", "Z"),
            "i": second + 1, "x": "V", "p": 101.0, "s": 3}}


class SessionChecks(unittest.TestCase):
    def test_s3_download_and_paced_playback(self):
        events = [event(t) for t in (0, 179, 180, 540, 719)]
        response = Mock()
        with patch("boto3.client") as aws, patch.object(history_s3.feed, "events",
                return_value=[json.dumps(e).encode() for e in events]):
            def save(**kw):
                self.assertEqual(kw["Bucket"], "lab")
                response.content = kw["Body"].read()
            aws.return_value.put_object.side_effect = save
            history_s3.save("s3://lab/archive", ORIGIN)
            history_s3.read_url("s3://lab/archive", ORIGIN)
            key = aws.return_value.put_object.call_args.kwargs["Key"]
            self.assertEqual(aws.return_value.head_object.call_args.kwargs["Key"], key)
        self.assertEqual(gzip.decompress(response.content).count(b"\n"), 5)
        clock = [0]
        intervals = []
        def emit(events):
            intervals.append([json.loads(e) for e in events])
        @contextmanager
        def get(*args, **kwargs):
            response.status_code = 200
            response.iter_content.return_value = [response.content]
            yield response
        with tempfile.TemporaryDirectory() as tmp, patch.object(producer, "STATUS", Path(tmp)), \
                patch("requests.get", get), patch.object(Path, "read_text", return_value="https://bucket.test/object"), \
                patch.dict(os.environ, SESSION_MODE="historical", SESSION_ID="test", SESSION_START=ORIGIN.isoformat()), \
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
                        [{"T":"subscription","trades":["NVDA"]}]])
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

    def test_historical_job_scopes_s3_secret_to_producer(self):
        import base64
        from scripts import cluster
        specs = {"bronze": cluster.job_spec("bronze", [], "v"),
                 "replay": cluster.job_spec("producer", ["replay", "x"], "v")}
        encoded = base64.b64encode(json.dumps(specs).encode()).decode()
        with patch.object(cluster, "kube", side_effect=["", "v", encoded, '{"metadata":{"uid":"abc"}}', ""]) as kube, \
                patch.object(cluster, "apply") as apply:
            launch("historical", ORIGIN, "private-link")
        job = json.loads(kube.call_args_list[3].kwargs["data"])
        self.assertNotIn("private-link", json.dumps(job))
        self.assertNotIn("alpaca-env", json.dumps(job))
        spark, source = job["spec"]["template"]["spec"]["containers"]
        self.assertNotIn("/run/history", str(spark))
        self.assertIn("/run/history", str(source))
        self.assertEqual(apply.call_args.args[0]["metadata"]["ownerReferences"][0]["uid"], "abc")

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

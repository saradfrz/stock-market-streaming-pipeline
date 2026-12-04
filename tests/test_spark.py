import json
import tempfile
import unittest
from pathlib import Path
import main
from settings import SYMBOL

try:
    from pyspark.sql import SparkSession
except ImportError:
    SparkSession = None


@unittest.skipUnless(SparkSession, "install pyspark==3.5.3 to run local Spark integration")
class StreamingExample(unittest.TestCase):
    def test_restart_overlap_late_trade_and_window(self):
        from silver.build import clean
        from gold.build import windows
        spark = SparkSession.builder.master("local[2]").appName("market-check").config(
            "spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")

        def event(i):
            return json.dumps({"symbol": SYMBOL, "trade": {"t": f"2026-01-05T15:00:00.{i:09d}Z",
                               "i": i, "x": "V", "p": i, "s": i}})

        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                landing = root / "input"
                landing.mkdir()

                def drain():
                    raw = spark.readStream.text(str(landing)).withColumnRenamed("value", "payload")
                    clean(raw).writeStream.format("parquet").option("checkpointLocation", str(root / "cp")).trigger(
                        availableNow=True).start(str(root / "silver")).awaitTermination()
                    return spark.read.parquet(str(root / "silver"))

                (landing / "a").write_text("\n".join([event(i) for i in range(2, 12)] + ["{", event(0)]))
                rows = windows(drain()).collect()
                self.assertEqual([(r.trade_id, float(r.mean_10)) for r in rows], [(11, 6.5)])
                (landing / "b").write_text("\n".join([event(1), event(11), event(1)]))
                silver = drain()
                self.assertEqual(silver.count(), 11)
                rows = windows(silver).orderBy("trade_id").collect()
                self.assertAlmostEqual(float(rows[0].vwap), 7.0)
                self.assertAlmostEqual(float(rows[1].vwap), 505 / 65, places=5)
                self.assertEqual([int(key[2]) for key in json.loads(rows[1].window_keys)], list(range(2, 12)))
                self.assertEqual([(r.trade_id, float(r.mean_10), r.open, r.high, r.low, r.close) for r in rows],
                                 [(10, 5.5, 1, 10, 1, 10), (11, 6.5, 2, 11, 2, 11)])
        finally:
            spark.stop()

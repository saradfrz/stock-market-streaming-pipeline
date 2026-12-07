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
    def test_silver_restart_validation_and_deduplication(self):
        from silver.build import clean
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
                self.assertEqual(drain().count(), 10)
                (landing / "b").write_text("\n".join([event(1), event(11), event(1)]))
                silver = drain()
                self.assertEqual(silver.count(), 11)
        finally:
            spark.stop()

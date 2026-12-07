import tempfile
import unittest
from pathlib import Path
import main

try:
    from pyspark.sql import SparkSession, functions as F
except ImportError:
    SparkSession = None


@unittest.skipUnless(SparkSession, "install pyspark==3.5.3 to run local Spark integration")
class NativeGold(unittest.TestCase):
    def test_window_overlap_restart_and_late_replay(self):
        from gold.build import time_windows
        spark = (SparkSession.builder.master("local[2]").appName("native-gold-test")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "1")
                 .config("spark.ui.enabled", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                source = root / "source"
                source.mkdir()
                schema = "symbol string, event_time_raw string, trade_id long, exchange string, price decimal(20,8), size long"
                def run():
                    trades = (spark.readStream.schema(schema).json(str(source))
                              .withColumn("event_time", F.to_timestamp("event_time_raw")))
                    frame = time_windows(trades)
                    self.assertTrue(frame.isStreaming)
                    # Complete output with a restartable file-backed source and state.
                    query = (frame.writeStream.outputMode("complete")
                             .option("checkpointLocation", str(root / "checkpoint"))
                             .foreachBatch(lambda batch, _: batch.write.mode("overwrite").parquet(str(root / "output")))
                             .trigger(availableNow=True).start())
                    query.awaitTermination()
                    return spark.read.parquet(str(root / "output"))
                (source / "first.json").write_text('{"symbol":"NVDA","event_time_raw":"2026-01-05T15:00:20Z","trade_id":2,"exchange":"V","price":20,"size":3}\n')
                initial = run()
                self.assertEqual(initial.count(), 4)
                (source / "second.json").write_text('{"symbol":"NVDA","event_time_raw":"2026-01-05T15:00:05Z","trade_id":1,"exchange":"V","price":10,"size":1}\n')
                result = run()
                row = result.filter(F.col("window_start") == F.to_timestamp(F.lit("2026-01-05 15:00:00"))).first()
                self.assertEqual(row.trade_count, 2)
                self.assertEqual(row.volume, 4)
                self.assertEqual(float(row.vwap), 17.5)
                self.assertEqual(float(row.open), 10)
                self.assertEqual(float(row.close), 20)
        finally:
            spark.stop()

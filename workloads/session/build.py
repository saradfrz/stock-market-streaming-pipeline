"""Run continuous live streams or drain a finite historical replay."""
import os
import time
from pathlib import Path
from common import drain, start_stream

STATUS = Path("/session-status")


def run_continuous(spark, paths, kafka_rows, clean, time_windows):
    """Keep the live Bronze, Silver, and Gold queries active concurrently."""
    rows = kafka_rows(spark)
    start_stream(rows, paths, "bronze")
    raw = spark.readStream.format("delta").load(paths["data"] + "/bronze")
    silver = clean(raw)
    start_stream(silver, paths, "silver")
    clean_silver = spark.readStream.format("delta").load(paths["data"] + "/silver")
    gold = time_windows(clean_silver)
    start_stream(gold, paths, "gold_streaming", output_mode="complete")
    (STATUS / "ready").touch()
    spark.streams.awaitAnyTermination()
    raise RuntimeError("A continuous streaming query stopped unexpectedly")


def build(spark, paths):
    """Run the selected session mode through Bronze, Silver, and Gold."""
    if os.environ.get("SESSION_MODE") == "live":
        from bronze.build import kafka_rows
        from silver.build import clean
        from gold.build import time_windows
        return run_continuous(spark, paths, kafka_rows, clean, time_windows)

    from session import INTERVALS
    from bronze.build import kafka_rows
    from silver.build import clean
    from gold.build import build as refresh_gold
    rows = kafka_rows(spark)
    # Initialize both sinks even during a quiet historical session.
    spark.createDataFrame([], rows.schema).write.format("delta").mode("ignore").save(paths["data"] + "/bronze")
    raw = spark.readStream.format("delta").load(paths["data"] + "/bronze")
    silver = clean(raw)
    spark.createDataFrame([], silver.schema).write.format("delta").mode("ignore").save(paths["data"] + "/silver")
    (STATUS / "ready").touch()
    index = 1
    while index <= INTERVALS:
        started = time.monotonic()
        # Acknowledge the boundary before taking either snapshot. Later Kafka messages
        # can arrive while Spark catches up. Run/interval tags isolate the CSV rows.
        closed = (STATUS / f"interval-{index}").exists()
        if not closed and (STATUS / "producer-exit").exists():
            if not (STATUS / f"interval-{index}").exists():
                raise RuntimeError(f"Producer stopped before interval {index} was acknowledged")
        drain(rows, paths, "bronze")
        drain(silver, paths, "silver")
        if closed:
            print(f"[GOLD] interval={index} checking native event-time windows", flush=True)
            updated = refresh_gold(spark, paths)
            print(f"[GOLD] interval={index} {'refreshed' if updated else 'already current'}", flush=True)
            index += 1
        elif not (STATUS / f"interval-{index}").exists():
            time.sleep(max(0, 10 - (time.monotonic() - started)))

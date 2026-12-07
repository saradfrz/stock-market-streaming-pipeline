"""Drain bounded streaming queries in the shared Spark driver."""
import time
from session import INTERVALS
from pathlib import Path
from bronze.build import kafka_rows
from common import drain
from silver.build import clean
from gold.build import build as refresh_gold

STATUS = Path("/session-status")


def build(spark, paths):
    """Drain session Bronze and Silver tables and process interval boundaries."""
    rows = kafka_rows(spark)
    # Initialize both sinks even during a quiet live session.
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

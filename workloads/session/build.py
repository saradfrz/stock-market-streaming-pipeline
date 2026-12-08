"""Run bounded Structured Streaming queries for live or historical ingestion."""
import time
from pathlib import Path
from common import drain
from session import INTERVALS

STATUS = Path("/session-status")


def build(spark, paths):
    """Drain each acknowledged ingestion interval through the Medallion layers."""
    from bronze.build import kafka_rows
    from silver.build import clean
    from gold.build import build as refresh_gold

    rows = kafka_rows(spark)
    spark.createDataFrame([], rows.schema).write.format("delta").mode("ignore").save(paths["data"] + "/bronze")
    silver = clean(spark.readStream.format("delta").load(paths["data"] + "/bronze"))
    spark.createDataFrame([], silver.schema).write.format("delta").mode("ignore").save(paths["data"] + "/silver")
    (STATUS / "ready").touch()

    for index in range(1, INTERVALS + 1):
        boundary = STATUS / f"interval-{index}"
        while not boundary.exists():
            if (STATUS / "producer-exit").exists() and not boundary.exists():
                raise RuntimeError(f"Producer stopped before interval {index} was acknowledged")
            time.sleep(0.25)

        print(f"[SESSION] interval={index} draining available data", flush=True)
        drain(rows, paths, "bronze")
        drain(silver, paths, "silver")
        updated = refresh_gold(spark, paths)
        print(f"[GOLD] interval={index} {'refreshed' if updated else 'already current'}", flush=True)

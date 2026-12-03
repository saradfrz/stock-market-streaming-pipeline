"""Drain bounded Kafka and Delta snapshots in the shared Spark driver."""
import csv
import os
import tempfile
import time
from session import INTERVALS
from pathlib import Path
from pyspark.sql import functions as F
from silver.build import KEY, clean
from gold.minutes import bars
from gold.build import build as refresh_gold

STATUS = Path("/session-status")


def drain(frame, paths, layer):
    dest = paths["data"] + "/" + layer
    query = (frame.writeStream.format("delta").queryName("session_" + layer).outputMode("append")
             .option("checkpointLocation", paths["checkpoints"] + "/" + layer)
             .trigger(availableNow=True).start(dest))
    query.awaitTermination()
    for entry in query.recentProgress:
        print(f"[{layer.upper()}] batch={entry['batchId']} inputRows={entry['numInputRows']} "
              f"durationMs={entry.get('batchDuration', '-')}", flush=True)


def interval_bars(raw, trades, run_id, index):
    received = raw.filter((F.get_json_object("payload", "$.run_id") == run_id)
                          & (F.get_json_object("payload", "$.interval") == str(index)))
    keys = clean(received).select(*KEY)
    selected = trades.join(keys, KEY, "left_semi")
    return bars(selected).orderBy("minute_utc").withColumn(
        "minute_utc", F.date_format("minute_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))

def export_window(spark, paths, index):
    run_id = os.environ["SESSION_ID"]
    raw = spark.read.format("delta").load(paths["data"] + "/bronze")
    trades = spark.read.format("delta").load(paths["data"] + "/silver")
    frame = interval_bars(raw, trades, run_id, index)
    name = f"nvda/runs/{run_id}/interval-{index:02d}.csv"
    azure = spark._jvm.com.microsoft.azure.storage
    account = azure.CloudStorageAccount.parse(
        "DefaultEndpointsProtocol=https;AccountName=" + os.environ["LAKE_ACCOUNT"]
        + ";AccountKey=" + os.environ["LAKE_KEY"] + ";EndpointSuffix=core.windows.net")
    blob = account.createCloudBlobClient().getContainerReference("exports").getBlockBlobReference(name)
    count = write_csv(frame, blob)
    print(f"[CSV] interval={index} rows={count} exports/{name}", flush=True)


def write_csv(frame, blob):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(frame.columns)
        count = 0
        for row in frame.toLocalIterator():
            writer.writerow(row)
            count += 1
        out.flush()
        blob.getProperties().setContentType("text/csv; charset=utf-8")
        blob.uploadFromFile(out.name)
    return count



def build(spark, paths):
    records = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
               .option("subscribe", "nvda.trades").option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", "50000").load())
    rows = records.select("topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"),
                          F.col("key").cast("string").alias("kafka_key"),
                          F.col("value").cast("string").alias("payload"))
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
            print(f"[GOLD] interval={index} checking rolling ten-trade result", flush=True)
            updated = refresh_gold(spark, paths)
            print(f"[GOLD] interval={index} {'refreshed' if updated else 'already current'}", flush=True)
            export_window(spark, paths, index)
            index += 1
        elif not (STATUS / f"interval-{index}").exists():
            time.sleep(max(0, 10 - (time.monotonic() - started)))

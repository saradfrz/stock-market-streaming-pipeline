"""Run two concurrent micro-batch queries in one Spark driver."""
import csv
import os
import tempfile
import time
from uuid import uuid4
from pathlib import Path
from pyspark.sql import functions as F
from silver.build import clean
from gold.minutes import bars
from gold.build import build as refresh_gold

STATUS = Path("/demo-status")


def start(frame, paths, layer):
    dest = paths["data"] + "/" + layer
    frame.sparkSession.createDataFrame([], frame.schema).write.format("delta").mode("ignore").save(dest)
    return (frame.writeStream.format("delta").queryName("demo_" + layer).outputMode("append")
            .option("checkpointLocation", paths["checkpoints"] + "/" + layer)
            .trigger(processingTime="10 seconds").start(dest))


def export_window(spark, paths):
    lower, upper = (STATUS / "window").read_text().splitlines()
    trades = spark.read.format("delta").load(paths["data"] + "/silver")
    selected = trades.filter((F.col("event_time") >= F.to_timestamp(F.lit(lower)))
                             & (F.col("event_time") < F.to_timestamp(F.lit(upper))))
    frame = bars(selected).orderBy("minute_utc").withColumn(
        "minute_utc", F.date_format("minute_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    name = f"nvda/demo/{uuid4().hex}/nvda_1m.csv"
    azure = spark._jvm.com.microsoft.azure.storage
    account = azure.CloudStorageAccount.parse(
        "DefaultEndpointsProtocol=https;AccountName=" + os.environ["LAKE_ACCOUNT"]
        + ";AccountKey=" + os.environ["LAKE_KEY"] + ";EndpointSuffix=core.windows.net")
    blob = account.createCloudBlobClient().getContainerReference("exports").getBlockBlobReference(name)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(frame.columns)
        writer.writerows(frame.toLocalIterator())
        out.flush()
        blob.getProperties().setContentType("text/csv; charset=utf-8")
        blob.uploadFromFile(out.name)
    print(f"Saved exports/{name} for [{lower}, {upper})", flush=True)


def build(spark, paths):
    records = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
               .option("subscribe", "nvda.trades").option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", "50000").load())
    rows = records.select("topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"),
                          F.col("key").cast("string").alias("kafka_key"),
                          F.col("value").cast("string").alias("payload"))
    queries = []
    try:
        queries.append(start(rows, paths, "bronze"))
        raw = spark.readStream.format("delta").load(paths["data"] + "/bronze")
        queries.append(start(clean(raw), paths, "silver"))
        (STATUS / "ready").touch()
        while not (STATUS / "producer-exit").exists():
            for query in queries:
                if not query.isActive:
                    raise RuntimeError(f"{query.name} stopped: {query.exception()}")
            time.sleep(1)
        if (STATUS / "producer-exit").read_text().strip() != "0":
            raise RuntimeError("Producer failed. Inspect its container logs.")
        for query in queries:
            query.processAllAvailable()
            query.stop()
    finally:
        for query in reversed(queries):
            if query.isActive:
                query.stop()
    refresh_gold(spark, paths)
    export_window(spark, paths)

"""Native event-time Gold aggregation."""
from pyspark.sql import functions as F
from gold.export import write_gold_csv

LAYER = "gold_streaming"
WINDOW = "60 seconds"
SLIDE = "15 seconds"
WATERMARK = "10 minutes"


def time_windows(trades):
    """A trade contributes to each overlapping 60-second event-time window."""
    nanos = F.rpad(F.regexp_extract("event_time_raw", r"\.(\d+)", 1), 9, "0")
    order = F.struct(F.date_trunc("second", "event_time"), nanos,
                     "trade_id", "exchange", "event_time_raw")
    return (trades.withWatermark("event_time", WATERMARK)
            .groupBy("symbol", F.window("event_time", WINDOW, SLIDE))
            .agg(F.count("*").alias("trade_count"), F.sum("size").alias("volume"),
                 F.avg("price").alias("mean_price"),
                 (F.sum(F.col("price") * F.col("size")) / F.sum("size"))
                 .cast("decimal(20,8)").alias("vwap"),
                 F.min_by("price", order).alias("open"), F.max("price").alias("high"),
                 F.min("price").alias("low"), F.max_by("price", order).alias("close"))
            .select("symbol", F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"), "trade_count", "volume",
                    "mean_price", "vwap", "open", "high", "low", "close"))


def export_streaming(spark, paths, dest):
    """Publish each committed Gold version once; retry the export after failure."""
    log = spark.read.format("binaryFile").load(dest + "/_delta_log/*.json")
    version = log.select(F.max(F.regexp_extract("path", r"/(\d{20})\.json$", 1))).first()[0]
    path_class = spark._jvm.org.apache.hadoop.fs.Path
    marker = path_class(paths["checkpoints"] + "/gold-streaming-export/last-success")
    fs = marker.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(marker):
        stream = fs.open(marker)
        try:
            if stream.readLine() == version:
                return False
        finally:
            stream.close()
    frame = spark.read.format("delta").option("versionAsOf", int(version)).load(dest)
    # ISO UTC strings make timestamps unambiguous in the exported CSV.
    for column in ("window_start", "window_end"):
        frame = frame.withColumn(column, F.date_format(column, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    write_gold_csv(spark, frame.orderBy("symbol", "window_start"), version)
    fs.mkdirs(marker.getParent())
    stream = fs.create(marker, True)
    try:
        stream.writeBytes(version + "\n")
    finally:
        stream.close()
    return True


def build(spark, paths):
    """Read Silver incrementally and persist native streaming aggregation state."""
    trades = spark.readStream.format("delta").load(paths["data"] + "/silver")
    frame = time_windows(trades)
    dest = paths["data"] + "/" + LAYER
    spark.createDataFrame([], frame.schema).write.format("delta").mode("ignore").save(dest)
    # Match the classroom example: Complete mode exposes provisional windows.
    # The watermark is configured, but Complete mode does not evict old state.
    query = (frame.writeStream.format("delta").queryName("session_gold_streaming")
             .outputMode("complete")
             .option("checkpointLocation", paths["checkpoints"] + "/" + LAYER)
             .trigger(availableNow=True).start(dest))
    query.awaitTermination()
    for entry in query.recentProgress:
        print(f"[GOLD] streaming batch={entry['batchId']} inputRows={entry['numInputRows']} "
              f"state={entry.get('stateOperators', [])}", flush=True)
    return export_streaming(spark, paths, dest)


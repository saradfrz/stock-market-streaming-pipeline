import os
from pyspark.sql import Window, functions as F
from gold.minutes import bars, export_daily


def windows(trades):
    nanos = F.rpad(F.regexp_extract("event_time_raw", r"\.(\d+)", 1), 9, "0")
    order = Window.partitionBy("symbol").orderBy(F.date_trunc("second", "event_time"), nanos,
                                                 "trade_id", "exchange", "event_time_raw")
    last_ten = order.rowsBetween(-9, Window.currentRow)
    key = F.array("event_time_raw", "exchange", F.col("trade_id").cast("string"))
    volume = F.sum(F.col("size").cast("decimal(20,0)")).over(last_ten)
    value = F.sum(F.col("price") * F.col("size")).over(last_ten)
    return (trades.select("*", F.count("*").over(last_ten).alias("trade_count"),
                          F.first("event_time_raw").over(last_ten).alias("window_start"),
                          F.avg("price").over(last_ten).alias("mean_10"),
                          (value / volume).cast("decimal(20,8)").alias("vwap"),
                          F.to_json(F.collect_list(key).over(last_ten)).alias("window_keys"),
                          F.first("price").over(last_ten).alias("open"),
                          F.max("price").over(last_ten).alias("high"),
                          F.min("price").over(last_ten).alias("low"),
                          F.last("price").over(last_ten).alias("close"))
            .filter(F.col("trade_count") == 10)
            .select("symbol", "event_time_raw", "exchange", "trade_id", "window_start",
                    "trade_count", "mean_10", "vwap", "window_keys", "open", "high", "low", "close"))


def build(spark, paths):
    silver = paths["data"] + "/silver"
    # Freeze one Silver version so late arrivals land in the next refresh.
    log = spark.read.format("binaryFile").load(silver + "/_delta_log/*.json")
    version = log.select(F.max(F.regexp_extract("path", r"/(\d{20})\.json$", 1))).first()[0]
    # One success marker per active output set. A code change invalidates the fast path.
    path_class = spark._jvm.org.apache.hadoop.fs.Path
    marker = path_class(paths["checkpoints"] + "/gold/last-success")
    fs = marker.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    signature = "gold-rolling-10-v1/" + version + "/" + os.environ.get("MARKET_RELEASE", "local")
    if fs.exists(marker):
        stream = fs.open(marker)
        try:
            if stream.readLine() == signature:
                print("Gold already exported this Silver version with this release.")
                return False
        finally:
            stream.close()
    trades = spark.read.format("delta").option("versionAsOf", int(version)).load(silver)
    frame = windows(trades).cache()
    try:
        frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(paths["data"] + "/gold")
        dest = f"{paths['exports']}/gold-rolling-10/source-silver-version={int(version)}"
        frame.write.mode("overwrite").parquet(dest + "/parquet")
        frame.write.mode("overwrite").option("header", True).csv(dest + "/csv")
        print(f"[CSV] Gold rolling ten-trade export: {dest}/csv", flush=True)
        export_daily(bars(trades))
        fs.mkdirs(marker.getParent())
        stream = fs.create(marker, True)
        try:
            stream.writeBytes(signature + "\n")
        finally:
            stream.close()
    finally:
        frame.unpersist()
    return True

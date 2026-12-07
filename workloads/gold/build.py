import os
from pyspark.sql import Window, functions as F

import csv
from pathlib import Path
from tempfile import TemporaryDirectory

from settings import SYMBOL


def windows(trades):
    """Add ten-trade rolling windows and export-ready statistics."""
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

def write_gold_csv(spark, frame, version):
    """Write an export CSV for a frozen Silver data version."""
    filename = f"source-silver-version={int(version)}.csv"
    blob_name = f"{SYMBOL}/datamarts/gold-rolling-10/{filename}"

    azure = spark._jvm.com.microsoft.azure.storage
    account = azure.CloudStorageAccount.parse(
        "DefaultEndpointsProtocol=https;"
        f"AccountName={os.environ['LAKE_ACCOUNT']};"
        f"AccountKey={os.environ['LAKE_KEY']};"
        "EndpointSuffix=core.windows.net"
    )
    container = account.createCloudBlobClient().getContainerReference("exports")
    blob = container.getBlockBlobReference(blob_name)

    with TemporaryDirectory() as folder:
        local_file = Path(folder) / filename
        with local_file.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output, lineterminator="\n")
            price_columns = {"mean_10", "vwap", "open", "high", "low", "close"}
            export = frame.drop("window_keys")
            columns = export.columns

            writer.writerow(columns)
            for row in export.toLocalIterator():
                writer.writerow(
                    format(row[name], ".5f")
                    if name in price_columns and row[name] is not None
                    else row[name]
                    for name in columns
                )

        blob.getProperties().setContentType("text/csv; charset=utf-8")
        blob.uploadFromFile(str(local_file))

    print(f"[CSV] exports/{blob_name}", flush=True)

def build(spark, paths):
    """Build and export the Gold rolling-ten-trade data mart."""
    silver = paths["data"] + "/silver"
    # Freeze one Silver version so late arrivals land in the next refresh.
    log = spark.read.format("binaryFile").load(silver + "/_delta_log/*.json")
    version = log.select(F.max(F.regexp_extract("path", r"/(\d{20})\.json$", 1))).first()[0]
    # One success marker per active output set. A code change invalidates the fast path.
    path_class = spark._jvm.org.apache.hadoop.fs.Path
    marker = path_class(paths["checkpoints"] + "/gold/last-success")
    fs = marker.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    signature = "gold-rolling-10-v2/" + version + "/" + os.environ.get("MARKET_RELEASE", "local")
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
        frame.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(paths["data"] + "/gold")

        mart = f"{paths['exports']}/datamarts/gold-rolling-10"
        frame.write.mode("overwrite").parquet(
            f"{mart}/parquet/source-silver-version={int(version)}"
        )
        write_gold_csv(spark, frame, version)
        fs.mkdirs(marker.getParent())
        stream = fs.create(marker, True)
        try:
            stream.writeBytes(signature + "\n")
        finally:
            stream.close()
    finally:
        frame.unpersist()
    return True

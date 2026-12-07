"""Preserve the original daily one-minute CSV consumed by the project dashboard."""
from settings import SYMBOL
import csv
import io
import os
from itertools import groupby
from pyspark.sql import functions as F


def bars(trades):
    """Aggregate Silver trades into minute-level OHLC, volume, and VWAP bars."""
    nanos = F.rpad(F.regexp_extract("event_time_raw", r"\.(\d+)", 1), 9, "0")
    order = F.struct(F.date_trunc("second", "event_time"), nanos, "trade_id", "exchange", "event_time_raw")
    return trades.groupBy("symbol", F.date_trunc("minute", "event_time").alias("minute_utc")).agg(
        F.min_by("price", order).alias("open"), F.max("price").alias("high"),
        F.min("price").alias("low"), F.max_by("price", order).alias("close"),
        F.count("*").alias("trade_count"), F.sum("size").alias("volume"),
        (F.sum(F.col("price") * F.col("size")) / F.sum("size")).cast("decimal(20,8)").alias("vwap"))


def export_daily(frame):
    """Write one daily one-minute CSV to the exports container."""
    azure = frame.sparkSession._jvm.com.microsoft.azure.storage
    account = azure.CloudStorageAccount.parse(
        "DefaultEndpointsProtocol=https;AccountName=" + os.environ["LAKE_ACCOUNT"]
        + ";AccountKey=" + os.environ["LAKE_KEY"] + ";EndpointSuffix=core.windows.net")
    exports = account.createCloudBlobClient().getContainerReference("exports")
    ordered = frame.orderBy("minute_utc").withColumn("minute_utc", F.date_format(
        "minute_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    for day, rows in groupby(ordered.toLocalIterator(), key=lambda row: row.minute_utc[:10]):
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(ordered.columns)
        writer.writerows(rows)
        blob = exports.getBlockBlobReference(f"{SYMBOL}/date={day}/bars_1m.csv")
        blob.getProperties().setContentType("text/csv; charset=utf-8")
        blob.uploadText(out.getvalue())

from settings import SYMBOL
from pyspark.sql import functions as F, types as T
from common import drain

TRADE = T.StructType([
    T.StructField("t", T.StringType()), T.StructField("i", T.LongType()),
    T.StructField("x", T.StringType()), T.StructField("p", T.DecimalType(20, 8)),
    T.StructField("s", T.LongType()), T.StructField("z", T.StringType()),
    T.StructField("c", T.ArrayType(T.StringType()))])
EVENT = T.StructType([T.StructField("symbol", T.StringType()), T.StructField("trade", TRADE)])
KEY = ["symbol", "event_time_raw", "exchange", "trade_id"]


def clean(raw):
    """Parse Bronze payloads, validate trades, and remove duplicate trade keys."""
    event = raw.select(F.from_json("payload", EVENT).alias("e"))
    trades = event.select(F.col("e.symbol").alias("symbol"), F.col("e.trade.t").alias("event_time_raw"),
                          F.col("e.trade.x").alias("exchange"), F.col("e.trade.i").alias("trade_id"),
                          F.col("e.trade.p").alias("price"), F.col("e.trade.s").alias("size"),
                          F.col("e.trade.z").alias("tape"), F.col("e.trade.c").alias("conditions"))
    trades = trades.withColumn("event_time", F.to_timestamp("event_time_raw"))
    valid = ((F.col("symbol") == SYMBOL) & F.col("event_time").isNotNull()
             & F.col("event_time_raw").rlike(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,9})?Z$")
             & F.col("trade_id").isNotNull() & (F.length(F.trim("exchange")) > 0)
             & (F.col("price") > 0) & (F.col("size") > 0))
    return trades.filter(valid).dropDuplicates(KEY)


def build(spark, paths):
    """Parse and validate Bronze trades into the Silver Delta table."""
    drain(clean(spark.readStream.format("delta").load(paths["data"] + "/bronze")), paths, "silver", initialize=True)

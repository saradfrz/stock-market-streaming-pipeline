from pyspark.sql import functions as F
from common import drain


def build(spark, paths):
    records = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", "kafka:9092")
               .option("subscribe", "nvda.trades").option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", "50000").load())
    drain(records.select("topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"),
                         F.col("key").cast("string").alias("kafka_key"),
                         F.col("value").cast("string").alias("payload")), paths, "bronze")

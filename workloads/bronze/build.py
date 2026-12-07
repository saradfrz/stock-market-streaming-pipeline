from settings import TOPIC
from pyspark.sql import functions as F
from common import drain


def kafka_rows(spark):
    """Create a Spark streaming frame containing normalized Kafka records."""
    records = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", "kafka:9092")
               .option("subscribe", TOPIC).option("startingOffsets", "earliest")
               .option("maxOffsetsPerTrigger", "50000").load())
    return records.select("topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"),
                         F.col("key").cast("string").alias("kafka_key"),
                         F.col("value").cast("string").alias("payload"))


def build(spark, paths):
    """Drain Kafka records into the Bronze Delta table."""
    rows = kafka_rows(spark)
    drain(rows, paths, "bronze", initialize=True)

import os
from pyspark.sql import SparkSession


def session(layer):
    host = os.environ["LAKE_ACCOUNT"] + ".dfs.core.windows.net"
    spark = (SparkSession.builder.appName("nvda-" + layer)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.azure.account.key." + host, os.environ["LAKE_KEY"])
    paths = {name: f"abfss://{name}@{host}" for name in ("data", "checkpoints", "exports")}
    return spark, paths


def drain(frame, paths, layer):
    dest = paths["data"] + "/" + layer
    # Materialize an empty Delta table even when Kafka has no trades yet.
    frame.sparkSession.createDataFrame([], frame.schema).write.format("delta").mode("ignore").save(dest)
    (frame.writeStream.format("delta").outputMode("append")
     .option("checkpointLocation", paths["checkpoints"] + "/" + layer)
     .trigger(availableNow=True).start(dest).awaitTermination())

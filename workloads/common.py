from settings import SYMBOL
import os


def session(layer):
    """Create the configured Spark session and storage paths for a workload layer."""
    from pyspark.sql import SparkSession
    host = os.environ["LAKE_ACCOUNT"] + ".dfs.core.windows.net"
    spark = (SparkSession.builder.appName("market-" + layer)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.azure.account.key." + host, os.environ["LAKE_KEY"])
    paths = {name: f"abfss://{name}@{host}/{SYMBOL}" for name in ("data", "checkpoints", "exports")}
    return spark, paths


def drain(frame, paths, layer, initialize=False):
    """Run an available-now streaming query and report the processed batches."""
    dest = paths["data"] + "/" + layer
    if initialize:
        frame.sparkSession.createDataFrame([], frame.schema).write.format("delta").mode("ignore").save(dest)
    query = (frame.writeStream.format("delta").queryName("session_" + layer).outputMode("append")
             .option("checkpointLocation", paths["checkpoints"] + "/" + layer)
             .trigger(availableNow=True).start(dest))
    query.awaitTermination()
    for entry in query.recentProgress:
        print(f"[{layer.upper()}] batch={entry['batchId']} inputRows={entry['numInputRows']} "
              f"durationMs={entry.get('batchDuration', '-')}", flush=True)


def start_stream(frame, paths, layer, output_mode="append"):
    """Keep a streaming Delta sink active until the session is stopped."""
    dest = paths["data"] + "/" + layer
    frame.sparkSession.createDataFrame([], frame.schema).write.format("delta").mode("ignore").save(dest)
    return (frame.writeStream.format("delta").queryName("session_" + layer)
            .outputMode(output_mode)
            .option("checkpointLocation", paths["checkpoints"] + "/" + layer)
            .trigger(processingTime="1 second").start(dest))


import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from settings import SYMBOL


def write_gold_csv(spark, frame, version):
    """Write an export CSV for a committed Gold data version."""
    filename = f"source-gold-version={int(version)}.csv"
    blob_name = f"{SYMBOL}/datamarts/gold-time-windows/{filename}"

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
            price_columns = {"mean_price", "vwap", "open", "high", "low", "close"}
            export = frame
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

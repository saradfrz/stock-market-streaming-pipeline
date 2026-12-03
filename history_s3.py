"""Store and resolve one complete twelve-minute Alpaca capture in Amazon S3."""
import gzip
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from session import DURATION
from source import feed


def location(uri, start):
    parts = urlsplit(uri)
    if parts.scheme != "s3" or not parts.netloc or parts.query or parts.fragment:
        raise ValueError("Use s3://bucket/optional-prefix for --s3.")
    if start + DURATION > datetime.now(timezone.utc):
        raise ValueError("Choose a fully elapsed twelve-minute interval.")
    stamp = start.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    key = "/".join(filter(None, (parts.path.strip("/"), "NVDA", stamp + ".jsonl.gz")))
    return {"Bucket": parts.netloc, "Key": key}


def save(uri, start):
    import boto3
    target = location(uri, start)
    os.environ["ALPACA_ENV_FILE"] = str(Path(__file__).with_name(".env"))
    count = 0
    with tempfile.TemporaryFile() as file:
        with gzip.GzipFile(fileobj=file, mode="wb", mtime=0) as stream:
            for event in feed.events(start, start + DURATION):
                stream.write(event + b"\n")
                count += 1
        if not count:
            raise ValueError("No NVDA trades found. Choose a past IEX trading interval.")
        file.seek(0)
        boto3.client("s3").put_object(**target, Body=file, ContentType="application/gzip")
    print(f"Stored {count} trades in s3://{target['Bucket']}/{target['Key']}")


def read_url(uri, start):
    import boto3
    client = boto3.client("s3")
    target = location(uri, start)
    client.head_object(**target)
    return client.generate_presigned_url("get_object", Params=target, ExpiresIn=3600)

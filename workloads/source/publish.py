from settings import SYMBOL, TOPIC
import sys
import tempfile
from pathlib import Path
from datetime import datetime, timedelta, timezone
from source import archive, feed


def publish(events):
    """Publish event bytes to Kafka and wait for acknowledged delivery."""
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True,
                         "delivery.timeout.ms": 45000})
    errors = []
    count = 0

    def delivered(error, message):
        """Record asynchronous Kafka delivery errors."""
        if error:
            errors.append(str(error))

    for event in events:
        while True:
            try:
                producer.produce(TOPIC, key=SYMBOL, value=event, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        count += 1
        if errors:
            raise RuntimeError(errors[0])
    if producer.flush(60) or errors:
        raise RuntimeError("Kafka delivery incomplete")
    print(f"Kafka acknowledged {count} trade observations", flush=True)


def main(mode, value):
    """Replay an archive or stream bounded live intervals to Kafka."""
    if mode == "replay":
        with tempfile.TemporaryDirectory() as tmp:
            publish(archive.records(archive.download(value, Path(tmp))))
        return
    # End is fixed by the launcher, so pod scheduling cannot move the requested interval.
    end = feed.instant(value)
    from azure.core.exceptions import ResourceNotFoundError
    from azure.storage.blob import BlobClient
    import os
    cursor = BlobClient("https://" + os.environ["LAKE_ACCOUNT"] + ".blob.core.windows.net",
                        "checkpoints", f"{SYMBOL}/live/through.txt", credential=os.environ["LAKE_KEY"])
    try:
        through = feed.instant(cursor.download_blob().readall().decode())
    except ResourceNotFoundError as exc:
        if exc.error_code != "BlobNotFound":
            raise
        through = end - timedelta(minutes=1)
    while through < end:
        until = min(end, through + timedelta(minutes=15))
        publish(feed.events(through - timedelta(minutes=1), until))
        cursor.upload_blob(until.isoformat(), overwrite=True)
        through = until


if __name__ == "__main__":
    main(*sys.argv[1:])

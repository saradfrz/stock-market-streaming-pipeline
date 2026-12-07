"""Store a complete configured-duration window as one Azure blob."""
from settings import SYMBOL
import gzip
import os
import tempfile
from datetime import datetime, timezone

from session import DURATION
from source import archive, feed

PREFIX = f"{SYMBOL}/history/windows/"
FILENAME = "%Y%m%dT%H%M%S%fZ.jsonl.gz"


def save(end):
    """Download and store a complete configured-duration IEX trade window."""
    start = end - DURATION
    name = start.strftime(FILENAME)
    count = 0
    print(f"Capturing {SYMBOL} IEX trades from {start.isoformat()} through {end.isoformat()} (exclusive)", flush=True)
    with tempfile.TemporaryFile() as file:
        with gzip.GzipFile(fileobj=file, mode="wb", mtime=0) as compressed:
            for record in feed.events(start, end):
                compressed.write(record + b"\n")
                count += 1
        file.seek(0)
        archive.bucket().get_blob_client(PREFIX + name).upload_blob(
            file, overwrite=True, metadata={"start": start.isoformat(), "end": end.isoformat(), "count": str(count)})
    print(f"Stored {count} trades in exports/{PREFIX}{name}", flush=True)
    if not count:
        print("The feed returned no trades in this window.", flush=True)


def open_capture(name):
    """Open a saved Azure window and return its blob and start timestamp."""
    container = archive.bucket()
    if not name:
        name = max((b.name[len(PREFIX):] for b in container.list_blobs(name_starts_with=PREFIX)
                    if b.name.endswith(".jsonl.gz")), default=None)
    if not name:
        raise ValueError("No saved windows in Azure. Run download-history first.")
    blob = container.get_blob_client(PREFIX + name)
    print(f"Replaying exports/{PREFIX}{name}", flush=True)
    return blob, datetime.strptime(name, FILENAME).replace(tzinfo=timezone.utc)


if __name__ == "__main__":
    save(feed.instant(os.environ["CAPTURE_END"]))

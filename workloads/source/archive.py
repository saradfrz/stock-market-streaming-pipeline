"""A capture is one gzip JSONL file named for the SHA-256 of its stored bytes."""
from settings import SYMBOL
import gzip
import hashlib
import os
import re
import tempfile
from pathlib import Path

PREFIX = f"{SYMBOL}/history/"
NAME = re.compile(r"[a-f0-9]{64}\.jsonl\.gz")


def checked_name(name):
    """Validate and return an archive filename."""
    if not NAME.fullmatch(name):
        raise ValueError("Use the full <sha256>.jsonl.gz filename.")
    return name


def digest(path):
    """Compute the SHA-256 digest of an archive file."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(path, name):
    """Validate an archive filename and ensure it matches the file digest."""
    checked_name(name)
    if digest(path) != name[:64]:
        raise ValueError(f"SHA-256 mismatch for {name}")


def bucket():
    """Create an Azure exports container client."""
    from azure.storage.blob import ContainerClient
    return ContainerClient("https://" + os.environ["LAKE_ACCOUNT"] + ".blob.core.windows.net",
                           "exports", credential=os.environ["LAKE_KEY"])


def upload(path, name):
    """Upload a verified archive, tolerating an identical existing blob."""
    from azure.core.exceptions import ResourceExistsError
    verify(path, name)
    blob = bucket().get_blob_client(PREFIX + name)
    try:
        with path.open("rb") as stream:
            blob.upload_blob(stream, overwrite=False, validate_content=True)
    except ResourceExistsError:
        with tempfile.TemporaryDirectory() as tmp:
            download(name, Path(tmp))
    print("Stored", name, flush=True)


def download(name, folder):
    """Download and verify an archive in a local folder."""
    checked_name(name)
    target = folder / name
    folder.mkdir(parents=True, exist_ok=True)
    if target.exists():
        verify(target, name)
        return target
    with tempfile.NamedTemporaryFile(dir=folder, delete=False) as output:
        temp = Path(output.name)
    try:
        with temp.open("wb") as output:
            bucket().download_blob(PREFIX + name).readinto(output)
        verify(temp, name)
        temp.replace(target)
        return target
    finally:
        temp.unlink(missing_ok=True)


def save(events, folder):
    """Compress and upload one captured event stream."""
    path = folder / "capture.gz"
    count = 0
    with path.open("wb") as out, gzip.GzipFile(filename="", fileobj=out, mode="wb", mtime=0) as gz:
        for event in events:
            gz.write(event + b"\n")
            count += 1
    if not count:
        raise ValueError(f"No {SYMBOL} IEX trades in this interval. Choose an active trading interval.")
    name = digest(path) + ".jsonl.gz"
    upload(path, name)
    print(f"{count} observations archived as {name}", flush=True)
    return name


def records(path):
    """Yield archive lines without line-ending characters."""
    with gzip.open(path, "rb") as stream:
        for line in stream:
            yield line.rstrip(b"\r\n")

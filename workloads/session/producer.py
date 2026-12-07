"""Publish paced Azure history or incoming IEX WebSocket events to Kafka."""
from settings import SYMBOL
import gzip
import json
import os
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from session import INTERVALS, INTERVAL_SECONDS
from source.feed import instant
from source.publish import publish

STATUS = Path("/session-status")


def wait_until(deadline):
    """Wait until a monotonic deadline or until Spark reports termination."""
    while time.monotonic() < deadline:
        if (STATUS / "spark-exit").exists():
            raise RuntimeError("Spark terminated")
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))


@contextmanager
def historical():
    """Yield a paced reader for records in an Azure historical capture."""
    from source.capture import open_capture
    blob, origin = open_capture(os.environ.get("CAPTURE_NAME"))
    with tempfile.TemporaryFile() as file:
        blob.download_blob().readinto(file)
        file.seek(0)
        with gzip.GzipFile(fileobj=file) as stream:
            def timed():
                """Validate capture rows and yield their relative session offsets."""
                previous = 0.0
                for line in stream:
                    event = json.loads(line)
                    offset = (instant(event["trade"]["t"]) - origin).total_seconds()
                    if event["symbol"] != SYMBOL or not previous <= offset < INTERVAL_SECONDS * INTERVALS:
                        raise ValueError("Unsorted or out-of-window Azure capture")
                    previous = offset
                    yield offset, event

            events = iter(timed())
            item = next(events, None)
            def read(end, clock):
                """Yield historical events whose paced offsets precede a boundary."""
                nonlocal item
                while item is not None and item[0] < end:
                    wait_until(clock + item[0])
                    yield item[1]
                    item = next(events, None)
                wait_until(clock + end)
            yield read


def messages(raw):
    """Parse an Alpaca WebSocket JSON payload and raise stream errors."""
    events = json.loads(raw)
    for event in events:
        if event["T"] == "error":
            raise RuntimeError(f"Alpaca stream error {event.get('code')}: {event.get('msg')}")
    return events


@contextmanager
def live():
    """Yield a reader for authenticated live IEX trade events."""
    from dotenv import load_dotenv
    from websockets.sync.client import connect
    load_dotenv("/run/alpaca/.env", encoding="utf-8-sig")
    with connect("wss://stream.data.alpaca.markets/v2/iex", open_timeout=15) as ws:
        messages(ws.recv(timeout=10))
        ws.send(json.dumps({"action": "auth", "key": os.environ["ALPACA_API_KEY"],
                            "secret": os.environ["ALPACA_API_SECRET"]}))
        if not any(e.get("msg") == "authenticated" for e in messages(ws.recv(timeout=10))):
            raise RuntimeError("Alpaca authentication was not acknowledged")
        ws.send(json.dumps({"action": "subscribe", "trades": [SYMBOL]}))
        first = messages(ws.recv(timeout=10))
        if not any(e.get("T") == "subscription" and SYMBOL in e["trades"] for e in first):
            raise RuntimeError(f"Alpaca did not acknowledge the {SYMBOL} subscription")
        print(f"Subscribed to live {SYMBOL} trades on IEX", flush=True)
        pending = first
        def read():
            """Yield live trade events until Spark terminates the session."""
            nonlocal pending
            while True:
                for event in pending:
                    if event["T"] == "t" and event["S"] == SYMBOL:
                        yield {"symbol": SYMBOL, "trade": event}
                pending = []
                if (STATUS / "spark-exit").exists():
                    raise RuntimeError("Spark terminated")
                try:
                    pending = messages(ws.recv(timeout=1))
                except TimeoutError:
                    continue
        yield read


def run():
    """Publish live trades continuously or pace a finite historical replay."""
    while not (STATUS / "ready").exists():
        wait_until(time.monotonic() + 0.5)

    run_id = os.environ["SESSION_ID"]
    if os.environ["SESSION_MODE"] == "live":
        with live() as read:
            def envelopes():
                """Attach the session identifier to each live trade."""
                for event in read():
                    event["run_id"] = run_id
                    yield json.dumps(event, separators=(",", ":")).encode()
            publish(envelopes())
        return

    with historical() as read:
        clock = time.monotonic()
        for index in range(1, INTERVALS + 1):
            def envelopes():
                """Attach interval metadata to each replayed trade."""
                for event in read(index * INTERVAL_SECONDS, clock):
                    event.update(run_id=run_id, interval=index)
                    yield json.dumps(event, separators=(",", ":")).encode()
            publish(envelopes())
            (STATUS / f"interval-{index}").touch()
            print(f"[KAFKA] interval={index} acknowledged", flush=True)


if __name__ == "__main__":
    run()

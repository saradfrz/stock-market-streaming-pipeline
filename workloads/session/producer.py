"""Publish paced S3 history or incoming IEX WebSocket events to Kafka."""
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
    while time.monotonic() < deadline:
        if (STATUS / "spark-exit").exists():
            raise RuntimeError("Spark terminated")
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))


@contextmanager
def historical():
    import requests
    origin = instant(os.environ["SESSION_START"])
    with tempfile.TemporaryFile() as file:
        try:
            with requests.get(Path("/run/history/url").read_text(), stream=True, timeout=(10, 60)) as response:
                if response.status_code != 200:
                    raise RuntimeError(f"S3 GET returned HTTP {response.status_code}")
                for chunk in response.iter_content(65536):
                    file.write(chunk)
        except requests.RequestException:
            raise RuntimeError("Could not download the signed S3 object") from None
        file.seek(0)
        with gzip.GzipFile(fileobj=file) as stream:
            def timed():
                previous = 0.0
                for line in stream:
                    event = json.loads(line)
                    offset = (instant(event["trade"]["t"]) - origin).total_seconds()
                    if event["symbol"] != "NVDA" or not previous <= offset < INTERVAL_SECONDS * INTERVALS:
                        raise ValueError("Unsorted or out-of-window S3 capture")
                    previous = offset
                    yield offset, event

            events = iter(timed())
            item = next(events, None)
            def read(end, clock):
                nonlocal item
                while item is not None and item[0] < end:
                    wait_until(clock + item[0])
                    yield item[1]
                    item = next(events, None)
                wait_until(clock + end)
            yield read


def messages(raw):
    events = json.loads(raw)
    for event in events:
        if event["T"] == "error":
            raise RuntimeError(f"Alpaca stream error {event.get('code')}: {event.get('msg')}")
    return events


@contextmanager
def live():
    from dotenv import load_dotenv
    from websockets.sync.client import connect
    load_dotenv("/run/alpaca/.env", encoding="utf-8-sig")
    with connect("wss://stream.data.alpaca.markets/v2/iex", open_timeout=15) as ws:
        messages(ws.recv(timeout=10))
        ws.send(json.dumps({"action": "auth", "key": os.environ["ALPACA_API_KEY"],
                            "secret": os.environ["ALPACA_API_SECRET"]}))
        if not any(e.get("msg") == "authenticated" for e in messages(ws.recv(timeout=10))):
            raise RuntimeError("Alpaca authentication was not acknowledged")
        ws.send(json.dumps({"action": "subscribe", "trades": ["NVDA"]}))
        first = messages(ws.recv(timeout=10))
        if not any(e.get("T") == "subscription" and "NVDA" in e["trades"] for e in first):
            raise RuntimeError("Alpaca did not acknowledge the NVDA subscription")
        pending = first
        def read(end, clock):
            nonlocal pending
            while True:
                for event in pending:
                    if event["T"] == "t" and event["S"] == "NVDA":
                        yield {"symbol": "NVDA", "trade": event}
                pending = []
                remaining = clock + end - time.monotonic()
                if remaining <= 0:
                    return
                if (STATUS / "spark-exit").exists():
                    raise RuntimeError("Spark terminated")
                try:
                    pending = messages(ws.recv(timeout=min(remaining, 1)))
                except TimeoutError:
                    continue
        yield read


def run():
    while not (STATUS / "ready").exists():
        wait_until(time.monotonic() + 0.5)
    source = historical if os.environ["SESSION_MODE"] == "historical" else live
    with source() as read:
        clock = time.monotonic()
        for index in range(1, INTERVALS + 1):
            def envelopes():
                for event in read(index * INTERVAL_SECONDS, clock):
                    event.update(run_id=os.environ["SESSION_ID"], interval=index)
                    yield json.dumps(event, separators=(",", ":")).encode()
            publish(envelopes())
            (STATUS / f"interval-{index}").touch()
            print(f"[KAFKA] interval={index} acknowledged", flush=True)


if __name__ == "__main__":
    run()

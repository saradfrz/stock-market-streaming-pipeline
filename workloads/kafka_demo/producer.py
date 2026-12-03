"""Poll bounded intervals of the existing NVDA IEX feed at wall-clock speed."""
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from source import feed
from source.publish import publish

STATUS = Path("/demo-status")


def run():
    while not (STATUS / "ready").exists():
        if (STATUS / "spark-exit").exists():
            raise RuntimeError("Spark stopped during startup")
        time.sleep(1)
    seconds = int(os.environ["DEMO_MINUTES"]) * 60
    start_at = os.environ.get("DEMO_START")
    origin = feed.instant(start_at) if start_at else datetime.now(timezone.utc) - timedelta(seconds=30)
    (STATUS / "window").write_text(
        origin.isoformat() + "\n" + (origin + timedelta(seconds=seconds)).isoformat()
    )
    started = time.monotonic()
    elapsed = 0
    while elapsed < seconds:
        end = min(elapsed + 10, seconds)
        while time.monotonic() - started < end:
            if (STATUS / "spark-exit").exists():
                raise RuntimeError("Spark stopped during the demo")
            time.sleep(0.5)
        lo, hi = (origin + timedelta(seconds=n) for n in (elapsed, end))
        print(f"NVDA IEX {lo.isoformat()} through {hi.isoformat()}", flush=True)
        publish(feed.events(lo, hi))
        elapsed = end


if __name__ == "__main__":
    run()

from settings import SYMBOL
import json
import os
from datetime import datetime, timezone

URL = f"https://data.alpaca.markets/v2/stocks/{SYMBOL}/trades"


def instant(value):
    """Parse an ISO timestamp and normalize it to UTC."""
    at = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if at.tzinfo is None:
        raise ValueError("Supply an ISO timestamp with a UTC offset.")
    return at.astimezone(timezone.utc)


def events(start, end):
    """Yield IEX trade observations from Alpaca for the requested interval."""
    import requests
    from dotenv import load_dotenv
    load_dotenv(os.environ.get("ALPACA_ENV_FILE", "/run/alpaca/.env"), encoding="utf-8-sig")
    if start >= end:
        raise ValueError("The start must precede the end.")
    lower, upper = (at.isoformat(timespec="microseconds").replace("+00:00", "Z") for at in (start, end))
    params = {"feed": "iex", "start": lower, "end": upper, "sort": "asc", "limit": 10000}
    with requests.Session() as http:
        http.headers.update({"APCA-API-KEY-ID": os.environ["ALPACA_API_KEY"],
                             "APCA-API-SECRET-KEY": os.environ["ALPACA_API_SECRET"]})
        while True:
            response = http.get(URL, params=params, timeout=(5, 45))
            response.raise_for_status()
            body = response.json()
            if body.get("symbol") != SYMBOL:
                raise ValueError("Unexpected Alpaca symbol")
            for trade in body["trades"] or []:
                if start <= instant(trade["t"]) < end:
                    yield json.dumps({"symbol": SYMBOL, "trade": trade}, separators=(",", ":")).encode()
            token = body.get("next_page_token")
            if not token:
                return
            params["page_token"] = token

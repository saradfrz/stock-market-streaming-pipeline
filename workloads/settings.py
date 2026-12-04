"""Stock selection shared by the launcher and bundled workloads."""
import json
import os
import re
from pathlib import Path

CONFIG = Path(os.environ.get("MARKET_CONFIG", Path(__file__).resolve().parents[1] / "config.json"))
with CONFIG.open(encoding="utf-8-sig") as stream:
    SYMBOL = json.load(stream)["symbol"]
if not isinstance(SYMBOL, str) or not re.fullmatch(r"[A-Z][A-Z0-9]*(?:[.-][A-Z0-9]+)*", SYMBOL) or len(SYMBOL) > 16:
    raise ValueError("config.json: symbol must be an uppercase ticker of up to 16 characters, such as AAPL or BRK.B.")
TOPIC = SYMBOL.lower() + ".trades"

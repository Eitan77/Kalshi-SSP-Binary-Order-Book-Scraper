"""Latest underlying prices for the monitor, using existing Kalshi access."""

import asyncio
import json
import re
import threading
import time

from websockets.legacy.client import connect

from kalshi_auth import Credentials


PYTH_SERIES = {
    "GOLD": "Metal.Index.GOLD/USD",
    "SILVER": "Metal.Index.SILVER/USD",
    "PLATINUM": "Metal.XPT/USD",
    "PALLADIUM": "Metal.XPD/USD",
    "WTI": "Commodities.Index.PYTHOIL/USD",
    "BRENT": "Commodities.Index.BRENT/USD",
    "NATGAS": "Commodities.Index.NATGAS/USD",
    "COPPER": "Commodities.Index.COPPER/USD",
    "COFFEE": "Commodities.Index.RCOFFEE/USc",
    "DJIA": "Equity.Index.US30/USD",
}


def reference_id(ticker, title, rules):
    rules = rules or ""
    cf = re.search(r"CF Benchmarks['’]\s+(BRTI|[A-Z0-9]+USD_?RTI)\b", rules)
    if cf:
        return "cf", cf[1].replace("USDRTI", "USD_RTI")
    asset = ticker.split("-", 1)[0].removeprefix("KX").removesuffix("15M")
    fx = re.search(r"\b([A-Z]{3}/[A-Z]{3})\b", title or "")
    if fx and "Pyth" in rules:
        return "pyth", f"FX.{fx[1]}"
    treasury = re.fullmatch(r"(2|5|10|30)YRRATE", asset)
    if treasury and "Pyth" in rules:
        return "pyth", f"InterestRate.US{treasury[1]}Y"
    symbol = PYTH_SERIES.get(asset)
    if symbol:
        return "pyth", symbol
    return None


class ReferencePrices:
    def __init__(self, env_file):
        self.env_file = env_file
        self.prices = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        asyncio.run(self.stream())

    async def stream(self):
        path = "/trade-api/ws/v2"
        backoff = 2
        while not self.stop.is_set():
            try:
                credentials = Credentials(self.env_file)
                async with connect("wss://external-api-ws.kalshi.com" + path,
                                   extra_headers=credentials.headers("GET", path), open_timeout=10) as ws:
                    for command, (channel, field) in enumerate(
                        (("cfbenchmarks_value", "index_ids"), ("pyth_value", "underlying_tickers")), 1
                    ):
                        await ws.send(json.dumps({"id": command, "cmd": "subscribe",
                                                  "params": {"channels": [channel], field: ["all"]}}))
                    while not self.stop.is_set():
                        message = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
                        kind, msg = message["type"], message.get("msg", {})
                        if kind == "cfbenchmarks_value":
                            data = json.loads(msg["data"])
                            if data.get("type") != "value":
                                continue
                            key = ("cf", msg["index_id"])
                            value, stamp = data["value"], data["time"]
                        elif kind == "pyth_value":
                            key = ("pyth", msg["underlying_ticker"])
                            value, stamp = msg["value_usd"], msg["source_ts_ms"]
                        else:
                            continue
                        with self.lock:
                            self.prices[key] = (value, int(stamp))
                        backoff = 2
            except Exception:
                if await asyncio.to_thread(self.stop.wait, backoff):
                    break
                backoff = min(backoff * 2, 30)

    def latest(self):
        threshold = time.time_ns() // 1_000_000 - 15_000
        with self.lock:
            return {key: value for key, (value, stamp) in self.prices.items() if stamp >= threshold}

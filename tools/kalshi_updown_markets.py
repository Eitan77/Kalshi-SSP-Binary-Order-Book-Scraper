"""Discover Kalshi's rolling 15-minute directional binary contracts."""

import re
import time
from functools import lru_cache

import requests

from kalshi_auth import rest_base


@lru_cache(maxsize=2)
def series_catalog(demo, hour):
    response = requests.get(rest_base(demo) + "/trade-api/v2/series",
                            params={"frequency": "fifteen_min"}, timeout=10)
    response.raise_for_status()
    return tuple(sorted(row["ticker"] for row in response.json()["series"]
                        if row["frequency"] == "fifteen_min"))


def discover_updown(demo, credentials):
    now = int(time.time())
    markets = []
    with requests.Session() as session:
        for series in series_catalog(demo, now // 3600):
            params = {"series_ticker": series, "min_close_ts": now - 600,
                      "max_close_ts": now + 1800, "limit": 100}
            while True:
                path = "/trade-api/v2/markets"
                url = rest_base(demo) + path
                response = session.get(url, params=params, timeout=8,
                                       headers=credentials.headers("GET", path))
                if response.status_code == 429:
                    time.sleep(2)
                    response = session.get(url, params=params, timeout=8,
                                           headers=credentials.headers("GET", path))
                response.raise_for_status()
                page = response.json()
                markets.extend(m for m in page["markets"]
                               if m["market_type"] == "binary"
                               and re.search(r"\b(?:up|down|higher|lower)\b", m["title"], re.I))
                time.sleep(.25)
                if not page.get("cursor"):
                    break
                params["cursor"] = page["cursor"]
    return markets

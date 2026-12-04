"""Native Kalshi market monitor that reads local recorder files."""
import argparse
import gzip
import json
import re
import threading
import time
import zlib
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import tkinter as tk
from tkinter import ttk

from kalshi_orderbook_recorder import Books, BookError
from kalshi_recorder_health import WorkerLock
from kalshi_reference_prices import ReferencePrices, reference_id

DEFAULT_ROOT = Path(__file__).resolve().parents[1] / "live" / "kalshi_ssp"
UPDOWN_ROOT = DEFAULT_ROOT.with_name("kalshi_updown_15m")


class GzipTail:
    """Read flushed gzip data without requiring a closed stream/footer."""
    def __init__(self, path, offset=0):
        self.path = path
        self.offset = offset
        self.decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
        self.pending = b""

    def read(self):
        with self.path.open("rb") as file:
            file.seek(self.offset)
            chunk = file.read(512 * 1024)
        self.offset += len(chunk)
        while chunk:
            if self.decoder.eof:
                self.decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
            self.pending += self.decoder.decompress(chunk)
            chunk = self.decoder.unused_data
        lines = self.pending.split(b"\n")
        self.pending = lines.pop()
        return [json.loads(line) for line in lines if line]


class Feed:
    def __init__(self, root, prediction=False):
        self.root = root
        self.prediction = prediction
        self.rows = {}
        self.activity = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.session = None
        self.tails = {}
        self.event_tails = {}
        self.market_info = {}
        self.current_markets = set()
        self.recent_markets = set()
        self.recorder_state = None
        self.books = Books()
        self.connection = None
        self.messages = 0
        self.last_receive = 0
        self.error = None
        self.first_raw = ""
        threading.Thread(target=self.run, daemon=True).start()

    def restore(self, session):
        self.books = Books()
        self.first_raw = ""
        self.last_receive = 0
        pointer = session / "latest_checkpoint.json"
        if not pointer.exists():
            return
        with gzip.open(session / json.loads(pointer.read_text())["file"], "rt") as file:
            checkpoint = json.load(file)
        if self.prediction and not checkpoint["books"]:
            for saved in sorted((session / "checkpoints").glob("*.json.gz"), reverse=True):
                with gzip.open(saved, "rt") as file:
                    previous = json.load(file)
                if previous["books"]:
                    checkpoint = previous
                    break
        cursor = checkpoint.get("raw_cursor") or {}
        if "next_member_offset_bytes" not in cursor:
            return
        self.first_raw = cursor["file"]
        path = session / self.first_raw
        self.tails[path] = GzipTail(path, cursor["next_member_offset_bytes"])
        self.connection = checkpoint["connection_id"]
        self.last_receive = checkpoint["last_recv_ns"]
        for ticker, book in checkpoint["books"].items():
            quote = self.books.apply(
                {"type": "orderbook_snapshot", "sid": 0, "seq": 0,
                 "msg": {"market_ticker": ticker, **book}}, check_sequence=False)
            self.rows[ticker] = dict(quote, received=self.last_receive, valid=True)

    def consume(self, envelope):
        connection = envelope["connection_id"]
        received = envelope["recv_ns"]
        if connection != self.connection:
            self.connection = connection
            self.books = Books()
            for row in self.rows.values():
                row["valid"] = False
        message = json.loads(envelope["raw"])
        kind, msg = message.get("type"), message.get("msg", {})
        self.messages += 1
        self.last_receive = received
        ticker = msg.get("market_ticker") if isinstance(msg, dict) else None
        if not ticker or kind not in ("trade", "ticker", "orderbook_snapshot", "orderbook_delta"):
            return
        row = self.rows.setdefault(ticker, {"ticker": ticker})
        price = msg.get("yes_price_dollars", msg.get("price_dollars", msg.get("price")))
        price_time = msg.get("ts_ms") or msg.get("ts", 0) * 1000
        if kind == "trade":
            size = msg.get("count_fp", msg.get("count"))
            activity = self.activity.setdefault(ticker, deque())
            activity.append((received, float(size)))
            while activity and activity[0][0] < received - 300_000_000_000:
                activity.popleft()
            row.update(trade_count=row.get("trade_count", 0)+1,
                       last_trade_ns=received, last_trade_size=size,
                       last_trade_price=price, last_trade_ts_ms=price_time or received // 1_000_000)
        # Coalesced ticker messages must not overwrite a newer trade price.
        if kind in ("ticker", "trade") and price is not None and price_time >= row.get("price_ts_ms", 0):
            row.update(last=price, price_received=received, price_ts_ms=price_time)
        try:
            quote = self.books.apply(message, check_sequence=not self.prediction)
        except BookError:
            self.books = Books()
            for item in self.rows.values():
                item["valid"] = False
            return
        if quote:
            row.update(quote, received=received, valid=True)

    def run(self):
        while not self.stop.is_set():
            try:
                sessions = sorted(p for p in self.root.iterdir() if p.is_dir() and list(p.glob("*_raw.jsonl.gz")))
                if not sessions:
                    self.stop.wait(.5)
                    continue
                session = sessions[-1]
                if session != self.session:
                    with self.lock:
                        self.tails = {}
                        self.event_tails = {}
                        self.market_info = {}
                        self.current_markets = set()
                        self.recent_markets = set()
                        self.rows = {}
                        self.activity = {}
                        self.connection = None
                        self.messages = 0
                        self.restore(session)
                        self.session = session
                for path in sorted(session.glob("*_events.jsonl.gz")):
                    tail = self.event_tails.setdefault(path, GzipTail(path))
                    for event in tail.read():
                        if event.get("event") == "metadata":
                            with self.lock:
                                self.market_info.update({m["ticker"]: m for m in event["markets"]})
                                if self.prediction:
                                    self.current_markets = {m["ticker"] for m in event["markets"]}
                                    if self.current_markets:
                                        self.recent_markets = self.current_markets
                if self.prediction:
                    health = self.root / "recorder_health.json"
                    if health.exists():
                        state = json.loads(health.read_text())
                        with self.lock:
                            self.recorder_state = state
                caught_up = True
                for path in sorted(session.glob("*_raw.jsonl.gz")):
                    if path.name < self.first_raw:
                        continue
                    tail = self.tails.setdefault(path, GzipTail(path))
                    batch = tail.read()
                    with self.lock:
                        for envelope in batch:
                            self.consume(envelope)
                        self.error = None
                    if tail.offset < path.stat().st_size:
                        caught_up = False
                        break  # Finish old files before processing the next hour.
                if caught_up:
                    self.stop.wait(.15)
            except Exception as exc:
                with self.lock:
                    self.error = type(exc).__name__ + ": " + str(exc)
                self.stop.wait(1)


def clock(ns):
    return datetime.fromtimestamp(ns / 1e9, timezone.utc).strftime("%H:%M:%S.%f")[:-3] if ns else "—"


def share_price(row, value):
    """Convert original per-contract USD using declared underlying units."""
    if value is None:
        return None
    if row.get("prediction"):
        return Decimal(str(value))
    try:
        units = Decimal(row["contract_size"]) * Decimal(row["underlying_multiplier"])
        return Decimal(str(value)) / units if units > 0 else None
    except (KeyError, TypeError, InvalidOperation):
        return None


def price_text(row, value):
    price = share_price(row, value)
    if price is None:
        return "—"
    text = format(price, ".6f").rstrip("0").rstrip(".")
    if "." not in text:
        return text + ".00"
    return text + "0" if len(text.split(".")[1]) == 1 else text


def midpoint_odds(row):
    bid, ask = row.get("bid"), row.get("ask")
    if bid is None or ask is None or not row.get("active"):
        return None
    bid, ask = Decimal(bid), Decimal(ask)
    if not 0 <= bid <= ask <= 1:
        return None
    up = (bid + ask) / 2
    if re.search(r"\b(?:down|lower)\b", row.get("title", ""), re.I):
        up = 1 - up
    return up


def underlying_text(row, value):
    if value is None:
        return "—"
    amount = Decimal(str(value))
    reference = row.get("reference") or ("", "")
    if reference[1].startswith("InterestRate."):
        return f"{amount:.5f}".rstrip("0").rstrip(".") + "%"
    if reference[1].startswith("FX."):
        return f"{amount:,.5f}"
    precision = 2 if abs(amount) >= 100 else 8
    whole, fraction = f"{amount:,.{precision}f}".split(".")
    return "$" + whole + "." + fraction.rstrip("0").ljust(2, "0")


class Monitor:
    BG, PANEL, MUTED = "#0c131d", "#131e2c", "#8298b0"
    GREEN, RED = "#50e0a4", "#ff7585"
    # Symbol, last, bid, ask, spread, sizes, timestamps: prices stay together.
    COLUMNS = (
        ("symbol", "SYMBOL / SSP CONTRACT", 18),
        ("last", "LAST TRADE", 10),
        ("bid", "BID", 11), ("ask", "ASK", 11),
        ("spread", "SPREAD", 9),
        ("bid_size", "BID SIZE", 9), ("ask_size", "ASK SIZE", 9),
        ("trade_5m", "TRADES · 5M", 9),
        ("received", "UPDATED · UTC", 13), ("age", "AGE", 7),
    )

    UPDOWN_COLUMNS = (
        ("symbol", "MARKET", 19), ("up", "UP ODDS", 9), ("down", "DOWN ODDS", 10),
        ("target", "TARGET", 13), ("underlying", "CURRENT PRICE", 14),
        ("last", "LAST YES", 9), ("bid", "YES BID", 8), ("ask", "YES ASK", 8),
        ("trade_5m", "TRADES · 5M", 10),
    )

    def __init__(self, root, folder, prediction=False, references=None):
        self.root, self.feed = root, Feed(folder, prediction)
        self.prediction = prediction
        self.references = references
        self.columns = self.UPDOWN_COLUMNS if prediction else self.COLUMNS
        self.current, self.previous, self.moves, self.trade_pulses = {}, {}, {}, {}
        self.selected = None
        self.sort_column, self.reverse = "trade_5m", True
        header = tk.Frame(root, bg=self.BG)
        header.pack(fill="x", padx=26, pady=(22, 8))
        tk.Label(header, text="KALSHI", bg=self.BG, fg="white", font=("Segoe UI", 23, "bold")).pack(side="left")
        tk.Label(header, text="  /  15-MINUTE UP/DOWN" if prediction else "  /  STOCK PERPETUALS",
                 bg=self.BG, fg=self.MUTED, font=("Segoe UI", 14)).pack(side="left", pady=(5, 0))
        self.now = tk.Label(header, bg=self.BG, fg="#d9e6f5", font=("Consolas", 12))
        self.now.pack(side="right")
        self.status = tk.Label(root, text="Loading recorded feed…", bg=self.BG, fg=self.GREEN, anchor="w", font=("Segoe UI", 11))
        self.status.pack(fill="x", padx=28, pady=(0, 16))
        toolbar = tk.Frame(root, bg=self.PANEL, padx=14, pady=12)
        toolbar.pack(fill="x", padx=24, pady=(0, 12))
        tk.Label(toolbar, text="FIND SYMBOL", bg=self.PANEL, fg=self.MUTED, font=("Segoe UI", 9, "bold")).pack(side="left", padx=(0, 12))
        self.search = tk.StringVar()
        self.search.trace_add("write", lambda *args: self.body.yview_moveto(0))
        tk.Entry(toolbar, textvariable=self.search, bg="#213248", fg="white", insertbackground="white", relief="flat", font=("Segoe UI", 12), width=22).pack(side="left", ipady=4)
        self.sort_mode = tk.StringVar(value="Most trades (5m)")
        sorter = ttk.Combobox(toolbar, textvariable=self.sort_mode, state="readonly", width=21,
                             values=("Most trades (5m)", "Most contracts (5m)", "Latest trade", "Symbol A–Z"), font=("Segoe UI", 11))
        sorter.pack(side="left", padx=(16, 0), ipady=3)
        sorter.bind("<<ComboboxSelected>>", self.activity_sort)
        self.show_finalized = tk.BooleanVar(value=False)
        if prediction:
            ttk.Checkbutton(toolbar, text="Show finalized", variable=self.show_finalized,
                            command=self.reset_view).pack(side="left", padx=(16, 0))
        tk.Label(toolbar, text="▲ UPTICK", bg=self.PANEL, fg=self.GREEN, font=("Segoe UI", 9, "bold")).pack(side="left", padx=(22, 8))
        tk.Label(toolbar, text="▼ DOWNTICK", bg=self.PANEL, fg=self.RED, font=("Segoe UI", 9, "bold")).pack(side="left", padx=8)
        units = "ODDS FROM YES BID/ASK MIDPOINT" if prediction else "STOCK-EQUIV USD · SIZES IN CONTRACTS"
        tk.Label(toolbar, text=units, bg=self.PANEL, fg=self.MUTED, font=("Segoe UI", 9)).pack(side="right")
        frame = tk.Frame(root, bg=self.BG)
        frame.pack(fill="both", expand=True, padx=24)
        self.head = tk.Canvas(frame, height=42, bg="#1b2a3c", highlightthickness=0)
        self.head.pack(fill="x", padx=(0, 15))
        scroll = ttk.Scrollbar(frame, orient="vertical")
        scroll.pack(side="right", fill="y")
        self.body = tk.Canvas(frame, bg=self.PANEL, highlightthickness=0, yscrollcommand=scroll.set)
        self.body.pack(fill="both", expand=True)
        scroll.configure(command=self.body.yview)
        self.body.bind("<MouseWheel>", lambda e: self.body.yview_scroll(int(-e.delta / 120), "units"))
        self.body.bind("<Button-1>", self.select)
        self.head.bind("<Button-1>", self.sort)
        self.body.bind("<Configure>", lambda e: self.draw())
        self.tape = tk.Label(root, text="Recent executions will appear here. A white flash means a trade at the same price.", bg=self.BG, fg="#dfedfa", anchor="w", font=("Consolas", 10, "bold"))
        self.tape.pack(fill="x", padx=28, pady=(12, 0))
        self.detail = tk.Label(root, text="Click a row for contract details. Green/red arrows show recent price changes.", bg=self.BG, fg="#c0d0e2", anchor="w", font=("Segoe UI", 10))
        self.detail.pack(fill="x", padx=28, pady=(12, 4))
        self.path_label = tk.Label(root, bg=self.BG, fg="#59728d", anchor="w", font=("Segoe UI", 9))
        self.path_label.pack(fill="x", padx=28, pady=(0, 14))
        self.display = []
        self.feed_lag = None
        self.refresh()

    def symbol(self, ticker, row=None):
        if self.prediction:
            title = (row or {}).get("title", "")
            name = re.split(r"\s+(?:price\s+)?(?:up|down|higher|lower)\b", title, maxsplit=1, flags=re.I)
            if len(name) > 1 and name[0]:
                return name[0]
            return ticker.split("-", 1)[0].removeprefix("KX").removesuffix("15M")
        return ticker.removeprefix("KX").removesuffix("PERP")

    @staticmethod
    def expiry_text(row):
        close = row.get("close_time")
        if not close:
            return ""
        local = datetime.fromisoformat(close).astimezone()
        return f"Closes {local.strftime('%I:%M %p').lstrip('0')}"

    @staticmethod
    def number(value):
        if value is None:
            return "—"
        text = str(value)
        if "." in text:
            text = text.rstrip("0").rstrip(".")
        return text

    def edges(self):
        width = max(self.body.winfo_width(), 1000)
        total = sum(c[2] for c in self.columns)
        edges, x = [], 0
        for key, label, weight in self.columns:
            if self.prediction and key == "trade_5m" and self.sort_column == "contracts_5m":
                key, label = "contracts_5m", "CONTRACTS · 5M"
            next_x = x + width * weight / total
            edges.append((key, label, x, next_x))
            x = next_x
        return edges

    def sort(self, event):
        for key, label, left, right in self.edges():
            if left <= event.x < right:
                self.reverse = not self.reverse if self.sort_column == key else False
                self.sort_column = key
                self.sort_mode.set("Column: " + label)
                self.draw()
                break

    def activity_sort(self, event=None):
        self.sort_column, self.reverse = {
            "Most trades (5m)": ("trade_5m", True),
            "Most contracts (5m)": ("contracts_5m", True),
            "Latest trade": ("last_trade_ns", True),
            "Symbol A–Z": ("symbol", False),
        }[self.sort_mode.get()]
        self.reset_view()

    def reset_view(self):
        self.body.yview_moveto(0)
        self.draw()

    def select(self, event):
        index = int(self.body.canvasy(event.y) // 54)
        if index < len(self.display):
            self.selected = self.display[index][0]
            self.draw()

    def draw(self):
        if not hasattr(self, "body"):
            return
        now = time.time_ns()
        query = self.search.get().strip().casefold()
        rows = [(ticker, row) for ticker, row in self.current.items()
                if (not self.prediction or self.show_finalized.get() or row.get("status") != "finalized")
                and (query in ticker.casefold() or query in self.symbol(ticker, row).casefold())]
        def sort_key(item):
            ticker, row = item
            key = self.sort_column
            if key == "symbol": return self.symbol(ticker, row)
            if key in ("trade_5m", "contracts_5m"):
                return (row.get(key, 0), row.get("last_trade_ns", 0), self.symbol(ticker, row))
            if key == "age": return -row.get("received", 0)
            if key == "spread":
                price = share_price(row, Decimal(row["ask"])-Decimal(row["bid"])) if row.get("ask") and row.get("bid") else None
                return price if price is not None else float("-inf")
            if key in ("last", "bid", "ask"):
                price = share_price(row, row.get(key))
                return price if price is not None else float("-inf")
            try: return float(row.get(key) or "-inf")
            except ValueError: return float("-inf")
        self.display = sorted(rows, key=sort_key, reverse=self.reverse)
        if self.prediction:
            self.display.sort(key=lambda item: not item[1].get("active"))
            if self.selected is not None and all(ticker != self.selected for ticker, _ in rows):
                self.selected = None
        edges = self.edges()
        self.head.delete("all")
        for key, label, left, right in edges:
            color = self.GREEN if key in ("bid", "up") else self.RED if key in ("ask", "down") else "#a8bed5"
            suffix = (" ▼" if self.reverse else " ▲") if key==self.sort_column else ""
            self.head.create_text(left + 14 if key=="symbol" else right - 14, 21,
                                  text=label + suffix, anchor="w" if key=="symbol" else "e", fill=color, font=("Segoe UI", 9, "bold"))
        self.body.configure(scrollregion=(0, 0, max(self.body.winfo_width(), 1000), max(1, len(rows))*54))
        top = max(0, int(self.body.canvasy(0) // 54)-1)
        bottom = min(len(rows), top + self.body.winfo_height() // 54 + 4)
        self.body.delete("all")
        for index in range(top, bottom):
            ticker, row = self.display[index]
            y = index * 54
            valid = (row.get("valid") and self.feed_lag is not None and self.feed_lag < 5
                     and (not self.prediction or row.get("active")))
            bg = "#233d53" if ticker==self.selected else "#152332" if index%2==0 else "#111d2a"
            self.body.create_rectangle(0, y, self.body.winfo_width(), y+54, fill=bg, outline="")
            self.body.create_line(0, y+53, self.body.winfo_width(), y+53, fill="#203044")
            age = (now-row["received"])/1e9 if row.get("received") else None
            bid, ask = row.get("bid"), row.get("ask")
            values = {k:self.number(row.get(k)) for k in ("last", "bid", "ask", "bid_size", "ask_size")}
            values.update({k: price_text(row, row.get(k)) for k in ("last", "bid", "ask")})
            values.update(spread=price_text(row, Decimal(ask)-Decimal(bid)) if bid is not None and ask is not None else "—",
                          received=clock(row.get("received")), age=f"{age:.1f}s" if age is not None else "—",
                          trade_5m=str(row.get("trade_5m", 0)))
            if self.prediction:
                up = row.get("up") if valid else None
                values.update(up=f"{up:.1%}" if up is not None else "—",
                              contracts_5m=self.number(row.get("contracts_5m", 0)),
                              down=f"{1-up:.1%}" if up is not None else "—",
                              target=underlying_text(row, row.get("target")),
                              underlying=underlying_text(row, row.get("underlying")))
            for key, label, left, right in edges:
                if key=="symbol":
                    self.body.create_text(left+14, y+19, text=self.symbol(ticker, row), anchor="w", fill="#f3f8ff", font=("Segoe UI", 15, "bold"))
                    state = row.get("status", "").upper() if self.prediction else ""
                    if not row.get("valid") and not state:
                        state = "RESET"
                    label = (self.expiry_text(row) or ticker) if self.prediction else ticker
                    subtitle = f"{label}  ·  {state}" if state else label
                    self.body.create_text(left+14, y+39, text=subtitle, anchor="w", fill=self.MUTED, font=("Segoe UI", 8))
                    continue
                color = self.GREEN if key in ("bid", "up") else self.RED if key in ("ask", "down") else "#e0eaf5"
                text = values[key]
                movement = self.moves.get((ticker, key))
                if movement and now-movement[1]<2_000_000_000 and valid:
                    color = self.GREEN if movement[0]>0 else self.RED
                    text = ("▲ " if movement[0]>0 else "▼ ") + text
                    self.body.create_rectangle(left+5, y+9, right-5, y+45, fill="#163d34" if movement[0]>0 else "#402431", outline="")
                elif key=="last" and now-self.trade_pulses.get(ticker, 0)<2_000_000_000 and valid:
                    text = "• " + text
                    color = "#ffffff"
                    self.body.create_rectangle(left+5, y+5, right-5, y+49, fill="#304c6b", outline="")
                if not valid and key != "underlying": color="#9d8d78"
                self.body.create_text(right-14, y+18 if key=="last" else y+27, text=text, anchor="e", fill=color,
                                      font=("Consolas", 12, "bold"))
                if key=="last":
                    trade_ts = row.get("price_ts_ms")
                    self.body.create_text(right-14, y+39, text=clock(trade_ts*1_000_000)[:-4] if trade_ts else "—", anchor="e", fill="#e0eaf5", font=("Consolas", 9, "bold"))
        if not rows and not self.search.get().strip():
            self.body.create_text(24, 28, text=self.empty_message, anchor="w",
                                  fill=self.MUTED, font=("Segoe UI", 11))
        if self.selected in self.current:
            row=self.current[self.selected]
            flag=" · LOCKED/CROSSED" if row.get("locked_or_crossed") else ""
            units = share_price(row, "1")
            if self.prediction:
                reference = row.get("reference")
                provider = {"cf": "CF Benchmarks", "pyth": "Pyth"}.get(reference[0]) if reference else None
                source = f"{provider} {reference[1]}" if provider else "Reference unavailable"
                target, current = row.get("target"), row.get("underlying")
                difference = ""
                if target is not None and current is not None:
                    gap = Decimal(str(current)) - Decimal(str(target))
                    difference = f" · {underlying_text(row, abs(gap))} {'above' if gap > 0 else 'below'} target" if gap else " · At target"
                scaling = f"{self.selected} · {source}{difference}"
            else:
                scaling = f"1 share exposure = {self.number(units)} contracts" if units is not None else "Awaiting contract scaling metadata"
            self.detail.config(text=f"{self.symbol(self.selected, row)}   ·   {scaling}   ·   Raw contract last ${row.get('last', '—')}   ·   5m: {row.get('trade_5m', 0):,} trades / {self.number(row.get('contracts_5m', 0))} contracts{flag}")

    def refresh(self):
        now = time.time_ns()
        references = self.references.latest() if self.references else {}
        with self.feed.lock:
            health = self.feed.recorder_state or {}
            requested = set(health.get("requested_markets", self.feed.current_markets))
            eligible = self.feed.rows
            if self.prediction:
                eligible = self.feed.current_markets or self.feed.recent_markets or self.feed.rows
            rows = {k: dict(v, prediction=self.prediction) for k, v in self.feed.rows.items() if k in eligible}
            for ticker, row in rows.items():
                metadata = self.feed.market_info.get(ticker, {})
                row.update({k: metadata[k] for k in ("contract_size", "underlying_multiplier", "close_time", "status", "title") if k in metadata})
                row["active"] = ticker in requested and row.get("status") == "active"
                if self.prediction:
                    row["reference"] = reference_id(ticker, metadata.get("title"), metadata.get("rules_primary"))
                    row["target"] = metadata.get("floor_strike")
                    row["underlying"] = references.get(row["reference"])
                    row["up"] = midpoint_odds(row)
                    row["down"] = 1 - row["up"] if row["up"] is not None else None
            for ticker, activity in self.feed.activity.items():
                while activity and activity[0][0] < now - 300_000_000_000:
                    activity.popleft()
                if ticker in rows:
                    rows[ticker].update(trade_5m=len(activity), contracts_5m=sum(q for ts,q in activity))
            count, last, session, error = self.feed.messages, self.feed.last_receive, self.feed.session, self.feed.error
        self.feed_lag = (now-last)/1e9 if last else None
        for ticker, row in rows.items():
            old = self.previous.get(ticker, {})
            if old and row.get("trade_count", 0)>old.get("trade_count", 0) and row.get("last_trade_ns", 0)>now-3_000_000_000:
                self.trade_pulses[ticker] = now
            for key in ("last", "bid", "ask"):
                if row.get(key) is not None and old.get(key) is not None and row[key]!=old[key] and old.get("valid") and row.get("valid"):
                    change = float(row[key])-float(old[key])
                    if change: self.moves[(ticker,key)]=(1 if change>0 else -1, now)
        self.previous = rows
        self.current = rows
        live = self.feed_lag is not None and self.feed_lag < 5 and bool(rows)
        ready = sum(bool(r.get("valid")) for r in rows.values())
        executions = sum(r.get("trade_count", 0) for r in rows.values())
        state = "LIVE" if live else "CONNECTING / FEED STALE"
        self.empty_message = "Waiting for recorded order books."
        if self.prediction:
            active = sum(row["active"] for row in rows.values())
            connected = (health.get("state") == "connected" and
                         now - health.get("heartbeat_ns", 0) < 20_000_000_000)
            if not active:
                live = False
                state = "NO OPEN 15M MARKETS" if connected else "CONNECTING / FEED STALE"
                self.empty_message = ("Waiting for Kalshi to list the next 15-minute contracts."
                                      if connected else self.empty_message)
                if rows:
                    state += " · SHOWING LAST RECORDED BOOKS"
        self.status.config(text=f"● {state}    {ready}/{len(rows)} books   ·   {executions:,} executions   ·   {count:,} feed messages   ·   Last feed {clock(last)} UTC" + (f"   ·   {error}" if error else ""), fg=self.GREEN if live else "#efb16c")
        recent = sorted(((t,r) for t,r in rows.items() if r.get("last_trade_ns")), key=lambda item:item[1]["last_trade_ns"], reverse=True)[:4]
        suffix = "/contract" if self.prediction else "/share"
        if recent:
            self.tape.config(text="LATEST PRINTS   " + "   |   ".join(f"{self.symbol(t, r)} ${price_text(r, r['last_trade_price'])}{suffix} · {self.number(r['last_trade_size'])} ct  {clock(r['last_trade_ts_ms']*1_000_000)[:-4]}" for t,r in recent))
        self.now.config(text=datetime.now(timezone.utc).strftime("%b %d, %Y   %H:%M:%S UTC"))
        self.path_label.config(text=str(session or self.feed.root))
        self.draw()
        self.root.after(500, self.refresh)

def main(configure=None, start=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    parser.add_argument("--updown-root", type=Path, default=UPDOWN_ROOT)
    parser.add_argument("--show-updown", action="store_true")
    parser.add_argument("--env-file", default=".env.kalshi.readonly")
    if configure:
        configure(parser)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    try:
        lock = WorkerLock(args.root / "monitor.lock")
    except RuntimeError:
        raise SystemExit(0)
    root = tk.Tk()
    root.title("Kalshi · Live market monitor")
    root.geometry("1380x850")
    root.minsize(1100, 540)
    tabs = ttk.Notebook(root)
    tabs.pack(fill="both", expand=True)
    references = ReferencePrices(args.env_file)
    monitors = []
    for name, folder, prediction in (("Stock Perps", args.root, False),
                                     ("15m Up/Down", args.updown_root, True)):
        tab = tk.Frame(tabs, bg=Monitor.BG)
        tabs.add(tab, text=name)
        monitors.append(Monitor(tab, folder, prediction, references if prediction else None))
    if args.show_updown:
        tabs.select(1)
    shutdown = None
    try:
        if start:
            shutdown = start(args)
        root.mainloop()
    finally:
        references.stop.set()
        for monitor in monitors:
            monitor.feed.stop.set()
        lock.close()
        if shutdown:
            shutdown()


if __name__ == "__main__":
    main()

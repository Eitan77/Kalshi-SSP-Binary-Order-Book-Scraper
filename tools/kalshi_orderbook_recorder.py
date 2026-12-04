"""Read-only SSP full-depth WebSocket recorder. Ctrl+C stops cleanly."""
import argparse
import asyncio
import gzip
import json
import logging
import os
import statistics
from collections import defaultdict
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import requests
from websockets.legacy.client import connect
from websockets.exceptions import InvalidStatusCode, ConnectionClosed

from kalshi_auth import Credentials, rest_base, verify_read_only
from kalshi_recorder_health import WorkerLock, atomic_json
from kalshi_updown_markets import discover_updown

LOG = logging.getLogger("kalshi-recorder")
WS_PATH = "/trade-api/ws/v2/margin"


class BookError(ValueError):
    pass


class Books:
    def __init__(self):
        self.books = {}
        self.sequences = {}

    def apply(self, message, *, check_sequence=True):
        kind = message.get("type")
        if kind not in ("orderbook_snapshot", "orderbook_delta"):
            return None
        sid, seq, msg = message["sid"], message["seq"], message["msg"]
        previous = self.sequences.get(sid)
        if check_sequence and previous is not None and seq != previous + 1:
            raise BookError(f"Sequence gap on subscription {sid}: {previous} -> {seq}")
        ticker = msg["market_ticker"]
        if kind == "orderbook_snapshot":
            if "yes_dollars_fp" in msg or "no_dollars_fp" in msg:
                self.books[ticker] = {
                    "bid": {Decimal(p): Decimal(q) for p, q in msg.get("yes_dollars_fp") or [] if Decimal(q) > 0},
                    "ask": {1 - Decimal(p): Decimal(q) for p, q in msg.get("no_dollars_fp") or [] if Decimal(q) > 0},
                }
            else:
                self.books[ticker] = {side: {Decimal(p): Decimal(q) for p, q in (msg.get(side) or [])
                                            if Decimal(q) > 0} for side in ("bid", "ask")}
        else:
            if ticker not in self.books:
                raise BookError(f"Delta before snapshot: {ticker}")
            side = msg["side"]
            if side in ("yes", "no"):
                price = Decimal(msg["price_dollars"])
                price = 1 - price if side == "no" else price
                side = "bid" if side == "yes" else "ask"
                delta = Decimal(msg["delta_fp"])
            else:
                price, delta = Decimal(msg["price"]), Decimal(msg["delta"])
            levels = self.books[ticker][side]
            quantity = levels.get(price, Decimal(0)) + delta
            if quantity < 0:
                raise BookError(f"Negative level quantity: {ticker}")
            if quantity:
                levels[price] = quantity
            else:
                levels.pop(price, None)
        self.sequences[sid] = seq
        book = self.books[ticker]
        bid, ask = max(book["bid"], default=None), min(book["ask"], default=None)
        return {"ticker": ticker, "sid": sid, "seq": seq, "source_type": kind,
                "exchange_ts_ms": msg.get("ts_ms"), "sending_ts_ms": message.get("sending_ts_ms"),
                "bid": str(bid) if bid is not None else None,
                "bid_size": str(book["bid"][bid]) if bid is not None else None,
                "ask": str(ask) if ask is not None else None,
                "ask_size": str(book["ask"][ask]) if ask is not None else None,
                "locked_or_crossed": bid is not None and ask is not None and bid >= ask}


class Journal:
    """Hourly gzip JSONL, explicit raw cursors, and periodic durable flushing."""
    def __init__(self, root):
        self.root, self.files, self.lines = root, {}, {}
        self.hour = None
        self.raw_cursor = None
        self.durable_cursor = None

    def write(self, stream, row):
        hour = datetime.now(timezone.utc).strftime("%Y%m%dT%H")
        if hour != self.hour:
            self.close()
            self.hour, self.lines = hour, {}
        if stream not in self.files:
            self.files[stream] = gzip.open(self.root / f"{hour}_{stream}.jsonl.gz", "at", encoding="utf-8", compresslevel=3)
        self.files[stream].write(json.dumps(row, separators=(",", ":")) + "\n")
        self.lines[stream] = self.lines.get(stream, 0) + 1
        if stream == "raw":
            self.raw_cursor = {"file": f"{hour}_raw.jsonl.gz", "line": self.lines[stream]}
        return self.raw_cursor

    def flush(self, durable=False):
        for stream, file in self.files.items():
            file.flush()
            if durable:
                with (self.root / f"{self.hour}_{stream}.jsonl.gz").open("r+b") as raw:
                    os.fsync(raw.fileno())
        if durable:
            self.durable_cursor = dict(self.raw_cursor) if self.raw_cursor else None

    def close(self):
        self.flush(durable=True)
        for file in self.files.values():
            file.close()
        self.files.clear()

    def checkpoint(self, books, connection_id, requested, last_recv_ns):
        self.flush(durable=True)
        # Finish a gzip member at the checkpoint. Replay can seek directly to the
        # following member instead of decompressing the beginning of the hour.
        raw_stream = self.files.pop("raw", None)
        cursor = dict(self.raw_cursor) if self.raw_cursor else None
        if raw_stream:
            raw_stream.close()
            raw_path = self.root / cursor["file"]
            with raw_path.open("r+b") as file:
                os.fsync(file.fileno())
            cursor["next_member_offset_bytes"] = raw_path.stat().st_size
            self.raw_cursor = cursor
        stamp = f"{time.time_ns()}"
        directory = self.root / "checkpoints"
        directory.mkdir(exist_ok=True)
        path = directory / f"{stamp}.json.gz"
        temporary = path.with_suffix(".tmp")
        value = {"schema_version": 1, "created_ns": time.time_ns(), "connection_id": connection_id,
                 "raw_cursor": cursor, "last_recv_ns": last_recv_ns,
                 "sequences": books.sequences, "requested_markets": sorted(requested),
                 "initialized_markets": sorted(books.books),
                 "missing_markets": sorted(set(requested)-books.books.keys()),
                 "books": {ticker: {side: [[str(p), str(q)] for p,q in sorted(levels.items())]
                                     for side,levels in sides.items()} for ticker,sides in books.books.items()}}
        with gzip.open(temporary, "wt", encoding="utf-8", compresslevel=3) as file:
            json.dump(value, file, separators=(",", ":"))
        with temporary.open("r+b") as file:
            os.fsync(file.fileno())
        os.replace(temporary, path)
        atomic_json(self.root / "latest_checkpoint.json", {"file": str(path.relative_to(self.root)),
                                                          "raw_cursor": cursor})
        self.write("events", {"event": "checkpoint", "recv_ns": time.time_ns(),
                              "file": str(path.relative_to(self.root)), "raw_cursor": cursor})
        return value


def timing(message, received):
    sending = message.get("sending_ts_ms")
    event = message.get("msg", {}).get("ts_ms")
    return {"sending_lag_ms": received/1e6-sending if sending is not None else None,
            "event_age_ms": received/1e6-event if event is not None else None}


def lag_summary(samples):
    result = {}
    for key, values in samples.items():
        if values:
            ordered = sorted(values)
            result[key] = {"n": len(values), "min": ordered[0], "p50": statistics.median(ordered),
                           "p95": ordered[min(len(ordered)-1, int(.95*len(ordered)))], "max": ordered[-1]}
    return result


def discover(demo, explicit, asset_classes):
    response = requests.get(rest_base(demo) + "/trade-api/v2/margin/markets", timeout=20)
    response.raise_for_status()
    markets = response.json()["markets"]
    by_ticker = {m["ticker"]: m for m in markets}
    if explicit:
        missing = set(explicit) - by_ticker.keys()
        if missing:
            raise ValueError(f"Unknown perps tickers: {sorted(missing)}")
        return [by_ticker[t] for t in explicit]
    # Include inactive (temporarily halted/outside session) instruments, exclude closed.
    return [m for m in markets if m.get("status") != "closed" and m.get("asset_class") in asset_classes]


async def record(args, credentials, journal, stop=None):
    host = "external-api-margin-ws.demo.kalshi.co" if args.demo else "external-api-margin-ws.kalshi.com"
    ws_path = WS_PATH
    updown = getattr(args, "updown_15m", False)
    if updown:
        host = "external-api-ws.demo.kalshi.co" if args.demo else "external-api-ws.kalshi.com"
        ws_path = "/trade-api/ws/v2"

    def market_list():
        if updown:
            return discover_updown(args.demo, credentials)
        return discover(args.demo, args.tickers, args.asset_classes)
    end = time.monotonic() + args.seconds if args.seconds else float("inf")
    stop_file = args.output / "recorder.stop"

    def stopping():
        return (stop is not None and stop.is_set()) or stop_file.exists()
    health_path = args.output / "recorder_health.json"
    previous = json.loads(health_path.read_text()) if health_path.exists() else {}
    prior_boundary = previous.get("last_durable_recv_ns")
    delay, count, last_recv, last_durable_recv = 1, 0, 0, 0
    channels = ["orderbook_delta"] + (["trade", "ticker"] if args.trades else [])
    journal.write("events", {"event": "session_boundary", "recv_ns": time.time_ns(),
                              "previous_session": previous.get("session"),
                              "uncertain_since_ns": prior_boundary, "backfilled": False})
    status = {}

    def health(state, books=None, requested=(), connection_id=None, **extra):
        nonlocal last_durable_recv
        journal.flush(durable=True)
        last_durable_recv = last_recv or prior_boundary
        status.clear()
        status.update({"schema_version": 2, "worker_pid": os.getpid(), "session": str(journal.root),
                       "heartbeat_ns": time.time_ns(), "state": state,
                       "connection_id": connection_id, "messages": count,
                       "last_recv_ns": last_recv, "last_durable_recv_ns": last_durable_recv,
                       "durable_cursor": journal.durable_cursor,
                       "requested_markets": sorted(requested),
                       "initialized_markets": sorted(books.books) if books else [],
                       "missing_markets": sorted(set(requested)-books.books.keys()) if books else sorted(requested),
                       **extra})
        atomic_json(health_path, status)

    while time.monotonic() < end and not stopping():
        connection_id = uuid.uuid4().hex
        books, requested, pending = Books(), set(), {}
        samples = defaultdict(list)
        channels_by_sid, channel_sequences = {}, {}
        metadata_task = None
        connection_started = last_checkpoint = time.monotonic()
        checkpoint_hour = None
        fully_checkpointed = False
        covered = set()
        invalid_boundary = False
        health("connecting", connection_id=connection_id)
        try:
            markets = await asyncio.to_thread(market_list)
            requested = set(m["ticker"] for m in markets)
            if not requested and not updown:
                raise ValueError("No matching SSP markets")
            journal.write("events", {"event": "metadata", "recv_ns": time.time_ns(), "markets": markets})
            async with connect("wss://" + host + ws_path,
                               extra_headers=credentials.headers("GET", ws_path),
                               ping_interval=20, ping_timeout=20, open_timeout=20,
                               max_size=16 * 1024 * 1024, max_queue=4096) as ws:
                now = time.monotonic()
                last_status = last_flush = last_health = now
                next_refresh = now + args.refresh_seconds
                pending = {ticker: now for ticker in requested}
                command_id = 0

                async def subscribe(tickers):
                    nonlocal command_id
                    for channel in channels:
                        command_id += 1
                        params = {"channels": [channel], "market_tickers": sorted(tickers)}
                        if channel == "orderbook_delta":
                            params["update_interval_ms"] = 0
                        await ws.send(json.dumps({"id": command_id, "cmd": "subscribe", "params": params}))

                journal.write("events", {"event": "connected", "recv_ns": time.time_ns(),
                                          "connection_id": connection_id, "tickers": sorted(requested)})
                if requested:
                    await subscribe(requested)
                if updown:
                    command_id += 1
                    await ws.send(json.dumps({"id": command_id, "cmd": "subscribe",
                                              "params": {"channels": ["market_lifecycle_v2"]}}))
                LOG.info("Connected: %s markets; output %s", len(requested), journal.root)
                while time.monotonic() < end and not stopping():
                    now = time.monotonic()
                    if now - last_flush >= 1:
                        journal.flush()
                        last_flush = now
                    if any(now-since > 45 for since in pending.values()):
                        raise BookError(f"Missing initial snapshots: {sorted(pending)}")
                    if now - last_health >= 5:
                        health("connected", books, requested, connection_id,
                               lag=lag_summary(samples), channel_sequences=channel_sequences)
                        last_health = now
                    if now - last_status >= 30:
                        summary = lag_summary(samples)
                        journal.write("events", {"event": "heartbeat", "recv_ns": time.time_ns(),
                                                  "connection_id": connection_id, "messages": count,
                                                  "requested_markets": sorted(requested),
                                                  "initialized_markets": sorted(books.books),
                                                  "pending_snapshots": sorted(pending), "lag": summary,
                                                  "channel_sequences": channel_sequences})
                        LOG.info("Messages %s; initialized books %s/%s; transport lag p95 %s ms",
                                 count, len(books.books), len(requested),
                                 summary.get("sending_lag_ms", {}).get("p95"))
                        samples.clear()
                        last_status = now
                    # Refresh REST metadata asynchronously WITHOUT interrupting the socket.
                    if metadata_task is None and now >= next_refresh:
                        metadata_task = asyncio.create_task(asyncio.to_thread(market_list))
                    if metadata_task is not None and metadata_task.done():
                        try:
                            refreshed = metadata_task.result()
                            current = {m["ticker"] for m in refreshed}
                            added = current-requested
                            journal.write("events", {"event": "metadata", "recv_ns": time.time_ns(),
                                                      "markets": refreshed, "added": sorted(added),
                                                      "no_longer_eligible": sorted(requested-current)})
                            # Keep existing subscriptions for audit continuity, including closed/renamed markets.
                            if added:
                                await subscribe(added)
                                requested.update(added)
                                pending.update({t: now for t in added})
                                fully_checkpointed = False
                                journal.write("events", {"event": "markets_added", "recv_ns": time.time_ns(),
                                                          "connection_id": connection_id, "tickers": sorted(added)})
                            if updown:
                                retired = requested - current
                                if retired:
                                    for sid, channel in channels_by_sid.items():
                                        if channel in channels:
                                            command_id += 1
                                            await ws.send(json.dumps({"id": command_id, "cmd": "update_subscription",
                                                                      "params": {"sids": [sid], "action": "delete_markets",
                                                                                 "market_tickers": sorted(retired)}}))
                                    requested.difference_update(retired)
                                    for ticker in retired:
                                        pending.pop(ticker, None)
                                        books.books.pop(ticker, None)
                        except (requests.RequestException, ValueError) as exc:
                            journal.write("events", {"event": "metadata_error", "recv_ns": time.time_ns(),
                                                      "reason": type(exc).__name__})
                        metadata_task = None
                        next_refresh = now + args.refresh_seconds
                    if books.books and (now-last_checkpoint >= args.checkpoint_seconds or
                                        checkpoint_hour != journal.hour or (not pending and not fully_checkpointed)):
                        journal.checkpoint(books, connection_id, requested, last_recv)
                        last_checkpoint, checkpoint_hour = now, journal.hour
                        fully_checkpointed = not pending
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=min(1, max(.001, end-now)))
                    except asyncio.TimeoutError:
                        continue
                    received, mono = time.time_ns(), time.monotonic_ns()
                    processing_start = time.perf_counter_ns()
                    if isinstance(raw, bytes):
                        raw = raw.decode("utf-8")
                    try:
                        message = json.loads(raw)
                    except ValueError:
                        journal.write("raw", {"recv_ns": received, "recv_monotonic_ns": mono,
                                              "connection_id": connection_id, "raw": raw})
                        raise
                    measurements = timing(message, received)
                    cursor = journal.write("raw", {"recv_ns": received, "recv_monotonic_ns": mono,
                                                   "connection_id": connection_id, "raw": raw, **measurements})
                    kind, msg = message.get("type"), message.get("msg", {})
                    count += 1
                    if kind == "error":
                        raise RuntimeError("Server rejected subscription; inspect raw journal")
                    if kind == "subscribed":
                        channels_by_sid[msg["sid"]] = msg["channel"]
                        journal.write("events", {"event": "subscription", "recv_ns": received,
                                                  "connection_id": connection_id, "sid": msg["sid"],
                                                  "channel": msg["channel"]})
                    sid, seq = message.get("sid"), message.get("seq")
                    if sid is not None and seq is not None:
                        previous_seq = channel_sequences.get(sid)
                        if previous_seq is not None and seq != previous_seq+1:
                            invalid_boundary = True
                            journal.write("events", {"event": "sequence_gap", "recv_ns": received,
                                                      "connection_id": connection_id, "sid": sid,
                                                      "channel": channels_by_sid.get(sid),
                                                      "expected_seq": previous_seq+1, "received_seq": seq,
                                                      "raw_cursor": cursor})
                            raise BookError(f"Subscription {sid} sequence {previous_seq} -> {seq}")
                    quote = None
                    if kind in ("orderbook_snapshot", "orderbook_delta"):
                        if not updown or msg["market_ticker"] in requested:
                            quote = books.apply(message, check_sequence=not updown)
                    if sid is not None and seq is not None:
                        channel_sequences[sid] = seq
                    if quote is not None:
                        ticker = quote["ticker"]
                        if kind == "orderbook_snapshot":
                            pending.pop(ticker, None)
                            if ticker not in covered:
                                journal.write("events", {"event": "coverage_start", "recv_ns": received,
                                                          "connection_id": connection_id, "ticker": ticker,
                                                          "snapshot_seq": seq, "sid": sid,
                                                          "raw_cursor": cursor, "uncertain_since_ns": prior_boundary,
                                                          "starts_with_snapshot": True})
                                covered.add(ticker)
                        journal.write("quotes", {"recv_ns": received, "connection_id": connection_id,
                                                 **measurements, **quote})
                    last_recv = received  # Only advance after successful validation and processing.
                    for key,value in measurements.items():
                        if value is not None:
                            samples[key].append(value)
                    samples["processing_ms"].append((time.perf_counter_ns()-processing_start)/1e6)
                    if not pending and now-connection_started > 30:
                        delay = 1
                # Graceful stop makes a final seekable, independently readable checkpoint.
                if books.books:
                    journal.checkpoint(books, connection_id, requested, last_recv)
        except Exception as exc:
            invalid_boundary = True
            reason = str(exc) if isinstance(exc, BookError) else type(exc).__name__
            journal.write("events", {"event": "gap", "recv_ns": time.time_ns(),
                                      "connection_id": connection_id, "reason": reason,
                                      "last_valid_recv_ns": last_recv, "channel_sequences": channel_sequences})
            LOG.exception("Recorder connection interrupted; rebuilding from fresh snapshots")
            health("reconnecting", books, requested, connection_id, error=reason)
        finally:
            if metadata_task is not None:
                metadata_task.cancel()
            boundary = {"event": "coverage_end", "recv_ns": time.time_ns(),
                        "connection_id": connection_id, "initialized_markets": sorted(covered),
                        "missing_markets": sorted(requested-covered),
                        "last_valid_recv_ns": last_recv, "channel_sequences": channel_sequences,
                        "reason": "interruption" if invalid_boundary else "requested_stop"}
            journal.write("events", boundary)
            health("reconnecting" if invalid_boundary else "stopped", books, requested, connection_id)
            prior_boundary = last_durable_recv or prior_boundary
        if invalid_boundary and not stopping():
            pause_until = min(end, time.monotonic() + delay)
            while time.monotonic() < pause_until and not stopping():
                await asyncio.sleep(min(0.5, max(0, pause_until-time.monotonic())))
            delay = min(delay*2, 60)
    health("stopped")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", default=".env.kalshi.readonly")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--tickers", nargs="+")
    parser.add_argument("--asset-classes", nargs="+", default=["Equities"])
    parser.add_argument("--seconds", type=float, default=0, help="0 records until stopped")
    parser.add_argument("--refresh-seconds", type=float, default=600, help="Refresh metadata in-place; socket stays connected")
    parser.add_argument("--checkpoint-seconds", type=float, default=60)
    parser.add_argument("--trades", action="store_true")
    parser.add_argument("--updown-15m", action="store_true")
    parser.add_argument("--demo", action="store_true")
    args = parser.parse_args()
    if args.updown_15m:
        if args.tickers:
            parser.error("--updown-15m discovers its own tickers")
        args.trades = True
        args.refresh_seconds = min(args.refresh_seconds, 30)
    if args.output is None:
        name = "kalshi_updown_15m" if args.updown_15m else "kalshi_ssp"
        args.output = Path(__file__).resolve().parents[1] / "live" / name
    if args.seconds < 0 or args.refresh_seconds < 1 or args.checkpoint_seconds < 1:
        parser.error("seconds must be nonnegative; refresh/checkpoint intervals must be at least 1")
    args.output = args.output.resolve()
    run_recorder(args)


def run_recorder(args, stop=None):
    args.output.mkdir(parents=True, exist_ok=True)
    lock = WorkerLock(args.output / "recorder.lock")
    (args.output / "recorder.stop").unlink(missing_ok=True)
    journal = None
    try:
        credentials = Credentials(args.env_file)
        verify_read_only(credentials, args.demo)
        root = args.output / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ_") + uuid.uuid4().hex[:8])
        root.mkdir(exist_ok=False)
        journal = Journal(root)
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
        journal.write("events", {"event": "start", "schema_version": 2, "recv_ns": time.time_ns(), "demo": args.demo})
        asyncio.run(record(args, credentials, journal, stop))
    except KeyboardInterrupt:
        LOG.info("Stopped")
    finally:
        if journal:
            journal.write("events", {"event": "stop", "recv_ns": time.time_ns()})
            journal.flush(durable=True)
            journal.close()
        lock.close()


if __name__ == "__main__":
    main()

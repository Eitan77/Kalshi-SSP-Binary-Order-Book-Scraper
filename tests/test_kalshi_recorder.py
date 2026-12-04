"""Focused offline checks: auth, scope isolation, book sequencing and persisted raw data."""
import base64
import gzip
import json
import sys
import asyncio
import time
from decimal import Decimal
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from kalshi_auth import Credentials, verify_read_only
from kalshi_create_readonly_key import create
from kalshi_orderbook_recorder import BookError, Books, Journal, record, timing, lag_summary
from kalshi_recorder_health import WorkerLock, atomic_json
from kalshi_recorder_supervisor import HealthWatch, stale_child, supervise


def test_prediction_book_no_bid_becomes_yes_ask():
    books = Books()
    snapshot = books.apply({"type": "orderbook_snapshot", "sid": 1, "seq": 1,
                            "msg": {"market_ticker": "KXBTC15M-test",
                                    "yes_dollars_fp": [["0.40", "2.50"]],
                                    "no_dollars_fp": [["0.55", "3.00"], ["0.50", "5.00"]]}})
    assert (snapshot["bid"], snapshot["ask"], snapshot["ask_size"]) == ("0.40", "0.45", "3.00")
    delta = books.apply({"type": "orderbook_delta", "sid": 1, "seq": 2,
                         "msg": {"market_ticker": "KXBTC15M-test", "side": "no",
                                 "price_dollars": "0.55", "delta_fp": "-3.00"}})
    assert (delta["ask"], delta["ask_size"]) == ("0.50", "5.00")


def save_credentials(path, key):
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                            serialization.NoEncryption()).decode()
    path.write_text('KALSHI_API_KEY_ID=test-id\nKALSHI_PRIVATE_KEY=' + json.dumps(pem) + '\n')
    return pem


@pytest.mark.parametrize("kind", ["rsa", "ed25519"])
def test_signatures(tmp_path, kind):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048) if kind == "rsa" else ed25519.Ed25519PrivateKey.generate()
    path = tmp_path / ".env"
    save_credentials(path, key)
    headers = Credentials(path).headers("get", "/test?excluded=1")
    msg = (headers["KALSHI-ACCESS-TIMESTAMP"] + "GET/test").encode()
    signature = base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"])
    if kind == "rsa":
        key.public_key().verify(signature, msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32), hashes.SHA256())
    else:
        key.public_key().verify(signature, msg)


def test_creation_explicit_read_scope_and_no_overwrite(tmp_path):
    source, output = tmp_path / "source.env", tmp_path / "readonly.env"
    save_credentials(source, ed25519.Ed25519PrivateKey.generate())
    child = ed25519.Ed25519PrivateKey.generate()
    pem = child.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                              serialization.NoEncryption()).decode()
    response = Mock(status_code=201)
    response.json.return_value = {"api_key_id": "child-id", "private_key": pem}
    with patch("kalshi_create_readonly_key.requests.post", return_value=response) as post:
        create(source, output, "recorder")
        assert post.call_args.kwargs["json"]["scopes"] == ["read"]
        assert Credentials(output).key_id == "child-id"
        with pytest.raises(FileExistsError):
            create(source, output, "recorder")
        assert post.call_count == 1


def test_recorder_refuses_write_scopes(tmp_path):
    source = tmp_path / "source.env"
    save_credentials(source, ed25519.Ed25519PrivateKey.generate())
    response = Mock()
    with patch("requests.get", return_value=response):
        response.json.return_value = {"api_keys": [{"api_key_id": "test-id", "scopes": ["read", "write"]}]}
        with pytest.raises(ValueError, match="server-reported"):
            verify_read_only(Credentials(source))
        response.json.return_value = {"api_keys": [{"api_key_id": "test-id", "scopes": ["read"]}]}
        verify_read_only(Credentials(source))


def snapshot(ticker="A", seq=1):
    return {"type": "orderbook_snapshot", "sid": 7, "seq": seq,
            "msg": {"market_ticker": ticker, "bid": [["1.001234", "3.25"]], "ask": [["1.002345", "4.00"]]}}


def delta(seq, quantity="-3.25"):
    return {"type": "orderbook_delta", "sid": 7, "seq": seq,
            "msg": {"market_ticker": "A", "side": "bid", "price": "1.001234", "delta": quantity}}


def test_decimal_book_cross_market_sequence_and_gap():
    books = Books()
    assert books.apply(snapshot())["bid"] == "1.001234"
    books.apply(snapshot("B", 2))  # Sequence belongs to subscription, not symbol.
    assert books.apply(delta(3))["bid"] is None
    with pytest.raises(BookError, match="Sequence gap"):
        books.apply(delta(5))
    with pytest.raises(BookError, match="before snapshot"):
        Books().apply(delta(1))
    books = Books()
    books.apply(snapshot())
    with pytest.raises(BookError, match="Negative"):
        books.apply(delta(2, "-4"))


def test_snapshot_replaces_book_and_journal_preserves_payload(tmp_path):
    books = Books()
    books.apply(snapshot())
    empty = snapshot(seq=2)
    empty["msg"] = {"market_ticker": "A"}
    assert books.apply(empty)["ask"] is None
    journal = Journal(tmp_path)
    payload = json.dumps(snapshot())
    journal.write("raw", {"raw": payload, "recv_ns": 123})
    journal.close()
    with gzip.open(next(tmp_path.glob("*raw*.gz")), "rt") as file:
        assert json.loads(file.readline())["raw"] == payload


def test_checkpoint_can_resume_exact_decimal_book(tmp_path):
    books, journal = Books(), Journal(tmp_path)
    for message in [snapshot(), delta(2, "1.25")]:
        journal.write("raw", {"raw": json.dumps(message)})
        books.apply(message)
    journal.checkpoint(books, "connection", {"A", "B"}, 123)
    pointer = json.loads((tmp_path / "latest_checkpoint.json").read_text())
    with gzip.open(tmp_path / pointer["file"], "rt") as file:
        checkpoint = json.load(file)
    resumed = Books()
    resumed.sequences = {int(sid): seq for sid,seq in checkpoint["sequences"].items()}
    resumed.books = {ticker: {side: {Decimal(p): Decimal(q) for p,q in levels}
                             for side,levels in sides.items()} for ticker,sides in checkpoint["books"].items()}
    assert checkpoint["raw_cursor"]["line"] == 2
    assert checkpoint["missing_markets"] == ["B"]
    assert resumed.apply(delta(3, "-1.00")) == books.apply(delta(3, "-1.00"))
    journal.write("raw", {"raw": json.dumps(delta(3, "-1.00"))})
    journal.close()
    with (tmp_path / checkpoint["raw_cursor"]["file"]).open("rb") as file:
        file.seek(checkpoint["raw_cursor"]["next_member_offset_bytes"])
        with gzip.GzipFile(fileobj=file, mode="rb") as stream:
            assert json.loads(json.loads(stream.readline())["raw"])["seq"] == 3


def test_lag_and_single_worker_lock(tmp_path):
    assert timing({"sending_ts_ms": 100, "msg": {"ts_ms": 90}}, 105_000_000) == {
        "sending_lag_ms": 5, "event_age_ms": 15}
    assert lag_summary({"lag": [-1, 2, 9]})["lag"]["p50"] == 2
    lock = WorkerLock(tmp_path / "lock")
    with pytest.raises(RuntimeError, match="Another worker"):
        WorkerLock(tmp_path / "lock")
    lock.close()
    WorkerLock(tmp_path / "lock").close()
    assert stale_child({"worker_pid": 4, "heartbeat_ns": time.time_ns()}, 4, 100, 45) is False
    assert stale_child({"worker_pid": 4, "heartbeat_ns": 0}, 4, 100, 45) is True


class FakeSocket:
    def __init__(self, gap=False):
        self.queue, self.commands, self.seq, self.gap = [], [], 0, gap

    async def send(self, raw):
        command = json.loads(raw)
        self.commands.append(command)
        channel = command["params"]["channels"][0]
        self.queue.append({"type": "subscribed", "msg": {"channel": channel, "sid": 7 if channel=="orderbook_delta" else 8}})
        if channel == "orderbook_delta":
            for ticker in command["params"]["market_tickers"]:
                self.seq += 1
                self.queue.append(snapshot(ticker, self.seq))
            if self.gap:
                self.queue.append(delta(self.seq+2))
                self.gap = False

    async def recv(self):
        if self.queue:
            return json.dumps(self.queue.pop(0))
        await asyncio.sleep(.01)
        return json.dumps({"type": "ticker", "msg": {}, "sending_ts_ms": time.time_ns()//1_000_000})


class FakeConnect:
    def __init__(self, socket): self.socket = socket
    async def __aenter__(self): return self.socket
    async def __aexit__(self, *args): pass


def read_events(path):
    values = []
    for file in path.glob("*_events.jsonl.gz"):
        with gzip.open(file, "rt") as stream:
            values.extend(json.loads(line) for line in stream)
    return values


def test_metadata_adds_markets_without_reconnecting(tmp_path):
    args = SimpleNamespace(output=tmp_path, seconds=.2, trades=False, demo=False, tickers=None,
                           asset_classes=["Equities"], refresh_seconds=.03, checkpoint_seconds=.03)
    socket, journal = FakeSocket(), Journal(tmp_path)
    calls = []
    def discover(*args):
        calls.append(1)
        return [{"ticker": "A"}] if len(calls)==1 else [{"ticker": "A"}, {"ticker": "B"}]
    with patch("kalshi_orderbook_recorder.discover", side_effect=discover), patch(
            "kalshi_orderbook_recorder.connect", return_value=FakeConnect(socket)) as connect:
        asyncio.run(record(args, Mock(), journal))
        assert connect.call_count == 1
    journal.close()
    events = read_events(tmp_path)
    assert any(e["event"]=="markets_added" and e["tickers"]==["B"] for e in events)
    assert {e["ticker"] for e in events if e["event"]=="coverage_start"} == {"A", "B"}
    assert not any(e["event"]=="gap" for e in events)
    assert len(list((tmp_path / "checkpoints").glob("*.gz"))) > 1


def test_sequence_gap_records_boundary_and_rebuilds(tmp_path):
    args = SimpleNamespace(output=tmp_path, seconds=1.25, trades=False, demo=False, tickers=None,
                           asset_classes=["Equities"], refresh_seconds=600, checkpoint_seconds=60)
    journal = Journal(tmp_path)
    sockets = [FakeSocket(gap=True), FakeSocket()]
    with patch("kalshi_orderbook_recorder.discover", return_value=[{"ticker": "A"}]), patch(
            "kalshi_orderbook_recorder.connect", side_effect=[FakeConnect(s) for s in sockets]):
        asyncio.run(record(args, Mock(), journal))
    journal.close()
    events = read_events(tmp_path)
    assert len([e for e in events if e["event"]=="connected"]) == 2
    gap = next(e for e in events if e["event"]=="sequence_gap")
    assert (gap["expected_seq"], gap["received_seq"]) == (2, 3)
    assert len([e for e in events if e["event"]=="coverage_start"]) == 2


def test_supervisor_restarts_failed_child(tmp_path):
    children = []
    def spawn(*args, **kwargs):
        child = Mock(pid=100+len(children))
        child.poll.return_value = 7
        children.append(child)
        if len(children)==2:
            (tmp_path / "supervisor.stop").touch()
        return child
    with patch("kalshi_recorder_supervisor.subprocess.Popen", side_effect=spawn):
        supervise(tmp_path, [])
    assert len(children)==2
    events = [json.loads(line) for line in (tmp_path / "supervisor_events.jsonl").read_text().splitlines()]
    assert any(e["event"]=="worker_exit" and e["returncode"]==7 for e in events)
    assert json.loads((tmp_path / "supervisor_status.json").read_text())["state"] == "stopped"


def test_watchdog_tolerates_transient_reads_and_confirms_stalls():
    watch = HealthWatch()
    fresh = {"worker_pid": 4, "heartbeat_ns": time.time_ns()}
    assert not watch.unresponsive(fresh, 4, 100, 45)
    assert not watch.unresponsive({}, 4, 102, 45)
    assert not watch.unresponsive({}, 4, 104, 45)
    stale = {"worker_pid": 4, "heartbeat_ns": 1}
    assert not watch.unresponsive(stale, 4, 106, 45)
    assert not watch.unresponsive(stale, 4, 108, 45)
    assert watch.unresponsive(stale, 4, 110, 45)
    assert not watch.unresponsive(fresh, 4, 112, 45)


def test_atomic_status_retries_transient_windows_sharing_failure(tmp_path):
    import os
    original = os.replace
    attempts = []
    def temporarily_locked(source, destination):
        attempts.append(1)
        if len(attempts)<3:
            raise PermissionError('temporary sharing violation')
        return original(source, destination)
    destination = tmp_path/'health.json'
    destination.write_text('{"previous":true}')
    with patch('kalshi_recorder_health.os.replace', side_effect=temporarily_locked):
        atomic_json(destination, {'updated':True})
    assert json.loads(destination.read_text()) == {'updated':True}
    assert len(attempts) == 3

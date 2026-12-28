#!/usr/bin/env python3
"""OpenAlgo market-data recorder for ticks and five-level depth from the OpenAlgo WebSocket proxy.

Connects to OPENALGO_WS_URL, authenticates with OPENALGO_API_KEY from .env and subscribes Depth mode
(5 levels) for Nifty 200 cash, or for the instruments in OPENALGO_INSTRUMENTS_FILE.
data_server.FullDepthWriter stores one SQLite session per day in full_depth_data/openalgo/recordings
(or RECORDINGS_DIR). Started by the systemd recorder timer on weekdays, or `python openalgo.py`.
Recorder only, with no order code. Plaintext ws:// is accepted only on loopback, malformed packets
become FEED_WARNING events, and a full event queue stops the process instead of dropping data.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import math
import os
import queue
import signal
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import websocket
from dotenv import load_dotenv

from data_server import SUMMARY_IDLE_GRACE_SEC, FullDepthWriter, is_listed_holiday, make_depth
from recorder_common import NIFTY200_MIN_SYMBOLS, load_nifty200_symbols, now, today_ts

# --- Configuration ---

BASE = Path(__file__).resolve().parent
# The settings below read the environment at import, so .env is loaded first. Variables that are
# already set, such as those from a systemd EnvironmentFile, take precedence.
load_dotenv(BASE / ".env")

API_KEY = os.getenv("OPENALGO_API_KEY", "").strip()
WS_URL = os.getenv("OPENALGO_WS_URL", "ws://127.0.0.1:8765").strip()
MARKET_OPEN = os.getenv("FULL_DEPTH_MARKET_OPEN", "09:15")
MARKET_CLOSE = os.getenv("FULL_DEPTH_MARKET_CLOSE", "15:30")
SHUTDOWN = os.getenv("FULL_DEPTH_SHUTDOWN_TIME", "15:35")
# Market-hours silence longer than this forces a reconnect. Recorder() requires it to be at least
# 5 s below data_server.SUMMARY_IDLE_GRACE_SEC.
STALE_SEC = float(os.getenv("OPENALGO_STALE_SEC", "30"))
MAX_CONNECT_ATTEMPTS = int(os.getenv("OPENALGO_CONNECT_MAX_ATTEMPTS", "10"))
# Time allowed for authentication, and again for the subscription acks after the last batch.
AUTH_TIMEOUT_SEC = float(os.getenv("OPENALGO_AUTH_TIMEOUT_SEC", "20"))
# Caps memory use: when the queue fills, the recorder stops rather than drop events.
QUEUE_MAX = int(os.getenv("DEPTH_QUEUE_MAX", "200000"))


def validate_ws_url(value: str) -> str:
    """Return `value` if it is wss://, or ws:// to a loopback IP (127.0.0.1 or ::1); else ValueError.

    Plaintext ws:// would expose the API key and market data on the network, so remote hosts need wss://.
    """
    parsed = urlparse(value)
    if parsed.scheme == "ws":
        if parsed.hostname not in {"127.0.0.1", "::1"}:
            raise ValueError(
                "ws:// OpenAlgo is allowed only on loopback; use certificate-verified wss:// remotely"
            )
    elif parsed.scheme != "wss":
        raise ValueError("OPENALGO_WS_URL must use ws:// loopback or wss://")
    if not parsed.hostname:
        raise ValueError("OPENALGO_WS_URL has no host")
    return value


# --- Symbols ---


def nifty200() -> list[dict[str, str]]:
    """NSE Nifty 200 cash instruments from the shared cached list (refreshed after 7 days)."""
    symbols = sorted({s.upper() for s in load_nifty200_symbols(BASE / "data/nifty200.csv")})
    if len(symbols) < NIFTY200_MIN_SYMBOLS:
        raise ValueError(f"Nifty 200 list has only {len(symbols)} symbols; refusing to use it")
    return [{"exchange": "NSE", "symbol": symbol, "segment": "CASH"} for symbol in symbols]


def instruments() -> list[dict[str, str]]:
    """Instruments from OPENALGO_INSTRUMENTS_FILE (CSV: exchange,symbol,segment), else Nifty 200 cash.

    ValueError if one (segment, symbol) pair appears on two exchanges.
    """
    configured = os.getenv("OPENALGO_INSTRUMENTS_FILE", "").strip()
    if not configured:
        return nifty200()
    result = []
    with open(configured, encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            result.append(
                {
                    "exchange": row["exchange"].strip().upper(),
                    "symbol": row["symbol"].strip().upper(),
                    "segment": (row.get("segment") or "CASH").strip().upper(),
                }
            )
    # Recorded rows are keyed by (segment, symbol), without the exchange. The same symbol on two
    # exchanges therefore needs two segment labels, or both streams would merge into one series.
    seen: dict[tuple[str, str], str] = {}
    for item in result:
        key = (item["segment"], item["symbol"])
        if key in seen and seen[key] != item["exchange"]:
            raise ValueError(
                f"{item['symbol']} appears on {seen[key]} and {item['exchange']} with segment "
                f"{item['segment']}; give each exchange a distinct segment label (for example BSE_CASH)"
            )
        seen[key] = item["exchange"]
    return result


# --- Message Parsing ---


def first(data: dict[str, Any], *names: str, default=None):
    """First non-None value among `names`, since OpenAlgo broker plugins name fields differently."""
    for name in names:
        if name in data and data[name] is not None:
            return data[name]
    return default


def epoch_seconds(value) -> float | None:
    """Epoch seconds from a number in s, ms or µs, or from an ISO-8601 string; None if it does not parse."""
    if value in (None, "") or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        try:
            return dt.datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    if not math.isfinite(number) or number <= 0:
        return None
    while number > 10_000_000_000:
        number /= 1000.0
    return number


def finite(value) -> float | None:
    """`value` as a finite float; None if it is missing, a bool, non-numeric, NaN or infinite."""
    if value in (None, "") or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def whole(value) -> int:
    """int from a number or numeric string such as "12" or "12.0" (missing is 0); ValueError otherwise."""
    if isinstance(value, bool):
        raise ValueError(f"quantity is a boolean: {value!r}")
    number = float(value or 0)
    if not math.isfinite(number):
        raise ValueError(f"non-finite quantity {value!r}")
    return int(number)


def levels(items) -> list[dict[str, int | float]]:
    """Up to five book levels as price/quantity/orders dicts, accepting each plugin's field names.

    A quantity or order count that is not a finite number raises ValueError, so the whole packet
    is skipped as malformed.
    """
    result = []
    for item in list(items or [])[:5]:
        result.append(
            {
                # A NaN or infinite price becomes an empty level (0), never a carried best bid or ask.
                "price": finite(first(item, "price", default=0)) or 0.0,
                "quantity": whole(first(item, "quantity", "qty", default=0)),
                "orders": whole(first(item, "orders", "no_of_orders", "num_of_orders", default=0)),
            }
        )
    return result


# --- Recorder ---


class Recorder:
    """OpenAlgo Depth WebSocket client that records one daily session.

    WebSocket callbacks run on the socket thread and only queue events; all SQLite work happens on
    the main thread in drain(). A full queue is fatal, so no event is dropped silently.
    """

    def __init__(self):
        if len(API_KEY) < 8:
            raise ValueError("OPENALGO_API_KEY missing in .env")
        validate_ws_url(WS_URL)
        if STALE_SEC + 5 >= SUMMARY_IDLE_GRACE_SEC:
            # writer.idle() publishes a minute SUMMARY_IDLE_GRACE_SEC after it ends. A dead feed must be
            # caught at least 5 s before that, or its silent seconds would be published as observed.
            raise ValueError(
                f"OPENALGO_STALE_SEC ({STALE_SEC:g}) must be at least 5 s below "
                f"SUMMARY_IDLE_GRACE_SEC ({SUMMARY_IDLE_GRACE_SEC:g})"
            )
        self.items = instruments()
        if not self.items:
            raise ValueError("OpenAlgo instrument list is empty")
        self.info = {(item["exchange"], item["symbol"]): item for item in self.items}
        self.events: queue.Queue[dict] = queue.Queue(maxsize=QUEUE_MAX)
        self.stop = threading.Event()
        self.fatal_error: str | None = None
        # Per-connection state, reset by run() before each connection.
        self.authenticated = False
        self.subscription_ready = False
        self.pending_subscriptions: dict[str, int] = {}
        self.connection_had_data = False
        self.failure_reason: str | None = None
        self.ever_authenticated = False
        self.socket_open_at = 0.0
        self.disconnect_since: float | None = None
        self.connected_at = 0.0
        self.last_market_ts = 0.0
        self.last_state: dict[tuple[str, str], dict[str, float | int]] = {}
        self.warned_missing_ltp: set[tuple[str, str]] = set()
        self.warned_unknown: set[tuple[str, str]] = set()
        # Set when the stale check has queued DISCONNECT, so on_close does not queue a second one.
        self.stale_disconnect_queued = False
        self.bad_messages = 0
        self.ws = None
        recordings = Path(os.getenv("RECORDINGS_DIR", BASE / "full_depth_data/openalgo/recordings"))
        self.path = recordings / f"openalgo_full_{now():%Y-%m-%d}.db"
        self.writer = FullDepthWriter(
            self.path,
            "OPENALGO",
            int(os.getenv("DEPTH_FLUSH_ROWS", "1000")),
            float(os.getenv("DEPTH_FLUSH_SEC", "2")),
        )

    def emit(self, event: dict):
        """Queue an event without blocking; a full queue is fatal, so no event is dropped silently."""
        try:
            self.events.put_nowait(event)
        except queue.Full as exc:
            self.fatal_error = f"OpenAlgo recorder queue full ({self.events.maxsize} events)"
            self.stop.set()
            raise RuntimeError(self.fatal_error) from exc

    def stale(self, ws) -> bool:
        """True for a callback from a socket that run() has already replaced.

        Its late open, message or error must not change the state of the current connection.
        """
        current = getattr(self, "ws", None)
        return ws is not None and current is not None and ws is not current

    def on_open(self, ws):
        """Send the API key as soon as the socket opens."""
        if self.stale(ws):
            return
        self.socket_open_at = time.time()
        ws.send(json.dumps({"action": "authenticate", "api_key": API_KEY}))

    def subscribe(self):
        """Subscribe Depth (5 levels) in batches of 100; subscription_ready is set once all are acked."""
        batches = []
        for offset in range(0, len(self.items), 100):
            request_id = f"depth-{offset}"
            batch = [
                {"exchange": item["exchange"], "symbol": item["symbol"]}
                for item in self.items[offset : offset + 100]
            ]
            batches.append((request_id, batch))
        self.pending_subscriptions = {request_id: len(batch) for request_id, batch in batches}
        self.subscription_ready = False
        for request_id, batch in batches:
            # The ack timeout counts from the latest batch sent, so a long instrument list gets the
            # full time, also while the batches are still going out.
            self.subscribed_at = time.time()
            self.ws.send(
                json.dumps(
                    {
                        "action": "subscribe",
                        "mode": "Depth",
                        "depth": 5,
                        "symbols": batch,
                        "request_id": request_id,
                    }
                )
            )
            time.sleep(0.2)
        self.subscribed_at = time.time()

    def _market_event(self, message: dict) -> dict | None:
        """TICK event for a market_data message, with `_depth` when it carries a book; None to skip it."""
        received = time.time()
        # Record market hours only. Pre-open packets carry the previous day's cumulative volume, and
        # because cum_vol never decreases (below), that stale value would stick for the whole day.
        if not (today_ts(MARKET_OPEN) <= received <= today_ts(MARKET_CLOSE) + 5):
            return None
        symbol = str(message.get("symbol") or "").upper()
        exchange = str(message.get("exchange") or "").upper()
        key = (exchange, symbol)
        info = self.info.get(key)
        if info is None:
            if key not in self.warned_unknown:
                self.warned_unknown.add(key)
                self.emit(
                    {
                        "type": "FEED_WARNING",
                        "ts": received,
                        "message": f"unexpected OpenAlgo instrument {exchange}:{symbol}",
                    }
                )
            return None

        data = message.get("data") or {}
        depth = data.get("depth") or {}
        bids = levels(depth.get("buy") or data.get("bids"))
        asks = levels(depth.get("sell") or data.get("asks"))
        previous = self.last_state.get(key, {})

        ltp_value = first(data, "ltp", "last_price", "last_traded_price")
        ltp = finite(ltp_value)
        # A missing, NaN or infinite LTP is never stored; the last good LTP is kept instead.
        if ltp is None:
            ltp = float(previous.get("ltp", 0))
        # Depth can arrive before the first trade: warn once per instrument and skip until an LTP exists.
        if ltp <= 0:
            if key not in self.warned_missing_ltp:
                self.warned_missing_ltp.add(key)
                self.emit(
                    {
                        "type": "FEED_WARNING",
                        "ts": received,
                        "message": f"depth received before LTP for {exchange}:{symbol}",
                    }
                )
            return None

        def numeric(names, cast, prior_key, default=0):
            """Field value as `cast`, or the previous value when the field is absent or unusable.

            Packets can be partial. A reported zero is stored as is; only absent, NaN, infinite or
            out-of-range values take the previous value. Volume and OI are counts, so a negative one
            is out of range: carried, it would make the writer refuse every later tick.
            """
            value = finite(first(data, *names))
            if value is None or (cast is int and not 0 <= value <= 2**63 - 1):
                # Carry the last good value, so NaN, a negative count or an oversized int never enters
                # last_state.
                return previous.get(prior_key, default)
            return cast(value)

        # With a book in the packet, an empty side has no best price (0), as in the stored depth. Only a
        # packet without any book takes the quote fields or carries the previous quote.
        book = bool(bids or asks)
        bid = bids[0]["price"] if bids else (0.0 if book else numeric(("bid", "best_bid"), float, "best_bid"))
        ask = asks[0]["price"] if asks else (0.0 if book else numeric(("ask", "best_ask"), float, "best_ask"))
        volume = numeric(("volume", "cum_volume", "volume_traded_today"), int, "cum_vol")
        # Cumulative volume never goes down within a session.
        volume = max(int(previous.get("cum_vol", 0)), int(volume))
        state = {
            "ltp": ltp,
            "cum_vol": volume,
            "atp": numeric(("atp", "avgPrice", "average_price"), float, "atp"),
            "best_bid": float(bid),
            "best_ask": float(ask),
            "oi": numeric(("oi", "open_interest"), int, "oi"),
            "prev_close": numeric(("prev_close", "close"), float, "prev_close"),
            "day_high": numeric(("high", "day_high"), float, "day_high"),
            "day_low": numeric(("low", "day_low"), float, "day_low"),
        }
        self.last_state[key] = state
        self.last_market_ts = received
        # Market data after every ack marks this connection healthy, which resets the failure count in run().
        if self.subscription_ready:
            self.connection_had_data = True
        event = {
            "type": "TICK",
            "ts": received,
            "segment": info["segment"],
            "symbol": symbol,
            **state,
            # LTQ and circuit limits describe this packet only. They stay out of `state`, so they are
            # never carried forward to a later tick. Plugins name these fields differently; an absent
            # value stays None.
            "last_traded_qty": (
                None
                if info["segment"] == "INDEX"
                else first(data, "ltq", "last_traded_quantity", "last_trade_qty", "last_quantity", "last_qty")
            ),
            "upper_circuit": first(data, "upper_circuit", "upper_circuit_limit", "upper_band", "ucl"),
            "lower_circuit": first(data, "lower_circuit", "lower_circuit_limit", "lower_band", "lcl"),
        }
        if bids or asks:
            event["_depth"] = make_depth(
                receive_ts=received,
                exchange_ts=epoch_seconds(first(data, "timestamp", "exchange_timestamp")),
                segment=info["segment"],
                symbol=symbol,
                # The depth row keeps the exchange in its token; ticks carry only segment and symbol.
                token=f"{exchange}:{first(data, 'token', default=symbol)}",
                sequence_number=first(data, "sequence_number", "sequence"),
                bids=bids,
                asks=asks,
                total_buy_qty=first(data, "total_buy_quantity", "total_buy_qty", "tbq"),
                total_sell_qty=first(data, "total_sell_quantity", "total_sell_qty", "tsq"),
            )
        return event

    def on_message(self, ws, raw):
        """Handle one proxy message: an error, the auth result, a subscribe ack or market data."""
        if self.stale(ws):
            return
        try:
            message = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            self.emit({"type": "FEED_WARNING", "ts": time.time(), "message": "invalid OpenAlgo JSON"})
            return
        if not isinstance(message, dict):
            warning = "OpenAlgo message is not a JSON object"
            self.emit({"type": "FEED_WARNING", "ts": time.time(), "message": warning})
            return

        message_type = message.get("type")
        if message_type is None and message.get("status") == "error":
            # The proxy sends auth, subscribe and protocol errors without a `type`. Record the reason
            # and close at once rather than wait for a timeout.
            self.failure_reason = f"OpenAlgo error: {message.get('message') or message}"[:500]
            self.emit({"type": "FEED_ERROR", "ts": time.time(), "message": self.failure_reason})
            ws.close()
            return
        if message_type == "auth":
            if message.get("status") != "success":
                self.failure_reason = str(message.get("message") or "authentication failed")
                self.emit({"type": "AUTH_ERROR", "ts": time.time(), "message": self.failure_reason})
                ws.close()
                return
            # The first successful login is CONNECT; later ones are RECONNECT and end the gap that
            # DISCONNECT opened.
            event_type = "RECONNECT" if self.ever_authenticated else "CONNECT"
            current = time.time()
            gap = current - self.disconnect_since if self.disconnect_since else None
            self.emit(
                {"type": event_type, "ts": current, "gap_sec": gap, "message": "OpenAlgo authenticated"}
            )
            self.authenticated = True
            self.ever_authenticated = True
            self.connected_at = current
            self.disconnect_since = None
            self.subscribe()
            print("OpenAlgo authenticated/subscribed", len(self.items))
            return

        if message_type == "subscribe":
            request_id = str(message.get("request_id") or "")
            subscriptions = message.get("subscriptions") or []
            if not isinstance(subscriptions, list):
                subscriptions = [subscriptions]  # malformed: fails below as a non-success item
            expected = self.pending_subscriptions.get(request_id)
            failed = [
                item
                for item in subscriptions
                if not isinstance(item, dict) or item.get("status") != "success"
            ]
            # A batch counts only with a success ack listing every symbol; anything else ends the connection.
            invalid_ack = expected is None or len(subscriptions) != expected
            if message.get("status") != "success" or failed or invalid_ack:
                details = json.dumps(failed or message, separators=(",", ":"))[:2000]
                self.failure_reason = f"OpenAlgo subscription failed: {details}"
                self.emit(
                    {
                        "type": "SUBSCRIPTION_ERROR",
                        "ts": time.time(),
                        "message": details,
                    }
                )
                ws.close()
                return
            self.pending_subscriptions.pop(request_id, None)
            if not self.pending_subscriptions:
                self.subscription_ready = True
            return

        if message_type != "market_data":
            return
        try:
            event = self._market_event(message)
        except RuntimeError:
            if getattr(self, "fatal_error", None):  # emit() found the queue full: stop rather than drop
                raise
            event = self._bad_message(message)
        except Exception:
            event = self._bad_message(message)
        if event is not None:
            self.emit(event)

    def _bad_message(self, message: dict) -> None:
        """Count a malformed market packet and skip it; the first 20 are recorded as FEED_WARNING."""
        self.bad_messages = getattr(self, "bad_messages", 0) + 1
        if self.bad_messages <= 20:
            self.emit(
                {
                    "type": "FEED_WARNING",
                    "ts": time.time(),
                    "message": f"malformed OpenAlgo packet for {message.get('exchange')}:{message.get('symbol')}",
                }
            )
        return None

    def on_error(self, ws, error):
        """Record a socket error as FEED_ERROR and print it."""
        if self.stale(ws):
            return
        text = str(error)[:500]
        self.emit({"type": "FEED_ERROR", "ts": time.time(), "message": text})
        print("OpenAlgo WebSocket error:", text)

    def stale_gap_start(self, current: float) -> float | None:
        """Start of the silence if the subscribed feed has been silent over STALE_SEC in market hours.

        The silence starts at the latest of the last market packet, the connect and the market open, so
        a connect before the open is not counted as silent time once the market opens.
        """
        open_ts = today_ts(MARKET_OPEN)
        if not (self.subscription_ready and open_ts <= current <= today_ts(MARKET_CLOSE)):
            return None
        gap_start = max(self.last_market_ts, self.connected_at, open_ts)
        return gap_start if current - gap_start > STALE_SEC else None

    def on_close(self, ws=None, *_):
        """Queue DISCONNECT for an unexpected close, unless the stale check already queued one.

        Only a connection that authenticated (and so queued CONNECT or RECONNECT) gets a DISCONNECT. A
        failed reconnect attempt belongs to the outage that is already open: it neither adds a second
        DISCONNECT nor moves the gap start that the next RECONNECT measures from.
        """
        if self.stale(ws):
            return  # late close of a replaced socket
        if not self.stop.is_set():
            was_up = self.authenticated
            self.authenticated = False
            if self.stale_disconnect_queued:
                self.stale_disconnect_queued = False
                return
            if not was_up:
                return
            self.disconnect_since = time.time()
            self.emit(
                {
                    "type": "DISCONNECT",
                    "ts": self.disconnect_since,
                    "message": "OpenAlgo socket closed",
                }
            )

    def drain(self, timeout: float = 0.0, limit: int = 5000) -> int:
        """Write up to `limit` queued events to SQLite and return the count.

        Only the main thread calls this, because it owns the SQLite connection.
        """
        count = 0
        try:
            event = self.events.get(timeout=timeout)
        except queue.Empty:
            self.writer.idle()  # queue empty: close and publish finished minutes
            return 0
        self.writer.add(event)
        count += 1
        while count < limit:
            try:
                self.writer.add(self.events.get_nowait())
            except queue.Empty:
                break
            count += 1
        return count

    def run(self):
        """Connect, authenticate, subscribe and record until SHUTDOWN, reconnecting with backoff."""
        # SIGINT and SIGTERM (systemd stop) end the loop; the finally block still drains the queue and
        # closes the session.
        signal.signal(signal.SIGINT, lambda *_: self.stop.set())
        signal.signal(signal.SIGTERM, lambda *_: self.stop.set())
        consecutive_failures = 0
        try:
            while not self.stop.is_set() and now().strftime("%H:%M") < SHUTDOWN:
                self.authenticated = False
                self.subscription_ready = False
                self.pending_subscriptions.clear()
                self.connection_had_data = False
                self.failure_reason = None
                self.socket_open_at = 0.0
                # A stale-disconnect flag left by a socket whose on_close never ran must not swallow this
                # connection's DISCONNECT. The ack timer also starts fresh for each connection.
                self.stale_disconnect_queued = False
                self.subscribed_at = 0.0
                self.ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                )
                connection_started = time.time()
                thread = threading.Thread(
                    target=self.ws.run_forever,
                    kwargs={"ping_interval": 20, "ping_timeout": 10},
                    daemon=True,
                )
                thread.start()
                while thread.is_alive() and not self.stop.is_set():
                    self.drain(timeout=0.5)
                    current = time.time()
                    # Authentication gets AUTH_TIMEOUT_SEC from socket open; the acks get it again from
                    # the last subscribe batch.
                    auth_reference = self.socket_open_at or connection_started
                    if not self.authenticated and current - auth_reference > AUTH_TIMEOUT_SEC:
                        self.failure_reason = "OpenAlgo authentication timeout"
                        self.ws.close()
                        break
                    if (
                        self.authenticated
                        and not self.subscription_ready
                        and current - max(self.connected_at, getattr(self, "subscribed_at", 0.0))
                        > AUTH_TIMEOUT_SEC
                    ):
                        self.failure_reason = "OpenAlgo subscription acknowledgement timeout"
                        self.ws.close()
                        break
                    # Stale feed: queue DISCONNECT stamped at the start of the silence, so the recorded
                    # gap covers the silent seconds, then reconnect. on_close skips its own DISCONNECT
                    # for this close.
                    gap_start = self.stale_gap_start(current)
                    if gap_start is not None:
                        self.failure_reason = "OpenAlgo feed stale"
                        self.emit(
                            {
                                "type": "STALE_FEED",
                                "ts": current,
                                "gap_sec": current - gap_start,
                                "message": "OpenAlgo feed stale; reconnecting",
                            }
                        )
                        self.disconnect_since = gap_start
                        self.stale_disconnect_queued = True
                        self.emit(
                            {
                                "type": "DISCONNECT",
                                "ts": gap_start,
                                "message": "OpenAlgo stale-feed gap",
                            }
                        )
                        self.ws.close()
                        break
                    if now().strftime("%H:%M") >= SHUTDOWN:
                        self.stop.set()
                        break
                try:
                    self.ws.close()
                except Exception:
                    pass
                thread.join(5)
                while self.drain(timeout=0):
                    pass
                if self.stop.is_set() or now().strftime("%H:%M") >= SHUTDOWN:
                    break
                # A connection that delivered market data after its acks resets the count; any other adds one.
                consecutive_failures = 0 if self.connection_had_data else consecutive_failures + 1
                if consecutive_failures >= MAX_CONNECT_ATTEMPTS:
                    reason = self.failure_reason or "connection ended before market data"
                    raise RuntimeError(
                        f"OpenAlgo failed {consecutive_failures} consecutive connections: {reason}"
                    )
                # Back off 1 s after a healthy connection, then 2, 4, 8 and 16 s, and at most 30 s.
                self.stop.wait(min(30, 2 ** min(consecutive_failures, 5)))
        finally:
            if self.ws is not None:
                try:
                    self.ws.close()
                except Exception:
                    pass
            # Write everything still queued, so no received event is lost.
            while self.drain(timeout=0):
                pass
            self.writer.add_feed_event("SESSION_END", time.time())
            # The open minute is published only at a normal end of day; after an early exit, restart
            # recovery handles it.
            self.writer.close(publish_open=now().strftime("%H:%M") >= SHUTDOWN)
            print("Saved OpenAlgo data ->", self.path)
            # A fatal error exits non-zero so systemd restarts the recorder.
            if self.fatal_error:
                raise RuntimeError(self.fatal_error)


def main():
    """Record today's session, skipping weekends, listed NSE holidays and starts after SHUTDOWN."""
    if now().weekday() >= 5 or now().strftime("%H:%M") >= SHUTDOWN:
        print("Market closed; nothing to record.")
        return
    if is_listed_holiday(BASE / "data", now().date()):
        print("Listed NSE holiday; nothing to record.")
        return
    Recorder().run()


if __name__ == "__main__":
    main()

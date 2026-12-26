#!/usr/bin/env python3
"""OpenAlgo market-data recorder: raw ticks and five-level depth from the OpenAlgo WebSocket proxy.

Authenticates with OPENALGO_API_KEY and subscribes Depth mode (5 levels) for Nifty 200 cash, or for
the instruments listed in OPENALGO_INSTRUMENTS_FILE. Events go through data_server.FullDepthWriter
into one SQLite session per day under full_depth_data/openalgo/recordings (or RECORDINGS_DIR).
Run by the systemd recorder timer on weekdays, or by hand: `python openalgo.py`.
Recorder only: no order code. Plaintext ws:// is accepted only on loopback, and a full event queue
stops the process instead of dropping data.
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

import requests
import websocket
from dotenv import load_dotenv

from data_server import (
    SUMMARY_IDLE_GRACE_SEC,
    FullDepthWriter,
    finite_float,
    is_listed_holiday,
    make_depth,
)

# --- Configuration ---

BASE = Path(__file__).resolve().parent
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
load_dotenv(BASE / ".env")

API_KEY = os.getenv("OPENALGO_API_KEY", "").strip()
WS_URL = os.getenv("OPENALGO_WS_URL", "ws://127.0.0.1:8765").strip()
MARKET_OPEN = os.getenv("FULL_DEPTH_MARKET_OPEN", "09:15")
MARKET_CLOSE = os.getenv("FULL_DEPTH_MARKET_CLOSE", "15:30")
SHUTDOWN = os.getenv("FULL_DEPTH_SHUTDOWN_TIME", "15:35")
# Market-hours silence longer than this forces a reconnect; must stay below the idle grace.
STALE_SEC = float(os.getenv("OPENALGO_STALE_SEC", "30"))
MAX_CONNECT_ATTEMPTS = int(os.getenv("OPENALGO_CONNECT_MAX_ATTEMPTS", "10"))
AUTH_TIMEOUT_SEC = float(os.getenv("OPENALGO_AUTH_TIMEOUT_SEC", "20"))
# Bounded event queue: overflow stops the recorder instead of dropping events.
QUEUE_MAX = int(os.getenv("DEPTH_QUEUE_MAX", "200000"))


def validate_ws_url(value: str) -> str:
    """Return the URL if it is wss://, or ws:// on a loopback IP (127.0.0.1 or ::1).

    Plaintext would expose the API key and market data on the network; remote hosts need wss://.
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


def now() -> dt.datetime:
    return dt.datetime.now(IST)


def hhmm_ts(value: str) -> float:
    """Unix time of today's HH:MM in IST."""
    hour, minute = map(int, value.split(":"))
    return now().replace(hour=hour, minute=minute, second=0, microsecond=0).timestamp()


# --- Symbols ---

NIFTY200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
NIFTY200_MIN_ROWS = 150  # fewer symbols means a broken download


def parse_nifty200(text: str) -> list[dict[str, str]]:
    rows = list(csv.DictReader(text.splitlines()))
    symbols = sorted({(row.get("Symbol") or "").strip().upper() for row in rows} - {""})
    if len(symbols) < NIFTY200_MIN_ROWS:
        raise ValueError(f"Nifty 200 list has only {len(symbols)} symbols; refusing to use it")
    return [{"exchange": "NSE", "symbol": symbol, "segment": "CASH"} for symbol in symbols]


def nifty200() -> list[dict[str, str]]:
    """Nifty 200 cash instruments from the NSE CSV, cached for 7 days; a failed refresh keeps the cache."""
    path = BASE / "data/nifty200.csv"
    if not path.exists() or time.time() - path.stat().st_mtime > 7 * 86400:
        try:
            response = requests.get(NIFTY200_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=20)
            response.raise_for_status()
            text = response.content.decode("utf-8-sig")
            parse_nifty200(text)  # validate before it can replace a good cache
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_name(path.name + ".tmp")
            temporary.write_text(text, encoding="utf-8")
            os.replace(temporary, path)
        except Exception as exc:
            if not path.exists():
                raise RuntimeError(f"Nifty 200 download failed and no cache exists: {exc}") from exc
            print(f"[SYMBOLS] Nifty 200 refresh failed ({exc}); using cached list")
    return parse_nifty200(path.read_text(encoding="utf-8-sig"))


def instruments() -> list[dict[str, str]]:
    """Instruments from OPENALGO_INSTRUMENTS_FILE (CSV: exchange,symbol,segment), else Nifty 200 cash."""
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
    # Stored rows are keyed by (segment, symbol), not by exchange. The same symbol on two exchanges
    # needs distinct segment labels, otherwise both streams would merge into one series.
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
    """First non-None value among `names`; OpenAlgo broker plugins use different field names."""
    for name in names:
        if name in data and data[name] is not None:
            return data[name]
    return default


def epoch_seconds(value) -> float | None:
    """Epoch seconds from a number in s, ms or µs, or from an ISO-8601 string; None if unparseable."""
    if value in (None, ""):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        try:
            return dt.datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    if not math.isfinite(number):
        return None  # inf would never shrink below the limit and hang the socket thread
    while number > 10_000_000_000:
        number /= 1000.0
    return number


def levels(items) -> list[dict[str, Any]]:
    """Up to five book levels as price/quantity/orders dicts, accepting the plugins' field names.

    Values are passed on as sent; make_depth parses them and marks a book with malformed values
    invalid instead of failing the whole packet.
    """
    result = []
    for item in list(items or [])[:5]:
        if not isinstance(item, dict):
            # An unknown level shape is malformed, not empty: NaN makes make_depth mark the book invalid.
            result.append({"price": float("nan"), "quantity": 0, "orders": 0})
            continue
        result.append(
            {
                "price": first(item, "price", default=0),
                "quantity": first(item, "quantity", "qty", default=0),
                "orders": first(item, "orders", "no_of_orders", "num_of_orders", default=0),
            }
        )
    return result


# --- Recorder ---


class Recorder:
    """OpenAlgo Depth WebSocket client that records one daily session.

    WebSocket callbacks run on the socket thread and only enqueue events. All SQLite work happens
    on the main thread in drain(). A full queue is fatal, so events are never dropped silently.
    """

    def __init__(self):
        if len(API_KEY) < 8:
            raise ValueError("OPENALGO_API_KEY missing in .env")
        validate_ws_url(WS_URL)
        if STALE_SEC + 5 >= SUMMARY_IDLE_GRACE_SEC:
            # A dead feed must be detected, with a 5 s margin, before writer.idle() publishes the
            # minute after SUMMARY_IDLE_GRACE_SEC; otherwise the dead seconds would count as observed.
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
        # Per-connection state; run() resets it before each new connection.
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
        # True when the stale check already queued DISCONNECT, so on_close does not queue another.
        self.stale_disconnect_queued = False
        self.subscribe_send_sec = 0.0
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
        """Queue an event without blocking; a full queue is fatal, so data is never dropped silently."""
        try:
            self.events.put_nowait(event)
        except queue.Full as exc:
            self.fatal_error = f"OpenAlgo recorder queue full ({self.events.maxsize} events)"
            self.stop.set()
            raise RuntimeError(self.fatal_error) from exc

    def on_open(self, ws):
        self.socket_open_at = time.time()
        ws.send(json.dumps({"action": "authenticate", "api_key": API_KEY}))

    def subscribe(self):
        """Subscribe Depth (5 levels) in batches of 100; ready once every batch is acknowledged."""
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
        # Sending is paced at 0.2 s per batch; the ack timeout starts after the last send.
        self.subscribe_send_sec = 0.2 * len(batches)
        for request_id, batch in batches:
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

    def _market_event(self, message: dict) -> dict | None:
        """TICK event for a market_data message, with `_depth` when a book is present; else None."""
        received = time.time()
        # Pre-open packets still carry the previous day's cumulative volume, and the never-decreasing
        # cum_vol rule below would lock that stale value in. Drop everything outside market hours.
        if not (hhmm_ts(MARKET_OPEN) <= received <= hhmm_ts(MARKET_CLOSE) + 5):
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

        # A missing or malformed LTP keeps the previous one, like any other partial field.
        ltp = finite_float(first(data, "ltp", "last_price", "last_traded_price"))
        if ltp is None:
            ltp = float(previous.get("ltp", 0))
        # Depth can arrive before the first trade; warn once and skip until there is an LTP.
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
            """Read a field; if it is absent or malformed, carry the previous value forward.

            A reported zero is stored as is.
            """
            value = finite_float(first(data, *names))
            if value is None or (cast is int and abs(value) >= 2**63):
                return previous.get(prior_key, default)
            return cast(value)

        def best(side, names, prior_key):
            price = finite_float(side[0]["price"]) if side else None
            return price if price is not None else numeric(names, float, prior_key)

        bid = best(bids, ("bid", "best_bid"), "best_bid")
        ask = best(asks, ("ask", "best_ask"), "best_ask")
        volume = numeric(("volume", "cum_volume", "volume_traded_today"), int, "cum_vol")
        # Cumulative volume never decreases within a session.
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
        # Data after a complete subscription marks the connection as healthy for the failure counter.
        if self.subscription_ready:
            self.connection_had_data = True
        event = {
            "type": "TICK",
            "ts": received,
            "segment": info["segment"],
            "symbol": symbol,
            **state,
            # Per-packet values, kept outside `state` so they are never carried forward to a later tick.
            # Field names differ between OpenAlgo broker plugins; an absent value stays None.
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
                # Keep the exchange in the raw depth row; ticks carry only segment and symbol.
                token=f"{exchange}:{first(data, 'token', default=symbol)}",
                sequence_number=first(data, "sequence_number", "sequence"),
                bids=bids,
                asks=asks,
                total_buy_qty=first(data, "total_buy_quantity", "total_buy_qty", "tbq"),
                total_sell_qty=first(data, "total_sell_quantity", "total_sell_qty", "tsq"),
            )
        return event

    def on_message(self, ws, raw):
        try:
            message = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            self.emit({"type": "FEED_WARNING", "ts": time.time(), "message": "invalid OpenAlgo JSON"})
            return

        message_type = message.get("type")
        if message_type is None and message.get("status") == "error":
            # The proxy reports auth, subscribe and protocol errors without a `type`. Record the
            # real reason and close, instead of waiting for a timeout.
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
            # The first login is CONNECT. Later logins are RECONNECT and pair with on_close's DISCONNECT.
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
            expected = self.pending_subscriptions.get(request_id)
            failed = [item for item in subscriptions if item.get("status") != "success"]
            # Each batch needs a success ack with one entry per symbol; anything else ends the connection.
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
        except Exception as exc:  # one bad packet must not end the stream or flood feed_events
            if getattr(self, "fatal_error", None):
                raise  # queue overflow: stop instead of dropping data
            self.bad_messages = getattr(self, "bad_messages", 0) + 1
            if self.bad_messages <= 20:
                print(f"[FEED] Bad OpenAlgo message #{self.bad_messages} skipped: {exc!r}")
                self.emit(
                    {
                        "type": "FEED_WARNING",
                        "ts": time.time(),
                        "message": f"dropped OpenAlgo packet #{self.bad_messages}: {exc!r}"[:500],
                    }
                )
            return
        if event is not None:
            self.emit(event)

    def on_error(self, ws, error):
        text = str(error)[:500]
        self.emit({"type": "FEED_ERROR", "ts": time.time(), "message": text})
        print("OpenAlgo WebSocket error:", text)

    def on_close(self, ws=None, *_):
        """Queue DISCONNECT for an unexpected close, unless the stale check already queued one.

        A late close of a socket that run() already replaced belongs to an outage that is
        already recorded, and must not consume the next connection's state.
        """
        if ws is not None and self.ws is not None and ws is not self.ws:
            return
        if not self.stop.is_set():
            self.authenticated = False
            if self.stale_disconnect_queued:
                self.stale_disconnect_queued = False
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
        """Write queued events to SQLite; only the main thread, which owns the connection, calls it."""
        count = 0
        try:
            event = self.events.get(timeout=timeout)
        except queue.Empty:
            self.writer.idle()  # queue drained: close finished minutes and publish them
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
        # SIGINT/SIGTERM (systemd stop) end the loop; the finally block still drains and closes the session.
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
                # A previous socket whose on_close never ran must not swallow this one's DISCONNECT.
                self.stale_disconnect_queued = False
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
                    # Authentication and the subscription acks each get AUTH_TIMEOUT_SEC.
                    auth_reference = self.socket_open_at or connection_started
                    if not self.authenticated and current - auth_reference > AUTH_TIMEOUT_SEC:
                        self.failure_reason = "OpenAlgo authentication timeout"
                        self.ws.close()
                        break
                    if (
                        self.authenticated
                        and not self.subscription_ready
                        and current - self.connected_at > AUTH_TIMEOUT_SEC + self.subscribe_send_sec
                    ):
                        self.failure_reason = "OpenAlgo subscription acknowledgement timeout"
                        self.ws.close()
                        break
                    # Stale feed: queue DISCONNECT stamped at the last data, so the recorded gap covers
                    # the silent seconds, then reconnect. on_close skips its own DISCONNECT for this close.
                    in_market = hhmm_ts(MARKET_OPEN) <= current <= hhmm_ts(MARKET_CLOSE)
                    if (
                        in_market
                        and self.subscription_ready
                        and current - max(self.last_market_ts, self.connected_at) > STALE_SEC
                    ):
                        gap_start = max(self.last_market_ts, self.connected_at)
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
                # Only connections that delivered no data after subscribing count as failures.
                consecutive_failures = 0 if self.connection_had_data else consecutive_failures + 1
                if consecutive_failures >= MAX_CONNECT_ATTEMPTS:
                    reason = self.failure_reason or "connection ended before market data"
                    raise RuntimeError(
                        f"OpenAlgo failed {consecutive_failures} consecutive connections: {reason}"
                    )
                # Exponential backoff, capped at 30 s.
                self.stop.wait(min(30, 2 ** min(consecutive_failures, 5)))
        finally:
            if self.ws is not None:
                try:
                    self.ws.close()
                except Exception:
                    pass
            # Write whatever is still queued, so no received event is lost.
            while self.drain(timeout=0):
                pass
            self.writer.add_feed_event("SESSION_END", time.time())
            # Only a normal end of day publishes the open minute; an early exit leaves it for recovery.
            self.writer.close(publish_open=now().strftime("%H:%M") >= SHUTDOWN)
            print("Saved OpenAlgo data ->", self.path)
            # Exit non-zero on a fatal error so systemd restarts the recorder.
            if self.fatal_error:
                raise RuntimeError(self.fatal_error)


def main():
    """Record today's session: skip weekends, listed holidays and starts after SHUTDOWN."""
    if now().weekday() >= 5 or now().strftime("%H:%M") >= SHUTDOWN:
        print("Market closed; nothing to record.")
        return
    if is_listed_holiday(BASE / "data", now().date()):
        print("Listed NSE holiday; nothing to record.")
        return
    Recorder().run()


if __name__ == "__main__":
    main()

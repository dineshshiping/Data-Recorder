#!/usr/bin/env python3
"""Shared parts of the broker recorders: settings, login safety, symbol lists, feed base class and run loop.

A broker module (kotak_recorder.py, angel_recorder.py) adds only what differs per broker: the login
call, the instrument list, the socket and the packet parsing. Everything that keeps the recording
safe lives here once: market-hours filtering, carry-forward of partial packets, the bounded queue,
reconnects with DISCONNECT/RECONNECT events, login refusal (exit 78, no restart) and the daily loop.
README.md ("Adding a broker") lists the pieces a new broker has to provide.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import math
import os
import queue
import re
import signal
import sqlite3
import threading
import time
from pathlib import Path
from typing import Callable

import pyotp
import requests
from dotenv import load_dotenv

from data_server import FullDepthWriter, is_listed_holiday

# --- Configuration ---

BASE = Path(__file__).resolve().parent
# Cfg reads the environment at import, so .env is loaded first. Variables that are already set,
# such as those from a systemd EnvironmentFile, take precedence.
load_dotenv(BASE / ".env")
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


# Recorder settings. Times are IST HH:MM. QUEUE_MAX caps memory use: when the queue fills, the
# recorder stops rather than drop events. During market hours a connected feed that sends nothing
# for ZOMBIE_TIMEOUT_SEC is reconnected.
class Cfg:
    MARKET_OPEN = os.getenv("FULL_DEPTH_MARKET_OPEN", "09:15")
    MARKET_CLOSE = os.getenv("FULL_DEPTH_MARKET_CLOSE", "15:30")
    SHUTDOWN_TIME = os.getenv("FULL_DEPTH_SHUTDOWN_TIME", "15:35")
    BATCH_SIZE = int(os.getenv("DEPTH_BATCH_SIZE", "60"))
    BATCH_DELAY_SEC = float(os.getenv("DEPTH_BATCH_DELAY", "0.4"))
    ZOMBIE_TIMEOUT_SEC = 15
    DEBUG_RAW_TICKS = int(os.getenv("DEBUG_RAW_TICKS", "0"))
    MAX_CONNECT_ATTEMPTS = int(os.getenv("DEPTH_CONNECT_MAX_ATTEMPTS", "10"))
    QUEUE_MAX = int(os.getenv("DEPTH_QUEUE_MAX", "200000"))
    DATA_DIR = str(BASE / "data")
    IST = IST


config = Cfg()


def now() -> dt.datetime:
    """Current time in IST."""
    return dt.datetime.now(IST)


def today_ts(hhmm: str, extra_sec: float = 0) -> float:
    """Unix time of HH:MM today in IST, plus `extra_sec`."""
    h, m = map(int, hhmm.split(":"))
    return now().replace(hour=h, minute=m, second=0, microsecond=0).timestamp() + extra_sec


# --- Login Safety ---

MAX_LOGIN_ATTEMPTS = 2  # kept low: repeated wrong PINs can lock a broker account


class LoginRejected(RuntimeError):
    """The broker refused the login over its credentials (PIN, TOTP, key), not a network or server fault."""


# Exit status for a refused login. The systemd unit lists it in RestartPreventExitStatus, so restarts
# never retry a wrong credential: it is tried MAX_LOGIN_ATTEMPTS times, then someone has to fix .env.
LOGIN_REJECTED_EXIT = 78
LOGIN_REJECTED_HINT = "not retrying automatically. Fix .env, then start the recorder by hand."

# These patterns sort a refused login into a credential problem (exit 78, no restart) or a temporary
# one such as a rate limit, timeout or maintenance (systemd may restart). A credential problem is a
# message that names a login secret (PIN, MPIN, TOTP, OTP, password, passcode, credentials), calls a
# login identity invalid (UCC, mobile, consumer or API key, client code or ID, user ID), reports a
# locked or blocked account, or says unauthorised. A credential match wins over temporary wording,
# so "Invalid MPIN, try again" stops the recorder. Matching whole words keeps "mapping" and
# "keeping" from reading as PIN.
CREDENTIAL_PATTERNS = (
    re.compile(r"\b(m?pin|t?otp|passwords?|passcode|credentials?)\b"),
    re.compile(r"\binvalid\b.*\b(ucc|mobile|consumer ?key|api ?key|client ?code|client ?id|user ?id)\b"),
    # Lock words count only next to account, user, client or login: "request blocked by firewall"
    # is temporary.
    re.compile(r"\b(account|user|client|login)\b.*\b(locked|block|blocked|suspended|disabled)\b"),
    re.compile(r"\b(locked|blocked|suspended|disabled)\b.*\b(account|user|client|login)\b"),
    re.compile(r"\bunauthori[sz]ed\b"),
)


def credential_error(text) -> bool:
    """True when a login refusal points at the credentials rather than at a temporary problem."""
    text = str(text).lower()
    return text not in ("", "none") and any(pattern.search(text) for pattern in CREDENTIAL_PATTERNS)


def refusal(message: str, broker_text) -> RuntimeError:
    """The error for a refused login step: LoginRejected when `broker_text` is about credentials."""
    return (LoginRejected if credential_error(broker_text) else RuntimeError)(message)


def redact(text, env: dict) -> str:
    """`text` cut to 300 characters, with every .env credential (4+ characters) replaced by ***."""
    text = str(text)
    for value in env.values():
        if value and len(value) >= 4:
            text = text.replace(value, "***")
    return text[:300]


def read_credentials(keys) -> dict:
    """The login keys from the environment (.env); ValueError naming any that are empty."""
    load_dotenv(BASE / ".env")
    env = {k: (os.getenv(k) or "").strip() for k in keys}
    missing = [k for k, v in env.items() if not v]
    if missing:
        raise ValueError(f"Missing/empty in .env: {', '.join(missing)}")
    return env


def generate_safe_totp(secret: str) -> str:
    """TOTP code with at least 4 s of validity left, so it cannot expire before the broker checks it."""
    rem = 30 - (int(time.time()) % 30)
    if rem < 4:
        time.sleep(rem + 1)
    return pyotp.TOTP(secret).now()


def retry_delay() -> float:
    """Seconds until the next 30-second TOTP window has begun, and at least 2.

    A failed attempt (a timeout, say) may already have used its code at the broker. Sending the same
    code again can be refused as a reused OTP, which would end the run as a refused login (exit 78).
    """
    return max(2.0, 31 - time.time() % 30)


def login(broker: str, env: dict, attempt: Callable[[], object], attempts: int = MAX_LOGIN_ATTEMPTS):
    """Run `attempt` (one full login) up to `attempts` times and return its client.

    Raises LoginRejected if any attempt was refused over the credentials, even when a later one only
    timed out, else RuntimeError. Printed and raised errors pass through redact().
    """
    last_err = refused = None
    for number in range(1, attempts + 1):
        try:
            return attempt()
        except Exception as e:
            last_err = e
            if isinstance(e, LoginRejected):
                refused = e
            print(f"[AUTH] Attempt {number}/{attempts} failed: {redact(e, env)}")
            if number < attempts:
                time.sleep(retry_delay())
    error = LoginRejected if refused is not None else RuntimeError
    raise error(f"{broker} login failed after {attempts} attempts: {redact(refused or last_err, env)}")


# --- Symbols ---

NSE_N200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"}
NIFTY200_MIN_SYMBOLS = 150  # a shorter list is a truncated download and must not replace the cache


def read_csv(text: str) -> list[dict]:
    """Parse CSV text into dicts with stripped keys and values."""
    return [
        {k.strip(): (v or "").strip() for k, v in row.items() if isinstance(k, str)}
        for row in csv.DictReader(io.StringIO(text))
    ]


def load_nifty200_symbols(cache_path: str | os.PathLike | None = None) -> list[str]:
    """Sorted Nifty 200 symbols from the NSE CSV, refreshed after 7 days; a failed refresh keeps the cache."""
    cache_path = str(cache_path or os.path.join(config.DATA_DIR, "nifty200.csv"))
    fresh = os.path.exists(cache_path) and (time.time() - os.path.getmtime(cache_path)) < 7 * 86400
    if not fresh:
        try:
            r = requests.get(NSE_N200_URL, headers=UA, timeout=20)
            r.raise_for_status()
            # A byte that is not UTF-8 means a corrupt download: it never replaces a good cache. Only
            # without any cache is it read leniently, for this run only, so the recorder still starts.
            try:
                text, corrupt = r.content.decode("utf-8-sig"), False
            except UnicodeDecodeError:
                if os.path.exists(cache_path):
                    raise
                text, corrupt = r.content.decode("utf-8-sig", "replace"), True
            if "Symbol" not in text[:300]:
                raise ValueError("unexpected NSE response (no Symbol header)")
            symbols = {x["Symbol"] for x in read_csv(text) if x.get("Symbol")}
            if len(symbols) < NIFTY200_MIN_SYMBOLS:
                raise ValueError(f"NSE Nifty 200 list has only {len(symbols)} symbols")
            if corrupt:
                print("[SCRIP] NSE list has invalid bytes; using it for this run only, not caching it")
                return sorted(symbols)
            os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
            with open(cache_path + ".tmp", "w", encoding="utf-8", newline="") as f:
                f.write(text)
            os.replace(cache_path + ".tmp", cache_path)
        except Exception as e:
            if not os.path.exists(cache_path):
                raise RuntimeError(f"Nifty 200 download failed and no cache at {cache_path}: {e}")
            print(f"[SCRIP] NSE download failed ({e}); using cached {cache_path}")
    with open(cache_path, encoding="utf-8-sig", newline="") as f:
        return sorted({r["Symbol"] for r in read_csv(f.read()) if r.get("Symbol")})


def weekdays_left(today: dt.date, expiry: dt.date) -> int:
    """Number of weekdays after `today`, up to and including `expiry`."""
    return sum(1 for i in range(1, (expiry - today).days + 1) if (today + dt.timedelta(days=i)).weekday() < 5)


def instrument_rows(
    symbols,
    index_token: str,
    index_symbol: str,
    cash: dict[str, str],
    futures: Callable[[], dict[str, list[tuple[dt.date, str]]]],
    today: dt.date,
    cash_source: str,
) -> list[tuple[str, str, str, str]]:
    """(token, segment, symbol, expiry) rows: the index, the cash tokens and one future per symbol.

    `cash` maps symbol to token. `futures()` returns {symbol: [(expiry, token), ...]}; if it fails,
    only the futures are lost and cash plus the index are still recorded. The nearest expiry is used,
    rolling to the next one when the nearest has two weekdays or fewer left.
    """
    missing = sorted(set(symbols) - set(cash))
    if missing:
        print(f"[SCRIP] {len(missing)} symbols not found in {cash_source}: {missing}")
    rows = [(index_token, "INDEX", index_symbol, "")] + [(t, "CASH", s, "") for s, t in sorted(cash.items())]
    try:
        for sym, contracts in sorted(futures().items()):
            contracts = sorted(c for c in contracts if c[0] >= today)
            if not contracts:
                continue
            roll = len(contracts) > 1 and weekdays_left(today, contracts[0][0]) <= 2
            exp, tok = contracts[1] if roll else contracts[0]
            rows.append((tok, "FUT", sym, exp.isoformat()))
    except Exception as e:
        print(f"[SCRIP] F&O mapping failed, continuing CASH-only: {e}")
    return rows


class ScripCache:
    """The resolved token map, stored per trade date in a small SQLite file.

    A restart during the day reuses it, so it subscribes the same contracts and skips the
    scrip-master download.
    """

    def __init__(self, path: str | os.PathLike):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS scrip_master(trade_date TEXT,token TEXT,segment TEXT,symbol TEXT,"
            "expiry TEXT,PRIMARY KEY(trade_date,segment,token))"
        )
        self.conn.commit()

    def load(self, day: str) -> list[tuple]:
        return [
            (r["token"], r["segment"], r["symbol"], r["expiry"])
            for r in self.conn.execute(
                "SELECT token,segment,symbol,expiry FROM scrip_master WHERE trade_date=?", (day,)
            )
        ]

    def save(self, day: str, rows) -> None:
        with self.conn:
            self.conn.execute("DELETE FROM scrip_master WHERE trade_date=?", (day,))
            self.conn.executemany(
                "INSERT OR REPLACE INTO scrip_master VALUES(?,?,?,?,?)", [(day, *r) for r in rows]
            )

    def close(self) -> None:
        self.conn.close()


def build_maps(rows) -> tuple[dict, dict]:
    """Key instruments by "exch_seg:token" and map each symbol to its cash and future keys."""
    token_to_info, symbol_to_tokens = {}, {}
    for tok, seg, sym, exp in rows:
        exch = "nse_fo" if seg == "FUT" else "nse_cm"
        key = f"{exch}:{tok}"
        if key in token_to_info:
            continue
        token_to_info[key] = {
            "token": tok,
            "symbol": sym,
            "segment": seg,
            "exch_seg": exch,
            "expiry": exp or None,
        }
        entry = symbol_to_tokens.setdefault(sym, {"cash": None, "fut": None})
        entry["fut" if seg == "FUT" else "cash"] = key
    return token_to_info, symbol_to_tokens


def load_symbol_maps(cache_path, fetch_rows: Callable[[dt.date], list]) -> tuple[dict, dict]:
    """(token_to_info, symbol_to_tokens) for today, from the scrip cache or `fetch_rows(today)`."""
    today = now().date()
    cache = ScripCache(cache_path)
    try:
        rows = cache.load(today.isoformat())
        if rows:
            print(f"[SCRIP] Using cached scrip map for {today} ({len(rows)} tokens)")
        else:
            rows = fetch_rows(today)
            # A cash-only result is not cached, so a restart tries the F&O mapping again.
            if any(r[1] == "FUT" for r in rows):
                cache.save(today.isoformat(), rows)
    finally:
        cache.close()
    return build_maps(rows)


# --- Live Feed ---

BACKOFF_SEC = (2, 5, 10, 30)
# Exceptions to carrying zeros forward: a zero best bid or ask is an empty book side and is stored.
# Only None (the packet has no book) takes the previous value.
DEPTH_KEYS = ("best_bid", "best_ask")


def carry_forward(prev: dict, new: dict) -> dict:
    """Fill a partial packet: a missing, zero or non-finite field takes its last known value.

    A zero in DEPTH_KEYS is kept (empty book side). A NaN or infinity, or a negative OI, counts as
    missing, so it never enters the carried state (the writer refuses a tick with negative OI).
    Cumulative volume never goes down in a session.
    """
    state = {}
    for k, v in new.items():
        if isinstance(v, float) and not math.isfinite(v):
            v = None
        elif k == "oi" and isinstance(v, (int, float)) and v < 0:
            v = None
        if v is None or (not v and k not in DEPTH_KEYS):
            v = prev.get(k, 0.0 if v is None else v)
        state[k] = v
    state["cum_vol"] = max(state["cum_vol"], prev.get("cum_vol", 0))
    return state


class BrokerFeed:
    """Base of a broker WebSocket feed that turns packets into TICK events on a bounded queue.

    A subclass sets BROKER and implements _login() (a fresh client), _connect(on_ready) (open and
    subscribe; call on_ready() before the first tick; raise on failure), _close_ws() and _is_dead().
    It may also override _heartbeat(), _before_start() and _shutdown(). Its packet handler builds
    the tick fields and calls emit_tick(). The watchdog thread here does every reconnect and brackets
    each outage with DISCONNECT and RECONNECT events.
    """

    BROKER = "Broker"

    def __init__(self, client, token_to_info: dict, tick_queue: queue.Queue):
        self.client = client
        self.token_to_info = token_to_info
        self.tick_queue = tick_queue
        self.last_tick_ts = 0.0
        self.last_state: dict = {}
        self._open_ts = today_ts(config.MARKET_OPEN)
        self._close_ts = today_ts(config.MARKET_CLOSE, extra_sec=5)  # accept packets until 5 s after close
        self._bad_msgs = 0
        self._connected_at = 0.0
        self._down_since = 0.0  # time of the latest DISCONNECT; RECONNECT gaps count from it
        self._stop = threading.Event()
        self.fatal_error: str | None = None
        self.login_refused = False
        self._watchdog = threading.Thread(target=self._watch, name="feed-watchdog", daemon=True)

    # Hooks for the broker subclass.

    def _login(self):
        raise NotImplementedError

    def _connect(self, on_ready=None) -> None:
        raise NotImplementedError

    def _close_ws(self) -> None:
        raise NotImplementedError

    def _is_dead(self) -> bool:
        raise NotImplementedError

    def _heartbeat(self, current: float) -> None:
        """Called every 5 s by the watchdog; for brokers that need a keep-alive message."""

    def _before_start(self) -> None:
        """Called once before the first connect."""

    def _shutdown(self) -> None:
        """Called by stop() after the watchdog ended."""
        self._close_ws()

    # Shared behaviour.

    def in_market(self, ts: float) -> bool:
        """Record market hours only. Pre-open packets carry the previous day's cumulative volume, and
        because cum_vol never decreases, that stale value would stick for the whole day."""
        return self._open_ts <= ts <= self._close_ts

    def _enqueue(self, event: dict) -> None:
        """Queue an event without blocking; a full queue is fatal, so no event is dropped silently."""
        try:
            self.tick_queue.put_nowait(event)
        except queue.Full as exc:
            self.fatal_error = f"{self.BROKER} recorder queue full ({self.tick_queue.maxsize} events)"
            self._stop.set()
            raise RuntimeError(self.fatal_error) from exc

    def _note_bad_message(self, error=None, detail: str = "") -> None:
        """Count a skipped packet; the first 20 are printed and recorded as FEED_WARNING events."""
        self._bad_msgs += 1
        if self._bad_msgs <= 20:
            print(f"[FEED] Bad message #{self._bad_msgs}{detail} skipped: {error!r}")
            # Record the skip in the session too, so the gap shows in the data and not only in journald.
            self._enqueue(
                {
                    "type": "FEED_WARNING",
                    "ts": time.time(),
                    "message": f"dropped {self.BROKER} packet #{self._bad_msgs}{detail}: {error!r}"[:500],
                }
            )

    def handle_packet(self, handler: Callable[[], None], detail: str = "") -> None:
        """Run one packet handler; a bad packet is skipped and counted, a full queue stops the feed."""
        try:
            handler()
        except RuntimeError as e:
            if self.fatal_error:  # the queue is full: stop rather than drop data
                raise
            self._note_bad_message(e, detail)
        except Exception as e:  # skip the bad packet and keep the stream open
            self._note_bad_message(e, detail)

    def emit_tick(
        self,
        key: str,
        info: dict,
        ts: float,
        new: dict,
        extras: dict | None = None,
        depth: Callable[[], dict | None] | None = None,
    ) -> None:
        """Queue one TICK built from the packet fields in `new`.

        `new` holds ltp, cum_vol, atp, best_bid, best_ask, oi, prev_close, day_high and day_low; a
        missing value is None. `extras` (LTQ, circuit limits) describe this packet only and are never
        carried forward. `depth` builds the five-level book only for a tick that is stored.
        """
        if new["cum_vol"] is not None and new["cum_vol"] < 0:
            return
        state = carry_forward(self.last_state.get(key, {}), new)
        if state["ltp"] <= 0:  # skip until the first traded price
            return
        event = {"type": "TICK", "ts": ts, "segment": info["segment"], "symbol": info["symbol"], **state}
        if extras:
            event.update(extras)
        if depth is not None:
            book = depth()
            if book is not None:
                event["_depth"] = book
        self.last_state[key] = state
        self.last_tick_ts = ts
        self._enqueue(event)

    def _connect_with_backoff(self, on_ready=None) -> bool:
        """Connect, waiting BACKOFF_SEC between failures; False if stopped, refused or out of attempts."""
        attempt = 0
        while not self._stop.is_set() and attempt < config.MAX_CONNECT_ATTEMPTS:
            try:
                # Repeated failures often mean an expired session, so log in again before attempts 3 and 7.
                if attempt in (2, 6):
                    print(f"[FEED] Refreshing {self.BROKER} session")
                    try:
                        self.client = self._login()
                    except LoginRejected as exc:
                        # A refused login is never retried: stop the feed; the run loop exits with 78.
                        self.login_refused = True
                        self.fatal_error = str(exc)
                        self._stop.set()
                        return False
                self._connect(on_ready)
                return True
            except Exception as e:
                attempt += 1
                print(f"[FEED] Connect attempt {attempt}/{config.MAX_CONNECT_ATTEMPTS} failed: {e!r}")
                self._close_ws()
                if attempt >= config.MAX_CONNECT_ATTEMPTS:
                    break
                delay = BACKOFF_SEC[min(attempt - 1, len(BACKOFF_SEC) - 1)]
                if self._stop.wait(delay):
                    break
        return False

    def _watch(self) -> None:
        """Every 5 s: heartbeat, and during market hours reconnect a feed that is down or silent.

        This thread is the only caller of reconnect().
        """
        while not self._stop.wait(5):
            current = time.time()
            self._heartbeat(current)
            if current >= self._close_ts:
                continue
            # A dead socket is reopened before the open too, so the session starts connected. Silence
            # counts only in market hours: before the open no ticks are expected.
            in_market = self._open_ts <= current
            ref = max(self.last_tick_ts, self._connected_at, self._open_ts)
            dead = self._is_dead()
            if dead or (in_market and (current - ref) > config.ZOMBIE_TIMEOUT_SEC):
                print(f"[FEED] {'Socket down' if dead else 'Zombie feed'}; reconnecting")
                self.reconnect()

    def start(self) -> None:
        """Connect, then start the watchdog; raises LoginRejected if a session refresh was refused."""
        self._before_start()
        if not self._connect_with_backoff():
            if self.login_refused:
                raise LoginRejected(self.fatal_error)
            raise RuntimeError(f"{self.BROKER} feed stopped before it could connect")
        self._watchdog.start()

    def reconnect(self) -> None:
        """Close and reopen the socket, bracketing the outage with DISCONNECT and RECONNECT events.

        DISCONNECT is stamped at the latest of the last tick, the last connect and the market open, so
        the recorded gap includes the silent seconds before detection but no pre-open time. Running out
        of attempts sets fatal_error and stops the recorder.
        """
        down_ts = time.time()
        since = max(self.last_tick_ts, getattr(self, "_connected_at", 0.0), getattr(self, "_open_ts", 0.0))
        since = min(since, down_ts) if since else down_ts
        self._mark_down(since)
        self._close_ws()

        def on_ready():
            current = time.time()
            gap = round(current - self._down_since, 3)
            self._enqueue({"type": "RECONNECT", "ts": current, "gap_sec": gap})

        if not self._connect_with_backoff(on_ready):
            self.fatal_error = self.fatal_error or f"{self.BROKER} reconnect attempts exhausted"
            self._stop.set()

    def _mark_down(self, ts: float) -> None:
        """Queue DISCONNECT at `ts`; the next RECONNECT measures its gap from here.

        A connect whose subscribe fails queues RECONNECT and then DISCONNECT. Each gap is measured from
        the latest DISCONNECT, so the attempts of one outage never count the same seconds twice.
        """
        self._down_since = ts
        self._enqueue({"type": "DISCONNECT", "ts": ts})

    def stop(self) -> None:
        """Stop the watchdog and close the socket."""
        self._stop.set()
        if self._watchdog.is_alive():
            self._watchdog.join(timeout=10)
        self._shutdown()


# --- Recorder ---


def run_recorder(
    broker: str,
    source: str,
    get_client: Callable[[], object],
    symbol_maps: Callable[[object], tuple[dict, dict]],
    feed_class: type[BrokerFeed],
) -> None:
    """Record today's session; a refused login, at start or in a session refresh, exits with 78."""
    try:
        _record(broker, source, get_client, symbol_maps, feed_class)
    except LoginRejected as exc:
        print(f"[AUTH] {exc}; {LOGIN_REJECTED_HINT}")
        raise SystemExit(LOGIN_REJECTED_EXIT)


def _record(broker, source, get_client, symbol_maps, feed_class) -> None:
    """Skip weekends, listed NSE holidays and starts after SHUTDOWN_TIME; otherwise record until then."""
    if now().weekday() >= 5 or now().strftime("%H:%M") >= config.SHUTDOWN_TIME:
        print("Market closed; nothing to record.")
        return
    if is_listed_holiday(config.DATA_DIR, now().date()):
        print("Listed NSE holiday; nothing to record.")
        return
    client = get_client()
    token_to_info, _ = symbol_maps(client)
    segs = [x["segment"] for x in token_to_info.values()]
    print(
        f"{broker} login OK | CASH {segs.count('CASH')} FUT {segs.count('FUT')} INDEX {segs.count('INDEX')}"
    )
    name = source.lower()
    rec = Path(os.getenv("RECORDINGS_DIR", BASE / "full_depth_data" / name / "recordings"))
    path = rec / f"{name}_full_{now():%Y-%m-%d}.db"
    writer = FullDepthWriter(
        path, source, int(os.getenv("DEPTH_FLUSH_ROWS", "1000")), float(os.getenv("DEPTH_FLUSH_SEC", "2"))
    )
    q: queue.Queue = queue.Queue(maxsize=config.QUEUE_MAX)
    stop = {"flag": False}
    feed = feed_class(client, token_to_info, q)

    # SIGINT and SIGTERM (systemd stop) end the loop; the finally block still drains the queue and
    # closes the session.
    def halt(*_):
        stop["flag"] = True
        feed._stop.set()

    signal.signal(signal.SIGINT, halt)
    signal.signal(signal.SIGTERM, halt)
    ticks = depth = 0
    last = time.monotonic()
    try:
        feed.start()
        writer.add_feed_event("CONNECT", time.time(), message=f"{broker} started")
        while not stop["flag"] and not feed._stop.is_set() and now().strftime("%H:%M") < config.SHUTDOWN_TIME:
            try:
                ev = q.get(timeout=1)
                ticks += ev.get("type") == "TICK"
                depth += ev.get("_depth") is not None
                writer.add(ev)
            except queue.Empty:
                writer.idle()  # queue empty: close and publish finished minutes
            if time.monotonic() - last >= 15:
                last = time.monotonic()
                print(
                    f"[{now():%H:%M:%S}] ticks {ticks:,} depth {depth:,} "
                    f"coverage {depth * 100 / max(1, ticks):.1f}% queue {q.qsize()}"
                )
    except RuntimeError:
        # feed.start() raises RuntimeError when a stop signal arrives during the first connect; that
        # ends quietly. Any other error, LoginRejected included, propagates after the finally block.
        if not stop["flag"]:
            raise
    finally:
        feed.stop()
        # Write everything still queued, so no received event is lost.
        while True:
            try:
                writer.add(q.get_nowait())
            except queue.Empty:
                break
        # The open minute is published only at a normal end of day; after an early exit, restart
        # recovery handles it.
        writer.add_feed_event("SESSION_END", time.time())
        writer.close(publish_open=now().strftime("%H:%M") >= config.SHUTDOWN_TIME)
        print(f"Saved {ticks:,} ticks / {depth:,} depth -> {path}")
    # A refused session refresh exits 78, which systemd does not restart. Any other fatal feed error
    # exits non-zero, which systemd does restart.
    if feed.login_refused:
        raise LoginRejected(feed.fatal_error)
    if feed.fatal_error:
        raise RuntimeError(feed.fatal_error)

#!/usr/bin/env python3
"""Kotak Neo market-data recorder for Nifty 200 cash, stock futures and the Nifty 50 index.

Logs in with the Neo SDK (TOTP, then MPIN) and records every WebSocket packet: ticks plus
five-level depth for stocks and futures, and index ticks for the Nifty 50.
Events go through data_server.FullDepthWriter into one SQLite session per day under
full_depth_data/kotak/recordings (or RECORDINGS_DIR). Needs the KOTAK_* login keys in .env.
Run by the systemd recorder timer on weekdays, or by hand: `python kotak_recorder.py`.
Recorder only: no order code, and a full event queue stops the process instead of dropping data.
"""

from __future__ import annotations

import asyncio
import csv
import datetime as dt
import io
import os
import queue
import signal
import sqlite3
import sys
import threading
import time
from pathlib import Path

import pyotp
import requests
from dotenv import load_dotenv
from neo_api_client import NeoAPI
from neo_api_client.websocket.feed import WsToken

from data_server import (
    AUTH_REJECTED_EXIT,
    AuthRejected,
    FullDepthWriter,
    LoginGuard,
    is_listed_holiday,
    make_depth,
)

# --- Configuration ---

BASE = Path(__file__).resolve().parent
# Before Cfg reads its settings, so DEPTH_* and FULL_DEPTH_* in .env apply to manual runs too.
# Values already in the environment (systemd EnvironmentFile) win.
load_dotenv(BASE / ".env")


# Times are IST HH:MM. QUEUE_MAX bounds memory: a full queue stops the recorder instead of dropping
# events. A connected feed silent for ZOMBIE_TIMEOUT_SEC during market hours is reconnected.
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
    CORE_DB_PATH = str(BASE / "data" / "sniper_core.db")
    IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


config = Cfg()


# --- Scrip Cache ---


# The resolved token map is cached per trade date, so a restart later in the day subscribes the
# same contracts without downloading the scrip master again.
class DB:
    @staticmethod
    def init_core_db(p):
        Path(p).parent.mkdir(parents=True, exist_ok=True)
        c = sqlite3.connect(p)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        c.execute(
            "CREATE TABLE IF NOT EXISTS scrip_master(trade_date TEXT,token TEXT,segment TEXT,symbol TEXT,expiry TEXT,PRIMARY KEY(trade_date,segment,token))"
        )
        c.commit()
        return c

    @staticmethod
    def load_scrip_cache(c, d):
        return [
            dict(x)
            for x in c.execute(
                "SELECT token,segment,symbol,expiry FROM scrip_master WHERE trade_date=?", (d,)
            )
        ]

    @staticmethod
    def save_scrip_cache(c, d, rows):
        with c:
            c.execute("DELETE FROM scrip_master WHERE trade_date=?", (d,))
            c.executemany("INSERT OR REPLACE INTO scrip_master VALUES(?,?,?,?,?)", [(d, *r) for r in rows])


db = DB()


# --- Authentication ---

KEYS = ("KOTAK_CONSUMER_KEY", "KOTAK_MOBILE_NUMBER", "KOTAK_UCC", "KOTAK_MPIN", "KOTAK_TOTP_SECRET")
MAX_ATTEMPTS = 2  # low on purpose: repeated bad MPINs can lock the Kotak account


def _load_env():
    load_dotenv(BASE / ".env")
    env = {k: (os.getenv(k) or "").strip() for k in KEYS}
    missing = [k for k, v in env.items() if not v]
    if missing:
        raise ValueError(f"Missing/empty in .env: {', '.join(missing)}")
    if not env["KOTAK_MOBILE_NUMBER"].startswith("+91"):
        raise ValueError("KOTAK_MOBILE_NUMBER must start with +91")
    return env


def generate_safe_totp(secret):
    """Return a TOTP code with at least 4 s of validity left, so it cannot expire in transit."""
    rem = 30 - (int(time.time()) % 30)
    if rem < 4:
        time.sleep(rem + 1)
    return pyotp.TOTP(secret).now()


def _ok(resp):
    """True when a Neo login response carries a session token in `data.token`."""
    return isinstance(resp, dict) and isinstance(resp.get("data"), dict) and bool(resp["data"].get("token"))


def _err(resp):
    """Error text of a Neo response; the SDK uses several key spellings."""
    return (resp.get("error") or resp.get("Error") or resp.get("message")) if isinstance(resp, dict) else resp


class LoginRefused(RuntimeError):
    """Neo answered a login step without a session token (wrong TOTP/MPIN, blocked client)."""


def _refused(resp) -> bool:
    """True when the server itself answered with an error.

    The SDK returns {"Error": ...} (capital E) for a non-JSON reply such as a proxy error page;
    that says nothing about the credentials and is treated as a network problem.
    """
    return isinstance(resp, dict) and "Error" not in resp


def _refused_exception(exc) -> bool:
    """An SDK ApiException with a 4xx status (except 408/429) is the server refusing the login."""
    status = getattr(exc, "status", None)
    return isinstance(status, int) and 400 <= status < 500 and status not in (408, 429)


def login_guard():
    """Refused logins are counted across restarts, so systemd restarts cannot add MPIN attempts."""
    return LoginGuard(Path(config.DATA_DIR) / "kotak_login_guard.json", BASE / ".env")


def get_authenticated_client():
    """Log in (TOTP, then MPIN) and return an authenticated NeoAPI client.

    At most MAX_ATTEMPTS logins are tried per call, and at most MAX_REJECTED_LOGINS_PER_DAY refused
    logins per day across restarts (AuthRejected after that), so a wrong MPIN cannot lock the account.
    Network errors do not count as refusals.
    """
    env = _load_env()
    guard = login_guard()
    last_err = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        guard.check()
        try:
            client = NeoAPI(consumer_key=env["KOTAK_CONSUMER_KEY"], environment="prod")
            resp = client.totp_login(
                mobile_number=env["KOTAK_MOBILE_NUMBER"],
                ucc=env["KOTAK_UCC"],
                totp=generate_safe_totp(env["KOTAK_TOTP_SECRET"]),
            )
            if not _ok(resp):
                error = LoginRefused if _refused(resp) else RuntimeError
                raise error(f"totp_login failed: {_err(resp)}")
            resp = client.totp_validate(mpin=env["KOTAK_MPIN"])
            if not _ok(resp):
                error = LoginRefused if _refused(resp) else RuntimeError
                raise error(f"totp_validate failed: {_err(resp)}")
            guard.succeeded()
            return client
        except Exception as e:
            last_err = e
            if isinstance(e, LoginRefused) or _refused_exception(e):
                count = guard.rejected()
                print(f"[AUTH] Attempt {attempt}/{MAX_ATTEMPTS} refused ({count} today): {e}")
            else:
                print(f"[AUTH] Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
        if attempt < MAX_ATTEMPTS:
            time.sleep(2)
    guard.check()  # the last refusal may have used up today's limit
    raise RuntimeError(f"Kotak Neo login failed after {MAX_ATTEMPTS} attempts: {last_err}")


# --- Symbols ---

NSE_N200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
NIFTY200_MIN_SYMBOLS = 150  # fewer means a broken download (same rule as openalgo.py)
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"}
INDEX_SYMBOL = "NIFTY 50"
INDEX_TOKEN = "Nifty 50"  # Kotak subscribes indices by name, not by numeric token
# NSE F&O expiries count seconds from 1980-01-01 00:00 IST; adding this offset gives Unix time.
FO_EPOCH_OFFSET = 315513000


def _read_csv(text):
    return [
        {k.strip(): (v or "").strip() for k, v in row.items() if isinstance(k, str)}
        for row in csv.DictReader(io.StringIO(text))
    ]


def load_nifty200_symbols(cache_path="data/nifty200.csv"):
    """Nifty 200 symbols from the NSE CSV, cached for 7 days; a failed refresh falls back to the cache."""
    fresh = os.path.exists(cache_path) and (time.time() - os.path.getmtime(cache_path)) < 7 * 86400
    if not fresh:
        try:
            r = requests.get(NSE_N200_URL, headers=UA, timeout=10)
            r.raise_for_status()
            if "Symbol" not in r.text[:300]:
                raise ValueError("unexpected NSE response (no Symbol header)")
            # A truncated download must not replace a good cache.
            found = {row["Symbol"] for row in _read_csv(r.text.lstrip("\ufeff")) if row.get("Symbol")}
            if len(found) < NIFTY200_MIN_SYMBOLS:
                raise ValueError(f"Nifty 200 list has only {len(found)} symbols")
            os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
            with open(cache_path + ".tmp", "w", encoding="utf-8", newline="") as f:
                f.write(r.text)
            os.replace(cache_path + ".tmp", cache_path)
        except Exception as e:
            if not os.path.exists(cache_path):
                raise RuntimeError(f"Nifty 200 download failed and no cache at {cache_path}: {e}")
            print(f"[SCRIP] NSE download failed ({e}); using cached {cache_path}")
    with open(cache_path, encoding="utf-8-sig", newline="") as f:
        return sorted({r["Symbol"] for r in _read_csv(f.read()) if r.get("Symbol")})


def _fetch_segment(client, segment):
    """Download one Neo scrip-master CSV; the SDK returns its URL, or an error object on failure."""
    url = client.scrip_master(exchange_segment=segment)
    if not isinstance(url, str):
        raise RuntimeError(f"scrip_master({segment}) failed: {url}")
    r = requests.get(url, headers=UA, timeout=60)
    r.raise_for_status()
    rows = _read_csv(r.content.decode("utf-8-sig", "replace"))
    if not rows:
        raise RuntimeError(f"scrip_master({segment}) CSV is empty")
    return rows


def _expiry(row, now_ts: float | None = None):
    """Contract expiry date, or None; timestamps in the NSE 1980 epoch are shifted to Unix time.

    The two readings of one number are always ten years apart, so the one nearer to today is
    the right one. A fixed cutoff (such as 1.6e9) would break when 1980-epoch values pass it
    in September 2030.
    """
    ts = int(float(row.get("lExpiryDate") or row.get("pExpiryDate") or 0))
    if ts <= 0:
        return None
    current = time.time() if now_ts is None else now_ts
    if abs(ts + FO_EPOCH_OFFSET - current) < abs(ts - current):
        ts += FO_EPOCH_OFFSET
    return dt.datetime.fromtimestamp(ts, config.IST).date()


def _weekdays_left(today, expiry):
    """Count the weekdays after `today` up to and including `expiry`."""
    return sum(1 for i in range(1, (expiry - today).days + 1) if (today + dt.timedelta(days=i)).weekday() < 5)


def _fetch_rows(client, symbols, today):
    """Rows of (token, segment, symbol, expiry): the index, NSE cash and one stock future per symbol."""
    want = set(symbols)
    cash = {
        r["pSymbolName"]: r["pSymbol"]
        for r in _fetch_segment(client, "nse_cm")
        if r.get("pGroup") == "EQ" and r.get("pSymbolName") in want and r.get("pSymbol")
    }
    missing = sorted(want - set(cash))
    if missing:
        print(f"[SCRIP] {len(missing)} symbols not found in nse_cm EQ: {missing}")
    rows = [(INDEX_TOKEN, "INDEX", INDEX_SYMBOL, "")] + [(t, "CASH", s, "") for s, t in sorted(cash.items())]
    # If F&O mapping fails, keep recording cash and the index instead of aborting the session.
    try:
        by_sym = {}
        for r in _fetch_segment(client, "nse_fo"):
            if r.get("pInstType") == "FUTSTK" and r.get("pSymbolName") in want and r.get("pSymbol"):
                exp = _expiry(r)
                if exp and exp >= today:
                    by_sym.setdefault(r["pSymbolName"], []).append((exp, r["pSymbol"]))
        for sym, lst in sorted(by_sym.items()):
            lst.sort()
            # Use the next expiry once the nearest one has two or fewer weekdays left.
            exp, tok = lst[1] if len(lst) > 1 and _weekdays_left(today, lst[0][0]) <= 2 else lst[0]
            rows.append((tok, "FUT", sym, exp.isoformat()))
    except Exception as e:
        print(f"[SCRIP] F&O mapping failed, continuing CASH-only: {e}")
    return rows


def _build_maps(rows):
    """Key instruments by "exch_seg:token" and link each symbol to its cash and future keys."""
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


def load_symbol_maps(client, symbols):
    """Return (token_to_info, symbol_to_tokens) for today, from the scrip cache or a fresh download."""
    today = dt.datetime.now(config.IST).date()
    conn = db.init_core_db(config.CORE_DB_PATH)
    try:
        rows = [
            (r["token"], r["segment"], r["symbol"], r["expiry"])
            for r in db.load_scrip_cache(conn, today.isoformat())
        ]
        if rows:
            print(f"[SCRIP] Using cached scrip map for {today} ({len(rows)} tokens)")
        else:
            rows = _fetch_rows(client, symbols, today)
            # Do not cache a cash-only fallback, so a restart retries the F&O mapping.
            if any(r[1] == "FUT" for r in rows):
                db.save_scrip_cache(conn, today.isoformat(), rows)
    finally:
        conn.close()
    return _build_maps(rows)


# --- Live Feed ---

BACKOFF_SEC = (2, 5, 10, 30)
# Carry-forward exception: a zero best bid/ask means an empty book side and is stored as is.
# Only an absent value (None, no book in the packet) takes the previous bid/ask.
DEPTH_KEYS = ("best_bid", "best_ask")


def _today_ts(hhmm, extra_sec=0):
    """Unix time of today's HH:MM in IST, plus `extra_sec`."""
    h, m = map(int, hhmm.split(":"))
    return (
        dt.datetime.now(config.IST).replace(hour=h, minute=m, second=0, microsecond=0).timestamp() + extra_sec
    )


class LiveFeed:
    """Kotak Neo WebSocket feed that turns SDK messages into TICK events on a bounded queue.

    The SDK runs on a private asyncio loop thread with its auto-reconnect off. The watchdog
    thread owns every reconnect and brackets each outage with DISCONNECT and RECONNECT events.
    """

    def __init__(self, client, token_to_info, tick_queue):
        self.client = client
        self.token_to_info = token_to_info
        self.tick_queue = tick_queue
        self.last_tick_ts = 0.0
        self.last_state = {}
        self._open_ts = _today_ts(config.MARKET_OPEN)
        self._close_ts = _today_ts(config.MARKET_CLOSE, extra_sec=5)  # 5 s grace after the close
        # Index packets may carry the index name instead of the subscribed token; see _resolve().
        self._alias = {}
        for key, info in token_to_info.items():
            if info["segment"] == "INDEX":
                self._alias[info["token"].lower()] = key
                self._alias[info["symbol"].lower()] = key
        self._raw_seen = set()
        self._bad_msgs = 0
        self._ws = None
        self._pump_task = None
        self._connected_at = 0.0
        self._stop = threading.Event()
        self.fatal_error = None
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._loop.run_forever, name="feed-loop", daemon=True)
        self._watchdog = threading.Thread(target=self._watch, name="feed-watchdog", daemon=True)

    def _enqueue(self, event):
        """Queue an event without blocking; a full queue is fatal, so data is never dropped silently."""
        try:
            self.tick_queue.put_nowait(event)
        except queue.Full as exc:
            self.fatal_error = f"Kotak recorder queue full ({self.tick_queue.maxsize} events)"
            self._stop.set()
            raise RuntimeError(self.fatal_error) from exc

    def _note_bad_message(self, error=None):
        """Count a skipped packet; the first 20 are logged and stored as FEED_WARNING events."""
        self._bad_msgs += 1
        if self._bad_msgs <= 20:
            print(f"[FEED] Bad message #{self._bad_msgs} skipped: {error!r}")
            # Store the drop as FEED_WARNING so the gap is visible in the data, not only in the journal.
            self._enqueue(
                {
                    "type": "FEED_WARNING",
                    "ts": time.time(),
                    "message": f"dropped Kotak packet #{self._bad_msgs}: {error!r}"[:500],
                }
            )

    def _run(self, coro, timeout=180):
        """Run a coroutine on the feed loop thread and wait; cancel it on timeout or error."""
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return fut.result(timeout)
        except BaseException:
            fut.cancel()
            raise

    async def _open(self, on_ready=None):
        """Connect and subscribe every token in batches; runs on the feed loop."""
        ws = self.client.create_websocket(max_reconnect_attempts=0)  # watchdog owns reconnects
        ws.on_error = lambda e: print(f"[FEED] WebSocket error: {e}")
        await ws.connect()
        self._ws = ws
        if on_ready:
            on_ready()  # RECONNECT must be queued before the first tick of this connection
        self._pump_task = self._loop.create_task(self._pump(ws))
        try:
            items = list(self.token_to_info.values())
            for i in range(0, len(items), config.BATCH_SIZE):
                batch = items[i : i + config.BATCH_SIZE]
                for seg, sub_fn in (
                    ("CASH", ws.subscribe_depth),  # SFeedScrip with buy/sell + ltp/vol/atp
                    ("FUT", ws.subscribe_scrips),  # SFeedScrip with ltp/oi/vol
                    ("INDEX", ws.subscribe_index),  # SFeedIndex
                ):
                    toks = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == seg]
                    if toks:
                        await sub_fn(toks)
                await asyncio.sleep(config.BATCH_DELAY_SEC)
        except BaseException:
            # RECONNECT is already queued; queue DISCONNECT so the next attempt starts a new pair.
            if on_ready:
                self._enqueue({"type": "DISCONNECT", "ts": time.time()})
            raise
        self._connected_at = time.time()
        print(f"[FEED] Connected, subscribed {ws.subscription_count} tokens")

    async def _pump(self, ws):
        """Pass every SDK message to _on_message until the socket closes."""
        try:
            async for msg in ws:
                try:
                    self._on_message(msg)
                except RuntimeError:
                    if self.fatal_error:  # queue overflow: stop instead of dropping data
                        raise
                    self._note_bad_message()
                except Exception as e:  # one bad packet must not end the stream
                    self._note_bad_message(e)
        except Exception as e:
            if not self._stop.is_set():
                print(f"[FEED] Stream ended: {e}")

    def _resolve(self, m):
        """token_to_info key of a message, falling back to the index aliases; None if unmapped."""
        key = f"{m.exchange_segment}:{m.instrument_token}"
        if key in self.token_to_info:
            return key
        alias = (
            self._alias.get(key)
            or self._alias.get((getattr(m, "name", "") or "").lower())
            or self._alias.get((getattr(m, "trading_symbol", "") or "").lower())
        )
        if alias:
            self._alias[key] = alias
        elif config.DEBUG_RAW_TICKS > 0 and "UNMAPPED" not in self._raw_seen:
            self._raw_seen.add("UNMAPPED")
            print(f"[RAW UNMAPPED] {type(m).__name__}: {m.model_dump()}")
        return alias

    def _on_message(self, m):
        ts = time.time()
        # Pre-open packets still carry the previous day's cumulative volume, and the never-decreasing
        # cum_vol rule below would lock that stale value in. Drop everything outside market hours.
        if not (self._open_ts <= ts <= self._close_ts):
            return
        if m.type not in ("scrip", "index"):
            if config.DEBUG_RAW_TICKS > 0 and "OTHER" not in self._raw_seen:
                self._raw_seen.add("OTHER")
                print(f"[RAW OTHER] {type(m).__name__} (type={m.type}): {m.model_dump()}")
            return
        key = self._resolve(m)
        if key is None:
            return
        info = self.token_to_info[key]
        is_idx = m.type == "index"
        if config.DEBUG_RAW_TICKS > 0 and info["segment"] not in self._raw_seen:
            self._raw_seen.add(info["segment"])
            print(f"[RAW {info['segment']}] {type(m).__name__}: {m.model_dump()}")

        new = {
            "ltp": float(m.last_traded_price or 0.0),
            "cum_vol": 0 if is_idx else int(m.volume_traded_today or 0),
            "atp": 0.0 if is_idx else float(m.average_trade_price or 0.0),
            "best_bid": 0.0 if is_idx else (float(m.buy[0].price or 0.0) if m.buy else None),
            "best_ask": 0.0 if is_idx else (float(m.sell[0].price or 0.0) if m.sell else None),
            "oi": int(m.open_interest or 0) if info["segment"] == "FUT" else 0,
            "prev_close": float(m.close_price or 0.0),
            "day_high": float(m.high_price or 0.0),
            "day_low": float(m.low_price or 0.0),
        }
        if new["cum_vol"] < 0:
            return
        prev = self.last_state.get(key, {})
        state = {}
        # Packets can be partial: a missing or zero field keeps its last known value (see DEPTH_KEYS).
        for k, v in new.items():
            if v is None or (not v and k not in DEPTH_KEYS):
                v = prev.get(k, 0.0 if v is None else v)
            state[k] = v
        # Cumulative volume never decreases within a session.
        state["cum_vol"] = max(state["cum_vol"], prev.get("cum_vol", 0))
        if state["ltp"] <= 0:  # nothing is recorded before the first traded price
            return

        self.last_state[key] = state
        self.last_tick_ts = ts
        self._enqueue(
            {"type": "TICK", "ts": ts, "segment": info["segment"], "symbol": info["symbol"], **state}
        )

    @staticmethod
    async def _close(ws, pump_task):
        if pump_task:
            pump_task.cancel()
        await ws.close()

    def _close_ws(self):
        ws, task = self._ws, self._pump_task
        self._ws, self._pump_task = None, None
        if ws is not None:
            try:
                self._run(self._close(ws, task), timeout=10)
            except Exception as e:
                print(f"[FEED] Close error: {e}")

    def _connect_with_backoff(self, on_ready=None):
        """Open and subscribe with BACKOFF_SEC delays; False when stopped or out of attempts."""
        attempt = 0
        while not self._stop.is_set() and attempt < config.MAX_CONNECT_ATTEMPTS:
            try:
                # Repeated failures often mean an expired session; log in again before the 3rd and 7th try.
                if attempt in (2, 6):
                    print("[FEED] Refreshing Kotak session")
                    self.client = get_authenticated_client()
                self._run(self._open(on_ready))
                return True
            except AuthRejected as e:
                # Refused credentials do not get better with more attempts; stop for the day.
                self.auth_rejected = True
                self.fatal_error = f"Kotak Neo login refused: {e}"
                self._stop.set()
                return False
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

    def _watch(self):
        """Every 5 s in market hours, reconnect a dead or silent feed.

        This thread is the only caller of reconnect().
        """
        while not self._stop.wait(5):
            now = time.time()
            if not (self._open_ts <= now < self._close_ts):
                continue
            ref = max(self.last_tick_ts, self._connected_at, self._open_ts)
            dead = self._ws is None or not self._ws.is_connected
            if dead or (now - ref) > config.ZOMBIE_TIMEOUT_SEC:
                print(f"[FEED] {'Socket down' if dead else 'Zombie feed'}; reconnecting")
                self.reconnect()

    def start(self):
        self._loop_thread.start()
        if not self._connect_with_backoff():
            raise RuntimeError("LiveFeed stopped before it could connect")
        self._watchdog.start()

    def reconnect(self):
        """Reopen the socket and bracket the outage with DISCONNECT and RECONNECT events.

        DISCONNECT is stamped at the last tick, or at the last successful connect when no tick
        came after it, so the gap covers the silent seconds without reaching back before the
        previous RECONNECT. Running out of attempts sets fatal_error and stops the recorder.
        """
        down_ts = time.time()
        since = max(self.last_tick_ts, self._connected_at) or down_ts
        self._enqueue({"type": "DISCONNECT", "ts": since})
        self._close_ws()

        def on_ready():
            current = time.time()
            self._enqueue({"type": "RECONNECT", "ts": current, "gap_sec": round(current - since, 3)})

        if not self._connect_with_backoff(on_ready):
            self.fatal_error = self.fatal_error or "Kotak reconnect attempts exhausted"
            self._stop.set()

    def stop(self):
        self._stop.set()
        if self._watchdog.is_alive():
            self._watchdog.join(timeout=10)
        if self._loop_thread.is_alive():
            self._close_ws()
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join(timeout=5)


# --- Full-Depth Feed ---


class FullDepthKotakFeed(LiveFeed):
    """LiveFeed that also attaches each five-level book to its TICK event as `_depth`."""

    def _run(self, coro, timeout=90):
        # Each subscribe call can wait up to the SDK's 5 s ack timeout, and the full Nifty 200
        # cash + FUT + index set needs about 15 calls. 90 s leaves room for slow acks and stays
        # well inside systemd's TimeoutStopSec. (The default was 30, so min() never reached 90.)
        return super()._run(coro, timeout=min(timeout, 90))

    async def _open(self, on_ready=None):
        """Like LiveFeed._open, but futures also get depth subscriptions unless KOTAK_FUT_DEPTH=0."""
        ws = self.client.create_websocket(max_reconnect_attempts=0)  # watchdog owns reconnects
        ws.on_error = lambda e: print(f"[FEED] WebSocket error: {e}")
        await ws.connect()
        self._ws = ws
        if on_ready:
            on_ready()  # RECONNECT must be queued before the first tick of this connection
        self._pump_task = self._loop.create_task(self._pump(ws))
        try:
            items = list(self.token_to_info.values())
            batch_size = int(os.getenv("DEPTH_BATCH_SIZE", "60"))
            batch_delay = float(os.getenv("DEPTH_BATCH_DELAY", "0.4"))
            fut_depth = os.getenv("KOTAK_FUT_DEPTH", "1") == "1"
            for i in range(0, len(items), batch_size):
                batch = items[i : i + batch_size]
                cash = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "CASH"]
                fut = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "FUT"]
                idx = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "INDEX"]
                if cash:
                    await ws.subscribe_depth(cash)
                if fut:
                    await (ws.subscribe_depth(fut) if fut_depth else ws.subscribe_scrips(fut))
                if idx:
                    await ws.subscribe_index(idx)
                await asyncio.sleep(batch_delay)
        except BaseException:
            # RECONNECT is already queued; queue DISCONNECT so the next attempt starts a new pair.
            if on_ready:
                self._enqueue({"type": "DISCONNECT", "ts": time.time()})
            raise
        self._connected_at = time.time()
        print(f"[FEED] Connected, subscribed {ws.subscription_count} tokens (Kotak full-depth)")

    def _on_message(self, m):
        ts = time.time()
        # Same market-hours filter as LiveFeed._on_message (pre-open volume trap).
        if not (self._open_ts <= ts <= self._close_ts):
            return
        if m.type not in ("scrip", "index"):
            return
        key = self._resolve(m)
        if key is None:
            return
        info = self.token_to_info[key]
        is_idx = m.type == "index"
        bids, asks = list(getattr(m, "buy", None) or []), list(getattr(m, "sell", None) or [])
        new = {
            "ltp": float(m.last_traded_price or 0),
            "cum_vol": 0 if is_idx else int(m.volume_traded_today or 0),
            "atp": 0.0 if is_idx else float(m.average_trade_price or 0),
            "best_bid": 0.0 if is_idx else (float(bids[0].price or 0) if bids else None),
            "best_ask": 0.0 if is_idx else (float(asks[0].price or 0) if asks else None),
            "oi": int(m.open_interest or 0) if info["segment"] == "FUT" else 0,
            "prev_close": float(m.close_price or 0),
            "day_high": float(m.high_price or 0),
            "day_low": float(m.low_price or 0),
        }
        if new["cum_vol"] < 0:
            return
        prev = self.last_state.get(key, {})
        state = {}
        for k, v in new.items():
            if v is None or (not v and k not in DEPTH_KEYS):
                v = prev.get(k, 0.0 if v is None else v)
            state[k] = v
        # Cumulative volume never decreases within a session.
        state["cum_vol"] = max(state["cum_vol"], prev.get("cum_vol", 0))
        if state["ltp"] <= 0:  # nothing is recorded before the first traded price
            return
        event = {"type": "TICK", "ts": ts, "segment": info["segment"], "symbol": info["symbol"], **state}
        if not is_idx:
            # Per-packet values, kept outside `state` so they are never carried forward to a later tick.
            # The writer stores circuit limits only when they first appear or change.
            event["last_traded_qty"] = getattr(m, "last_trade_qty", None)
            event["upper_circuit"] = getattr(m, "upper_circuit_limit", None)
            event["lower_circuit"] = getattr(m, "lower_circuit_limit", None)
        if not is_idx and (bids or asks):
            # Kotak packets carry no sequence number; last_update_time serves as the exchange timestamp.
            event["_depth"] = make_depth(
                receive_ts=ts,
                exchange_ts=getattr(m, "last_update_time", None),
                segment=info["segment"],
                symbol=info["symbol"],
                token=info["token"],
                sequence_number=None,
                bids=bids,
                asks=asks,
                total_buy_qty=getattr(m, "total_buy_quantity", None),
                total_sell_qty=getattr(m, "total_sell_quantity", None),
            )
        self.last_state[key] = state
        self.last_tick_ts = ts
        self._enqueue(event)


# --- Recorder ---


def now():
    return dt.datetime.now(config.IST)


def main():
    """Record today's session: skip weekends, listed holidays and starts after SHUTDOWN_TIME."""
    if now().weekday() >= 5 or now().strftime("%H:%M") >= config.SHUTDOWN_TIME:
        print("Market closed; nothing to record.")
        return
    if is_listed_holiday(config.DATA_DIR, now().date()):
        print("Listed NSE holiday; nothing to record.")
        return
    try:
        client = get_authenticated_client()
    except AuthRejected as e:
        print(f"[AUTH] {e}")
        sys.exit(AUTH_REJECTED_EXIT)  # systemd does not restart on this status
    symbols = load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
    token_to_info, _ = load_symbol_maps(client, symbols)
    segs = [x["segment"] for x in token_to_info.values()]
    print(f"Kotak login OK | CASH {segs.count('CASH')} FUT {segs.count('FUT')} INDEX {segs.count('INDEX')}")
    rec = Path(os.getenv("RECORDINGS_DIR", BASE / "full_depth_data" / "kotak" / "recordings"))
    path = rec / f"kotak_full_{now():%Y-%m-%d}.db"
    writer = FullDepthWriter(
        path, "KOTAK", int(os.getenv("DEPTH_FLUSH_ROWS", "1000")), float(os.getenv("DEPTH_FLUSH_SEC", "2"))
    )
    q = queue.Queue(maxsize=config.QUEUE_MAX)
    stop = {"flag": False}
    feed = FullDepthKotakFeed(client, token_to_info, q)

    # SIGINT/SIGTERM (systemd stop) end the loop; the finally block still drains and closes the session.
    def halt(*_):
        stop["flag"] = True
        feed._stop.set()

    signal.signal(signal.SIGINT, halt)
    signal.signal(signal.SIGTERM, halt)
    ticks = depth = 0
    last = time.monotonic()
    try:
        feed.start()
        writer.add_feed_event("CONNECT", time.time(), message="Kotak started")
        while not stop["flag"] and not feed._stop.is_set() and now().strftime("%H:%M") < config.SHUTDOWN_TIME:
            try:
                ev = q.get(timeout=1)
                ticks += ev.get("type") == "TICK"
                depth += ev.get("_depth") is not None
                writer.add(ev)
            except queue.Empty:
                writer.idle()  # queue drained: close finished minutes and publish them
            if time.monotonic() - last >= 15:
                last = time.monotonic()
                print(
                    f"[{now():%H:%M:%S}] ticks {ticks:,} depth {depth:,} coverage {depth*100/max(1,ticks):.1f}% queue {q.qsize()}"
                )
    except RuntimeError:
        # feed.start() raises when a stop signal arrives while it is still connecting,
        # or when the broker refused a session refresh (exit status below).
        if not stop["flag"] and not getattr(feed, "auth_rejected", False):
            raise
    finally:
        feed.stop()
        # Write whatever the feed already queued, so no received event is lost.
        while True:
            try:
                writer.add(q.get_nowait())
            except queue.Empty:
                break
        # Only a normal end of day publishes the open minute; an early exit leaves it for restart recovery.
        writer.add_feed_event("SESSION_END", time.time())
        writer.close(publish_open=now().strftime("%H:%M") >= config.SHUTDOWN_TIME)
        print(f"Saved {ticks:,} ticks / {depth:,} depth -> {path}")
    if getattr(feed, "auth_rejected", False):
        print(f"[AUTH] {feed.fatal_error}")
        sys.exit(AUTH_REJECTED_EXIT)  # refused credentials: no systemd restart
    # Exit non-zero on a fatal feed error so systemd restarts the recorder.
    if feed.fatal_error:
        raise RuntimeError(feed.fatal_error)


if __name__ == "__main__":
    main()

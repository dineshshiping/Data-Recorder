#!/usr/bin/env python3
"""Angel One market-data recorder for Nifty 200 cash, stock futures and the Nifty 50 index.

Logs in with SmartAPI (client code, PIN, TOTP) and records every SmartWebSocketV2 packet: SNAP_QUOTE
(tick plus five-level depth) for stocks and futures, QUOTE for the index. Prices arrive in paise.
Events go through data_server.FullDepthWriter into one SQLite session per day under
full_depth_data/angel/recordings (or RECORDINGS_DIR). Needs the ANGEL_* login keys in .env.
Run by the systemd recorder timer on weekdays, or by hand: `python angel_recorder.py`.
Recorder only: no order code, and a full event queue stops the process instead of dropping data.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import logging
import os
import queue
import signal
import sqlite3
import ssl
import struct
import sys
import threading
import time
from pathlib import Path

import certifi
import logzero
import pyotp
import requests
import websocket
from dotenv import load_dotenv
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

from data_server import (
    AUTH_REJECTED_EXIT,
    AuthRejected,
    FullDepthWriter,
    LoginGuard,
    is_listed_holiday,
    make_depth,
)

BASE = Path(__file__).resolve().parent
# Before Cfg reads its settings, so DEPTH_* and FULL_DEPTH_* in .env apply to manual runs too.
# Values already in the environment (systemd EnvironmentFile) win.
load_dotenv(BASE / ".env")


# --- SDK Log Suppression ---


def silence_sdk_logs():
    """Keep SmartAPI logging away from files and journald.

    On errors the SDK logs request parameters (PIN, TOTP) and the API-key header, and every SDK
    constructor attaches a dated log file again. Detach the file and keep only CRITICAL on stderr
    so credentials reach neither files nor journald. Call it again after each SDK constructor.
    """
    logzero.logfile(None)
    logzero.loglevel(logging.CRITICAL)


silence_sdk_logs()  # at import, before any SmartAPI object exists


# --- Configuration ---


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
    CORE_DB_PATH = str(BASE / "data" / "angel_scrip.db")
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

KEYS = ("ANGEL_API_KEY", "ANGEL_CLIENT_CODE", "ANGEL_PIN", "ANGEL_TOTP_SECRET")
MAX_ATTEMPTS = 2  # low on purpose: repeated bad PINs can lock the Angel One account


def _load_env():
    load_dotenv(BASE / ".env")
    env = {k: (os.getenv(k) or "").strip() for k in KEYS}
    missing = [k for k, v in env.items() if not v]
    if missing:
        raise ValueError(f"Missing/empty in .env: {', '.join(missing)}")
    return env


def generate_safe_totp(secret):
    """Return a TOTP code with at least 4 s of validity left, so it cannot expire in transit."""
    rem = 30 - (int(time.time()) % 30)
    if rem < 4:
        time.sleep(rem + 1)
    return pyotp.TOTP(secret).now()


class LoginRefused(RuntimeError):
    """generateSession answered without a session (wrong PIN/TOTP/API key, blocked client)."""


def login_guard():
    """Refused logins are counted across restarts, so systemd restarts cannot add PIN attempts."""
    return LoginGuard(Path(config.DATA_DIR) / "angel_login_guard.json", BASE / ".env")


def get_authenticated_client():
    """Log in and return a SmartConnect client that holds a JWT and a feed token.

    At most MAX_ATTEMPTS logins are tried per call, and at most MAX_REJECTED_LOGINS_PER_DAY refused
    logins per day across restarts (AuthRejected after that), so a wrong PIN cannot lock the account.
    Network errors do not count as refusals.
    """
    env = _load_env()
    guard = login_guard()
    last_err = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        guard.check()
        try:
            client = SmartConnect(api_key=env["ANGEL_API_KEY"])
            silence_sdk_logs()  # the constructor attached a log file again; detach it before any request
            resp = client.generateSession(
                env["ANGEL_CLIENT_CODE"], env["ANGEL_PIN"], generate_safe_totp(env["ANGEL_TOTP_SECRET"])
            )
            data = resp.get("data") if isinstance(resp, dict) else None
            if not (
                isinstance(resp, dict)
                and resp.get("status")
                and isinstance(data, dict)
                and data.get("jwtToken")
            ):
                # Report message and error code only; never log the token payload.
                err = (resp.get("message"), resp.get("errorcode")) if isinstance(resp, dict) else resp
                if isinstance(resp, dict):
                    raise LoginRefused(f"generateSession failed: {err}")
                raise RuntimeError(f"generateSession failed: {err}")
            if not client.getfeedToken():
                raise RuntimeError("generateSession returned no feed token")
            guard.succeeded()
            return client
        except LoginRefused as e:
            last_err = e
            count = guard.rejected()
            print(f"[AUTH] Attempt {attempt}/{MAX_ATTEMPTS} refused ({count} today): {e}")
        except Exception as e:
            last_err = e
            print(f"[AUTH] Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
        if attempt < MAX_ATTEMPTS:
            time.sleep(2)
    guard.check()  # the last refusal may have used up today's limit
    raise RuntimeError(f"Angel One login failed after {MAX_ATTEMPTS} attempts: {last_err}")


# --- Symbols ---

NSE_N200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
NIFTY200_MIN_SYMBOLS = 150  # fewer means a broken download (same rule as openalgo.py)
ANGEL_SCRIP_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"}
INDEX_SYMBOL = "NIFTY 50"
INDEX_TOKEN = "99926000"  # Angel One token for the Nifty 50 index (exch NSE, type AMXIDX)


def _read_csv(text):
    return [
        {k.strip(): (v or "").strip() for k, v in row.items() if isinstance(k, str)}
        for row in csv.DictReader(io.StringIO(text))
    ]


def load_nifty200_symbols(cache_path=os.path.join(config.DATA_DIR, "nifty200.csv")):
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


def _fetch_scrips():
    r = requests.get(ANGEL_SCRIP_URL, headers=UA, timeout=120)  # ~40 MB, fetched once per day
    r.raise_for_status()
    rows = r.json()
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Angel One scrip master is empty or malformed")
    return rows


def _expiry(row):
    """Contract expiry from the scrip master's DDMONYYYY field (for example 30SEP2025), or None."""
    try:
        return dt.datetime.strptime(row.get("expiry", ""), "%d%b%Y").date()
    except ValueError:
        return None


def _weekdays_left(today, expiry):
    """Count the weekdays after `today` up to and including `expiry`."""
    return sum(1 for i in range(1, (expiry - today).days + 1) if (today + dt.timedelta(days=i)).weekday() < 5)


def _fetch_rows(symbols, today):
    """Rows of (token, segment, symbol, expiry): the index, NSE cash and one stock future per symbol."""
    want = set(symbols)
    scrips = _fetch_scrips()
    cash = {
        r["name"]: r["token"]
        for r in scrips
        if r.get("exch_seg") == "NSE" and r.get("name") in want and r.get("symbol") == f"{r.get('name')}-EQ"
    }
    missing = sorted(want - set(cash))
    if missing:
        print(f"[SCRIP] {len(missing)} symbols not found as NSE -EQ: {missing}")
    rows = [(INDEX_TOKEN, "INDEX", INDEX_SYMBOL, "")] + [(t, "CASH", s, "") for s, t in sorted(cash.items())]
    # If F&O mapping fails, keep recording cash and the index instead of aborting the session.
    try:
        by_sym = {}
        for r in scrips:
            if r.get("exch_seg") == "NFO" and r.get("instrumenttype") == "FUTSTK" and r.get("name") in want:
                exp = _expiry(r)
                if exp and exp >= today and r.get("token"):
                    by_sym.setdefault(r["name"], []).append((exp, r["token"]))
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
    """Return (token_to_info, symbol_to_tokens) for today, from the scrip cache or a fresh download.

    `client` is unused because the Angel scrip master is public; it keeps the Kotak signature.
    """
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
            rows = _fetch_rows(symbols, today)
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
EXCH_TYPE = {"nse_cm": SmartWebSocketV2.NSE_CM, "nse_fo": SmartWebSocketV2.NSE_FO}
EXCH_NAME = {v: k for k, v in EXCH_TYPE.items()}
# SNAP_QUOTE carries ltp, volume, atp, OHLC, close, OI and best-5 depth; QUOTE is enough for the index
MODES = {
    "CASH": SmartWebSocketV2.SNAP_QUOTE,
    "FUT": SmartWebSocketV2.SNAP_QUOTE,
    "INDEX": SmartWebSocketV2.QUOTE,
}
PRICE_DIV = 100.0  # Angel One streams NSE prices in paise
HEARTBEAT_SEC = 25  # the server expects a text "ping" at least every 30 s; the SDK never sends one
OPEN_TIMEOUT_SEC = 30  # connect plus all subscriptions must finish within this time


def _today_ts(hhmm, extra_sec=0):
    """Unix time of today's HH:MM in IST, plus `extra_sec`."""
    h, m = map(int, hhmm.split(":"))
    return (
        dt.datetime.now(config.IST).replace(hour=h, minute=m, second=0, microsecond=0).timestamp() + extra_sec
    )


def _parse(ws, data):
    try:
        return ws._parse_binary_data(data)
    except struct.error:
        # The SDK parser rejects the short 51-byte QUOTE frame sent for the Nifty index. Only that
        # exact frame gets the LTP-only fallback; a truncated SNAP_QUOTE packet must still fail loudly.
        if len(data) != 51:
            raise
        exchange_type = data[1]
        token = data[2:27].split(b"\0", 1)[0].decode()
        if exchange_type != SmartWebSocketV2.NSE_CM or token != INDEX_TOKEN:
            raise
        return {
            "subscription_mode": data[0],
            "exchange_type": exchange_type,
            "token": token,
            "last_traded_price": struct.unpack_from("<q", data, 43)[0],
        }


class LiveFeed:
    """Angel One SmartWebSocketV2 feed that turns binary packets into TICK events on a bounded queue.

    The socket runs on its own thread with SDK retries off. The watchdog thread sends the text
    heartbeat, owns every reconnect and brackets each outage with DISCONNECT and RECONNECT events.
    """

    def __init__(self, client, token_to_info, tick_queue):
        self.client = client
        self.token_to_info = token_to_info
        self.tick_queue = tick_queue
        self.last_tick_ts = 0.0
        self.last_state = {}
        self._open_ts = _today_ts(config.MARKET_OPEN)
        self._close_ts = _today_ts(config.MARKET_CLOSE, extra_sec=5)  # 5 s grace after the close
        self._raw_seen = set()
        self._bad_msgs = 0
        self._ws = None
        self._ws_thread = None
        self._on_ready = None
        self._opened = threading.Event()
        self._connected_at = 0.0
        self._stop = threading.Event()
        self.fatal_error = None
        self._watchdog = threading.Thread(target=self._watch, name="feed-watchdog", daemon=True)

    def _enqueue(self, event):
        """Queue an event without blocking; a full queue is fatal, so data is never dropped silently."""
        try:
            self.tick_queue.put_nowait(event)
        except queue.Full as exc:
            self.fatal_error = f"Angel recorder queue full ({self.tick_queue.maxsize} events)"
            self._stop.set()
            raise RuntimeError(self.fatal_error) from exc

    def _open(self, on_ready=None):
        """Start a new socket thread and wait until _handle_open has subscribed every token."""
        c = self.client
        ws = SmartWebSocketV2(
            f"Bearer {c.access_token}", c.api_key, c.userId, c.getfeedToken(), max_retry_attempt=0
        )
        silence_sdk_logs()  # the WebSocket constructor re-attaches an INFO log file
        ws.input_request_dict = {}  # the SDK keeps this dict at class level; isolate it per connection
        # Replace the SDK's internal callbacks: no SDK self-reconnect, and per-packet error handling.
        ws._on_open = lambda wsapp: self._handle_open(ws)
        ws._on_data = lambda wsapp, data, dtype, cont: self._on_data(ws, data, dtype)
        ws._on_error = lambda wsapp, err: print(f"[FEED] WebSocket error: {err}")
        ws._on_close = lambda *a: None
        self._opened.clear()
        self._on_ready = on_ready
        self._ws = ws
        self._ws_thread = threading.Thread(target=self._run_ws, args=(ws,), name="feed-ws", daemon=True)
        self._ws_thread.start()
        if not self._opened.wait(OPEN_TIMEOUT_SEC):
            raise ConnectionError(f"Angel One feed not open/subscribed within {OPEN_TIMEOUT_SEC}s")

    @staticmethod
    def _run_ws(ws):
        """Run the socket like SmartWebSocketV2.connect(), but with TLS verification.

        The SDK passes ``cert_reqs=CERT_NONE``, which would hand the JWT, API key, client code
        and feed token to any interceptor. Here the certificate chain is verified against
        certifi and the hostname is checked.
        """
        headers = {
            "Authorization": ws.auth_token,
            "x-api-key": ws.api_key,
            "x-client-code": ws.client_code,
            "x-feed-token": ws.feed_token,
        }
        try:
            ws.wsapp = websocket.WebSocketApp(
                ws.ROOT_URI,
                header=headers,
                on_open=ws._on_open,
                on_error=ws._on_error,
                on_close=ws._on_close,
                on_data=ws._on_data,
                on_ping=ws._on_ping,
                on_pong=ws._on_pong,
            )
            ws.wsapp.run_forever(
                sslopt={"cert_reqs": ssl.CERT_REQUIRED, "check_hostname": True, "ca_certs": certifi.where()},
                ping_interval=ws.HEART_BEAT_INTERVAL,
            )
        except Exception as e:
            print(f"[FEED] Socket thread ended: {e!r}")

    def _handle_open(self, ws):
        """Subscribe all tokens in batches; runs on the socket thread before any tick can arrive.

        A socket that opens after its attempt timed out (it was already replaced) is ignored: it must
        not queue RECONNECT or mark the new connection as subscribed.
        """
        if ws is not self._ws:
            return
        try:
            if self._on_ready:
                self._on_ready()  # RECONNECT is queued before the first subscription is sent
            items = list(self.token_to_info.values())
            for i in range(0, len(items), config.BATCH_SIZE):
                by_mode = {}
                for v in items[i : i + config.BATCH_SIZE]:
                    by_mode.setdefault(MODES[v["segment"]], {}).setdefault(
                        EXCH_TYPE[v["exch_seg"]], []
                    ).append(v["token"])
                for mode, by_exch in by_mode.items():
                    ws.subscribe(
                        f"rec{i:07d}", mode, [{"exchangeType": e, "tokens": t} for e, t in by_exch.items()]
                    )
                time.sleep(config.BATCH_DELAY_SEC)
            if ws is not self._ws:
                return  # replaced while subscribing
            self._connected_at = time.time()
            self._opened.set()
            print(f"[FEED] Connected, subscribed {len(items)} tokens")
        except Exception as e:
            print(f"[FEED] Subscribe failed: {e!r}")
            # RECONNECT is already queued; queue DISCONNECT so the next attempt starts a new pair.
            if self._on_ready:
                self._enqueue({"type": "DISCONNECT", "ts": time.time()})

    def _on_data(self, ws, data, dtype):
        # Opcode 2 is binary. Text frames ("pong") and frames from a replaced socket are ignored.
        if dtype != 2 or ws is not self._ws:
            return
        try:
            self._on_message(_parse(ws, data))
        except RuntimeError:
            if self.fatal_error:  # queue overflow: stop instead of dropping data
                raise
            self._bad_msgs += 1
        except Exception as e:  # one bad packet must not end the stream
            self._bad_msgs += 1
            if self._bad_msgs <= 20:
                print(f"[FEED] Bad message #{self._bad_msgs} ({len(data)} bytes) skipped: {e!r}")
                # Store the drop as FEED_WARNING so the gap is visible in the data, not only in the journal.
                self._enqueue(
                    {
                        "type": "FEED_WARNING",
                        "ts": time.time(),
                        "message": f"dropped Angel packet #{self._bad_msgs} ({len(data)} bytes): {e!r}"[:500],
                    }
                )

    def _on_message(self, p):
        ts = time.time()
        # Pre-open packets still carry the previous day's cumulative volume, and the never-decreasing
        # cum_vol rule below would lock that stale value in. Drop everything outside market hours.
        if not (self._open_ts <= ts <= self._close_ts):
            return
        key = f"{EXCH_NAME.get(p.get('exchange_type'))}:{p.get('token')}"
        info = self.token_to_info.get(key)
        if info is None:
            if config.DEBUG_RAW_TICKS > 0 and "UNMAPPED" not in self._raw_seen:
                self._raw_seen.add("UNMAPPED")
                print(f"[RAW UNMAPPED] {p}")
            return
        if config.DEBUG_RAW_TICKS > 0 and info["segment"] not in self._raw_seen:
            self._raw_seen.add(info["segment"])
            print(f"[RAW {info['segment']}] {p}")

        is_idx = info["segment"] == "INDEX"
        px = lambda k: float(p.get(k) or 0) / PRICE_DIV
        buy, sell = p.get("best_5_buy_data"), p.get("best_5_sell_data")
        bid = float(buy[0].get("price") or 0) / PRICE_DIV if buy else None  # None: no book in this packet
        ask = float(sell[0].get("price") or 0) / PRICE_DIV if sell else None
        new = {
            "ltp": px("last_traded_price"),
            "cum_vol": 0 if is_idx else int(p.get("volume_trade_for_the_day") or 0),
            "atp": 0.0 if is_idx else px("average_traded_price"),
            "best_bid": 0.0 if is_idx else bid,
            "best_ask": 0.0 if is_idx else ask,
            "oi": int(p.get("open_interest") or 0) if info["segment"] == "FUT" else 0,
            "prev_close": px("closed_price"),
            "day_high": px("high_price_of_the_day"),
            "day_low": px("low_price_of_the_day"),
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

    def _close_ws(self):
        ws, t = self._ws, self._ws_thread
        self._ws, self._ws_thread = None, None
        if ws is not None:
            try:
                ws.close_connection()
            except Exception as e:
                print(f"[FEED] Close error: {e}")
        if t is not None:
            t.join(timeout=5)

    def _connect_with_backoff(self, on_ready=None):
        """Open and subscribe with BACKOFF_SEC delays; False when stopped or out of attempts."""
        attempt = 0
        while not self._stop.is_set() and attempt < config.MAX_CONNECT_ATTEMPTS:
            try:
                # Repeated failures often mean an expired session; log in again before the 3rd and 7th try.
                if attempt in (2, 6):
                    print("[FEED] Refreshing Angel One session")
                    self.client = get_authenticated_client()
                self._open(on_ready)
                return True
            except AuthRejected as e:
                # Refused credentials do not get better with more attempts; stop for the day.
                self.auth_rejected = True
                self.fatal_error = f"Angel One login refused: {e}"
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
        """Every 5 s: send the heartbeat and, in market hours, reconnect a dead or silent feed.

        This thread is the only caller of reconnect().
        """
        last_ping = time.time()
        while not self._stop.wait(5):
            now = time.time()
            if now - last_ping >= HEARTBEAT_SEC:
                last_ping = now
                try:
                    self._ws.wsapp.send("ping")
                except Exception:
                    pass  # a dead socket is caught by the check below
            if not (self._open_ts <= now < self._close_ts):
                continue
            ref = max(self.last_tick_ts, self._connected_at, self._open_ts)
            dead = self._ws_thread is None or not self._ws_thread.is_alive() or not self._opened.is_set()
            if dead or (now - ref) > config.ZOMBIE_TIMEOUT_SEC:
                print(f"[FEED] {'Socket down' if dead else 'Zombie feed'}; reconnecting")
                self.reconnect()

    def start(self):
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
            self.fatal_error = self.fatal_error or "Angel reconnect attempts exhausted"
            self._stop.set()

    def stop(self):
        self._stop.set()
        if self._watchdog.is_alive():
            self._watchdog.join(timeout=10)
        self._close_ws()


# --- Full-Depth Feed ---


class FullDepthAngelFeed(LiveFeed):
    """LiveFeed that also attaches each SNAP_QUOTE five-level book to its TICK event as `_depth`."""

    def _on_message(self, p):
        ts = time.time()
        # Same market-hours filter as LiveFeed._on_message (pre-open volume trap).
        if not (self._open_ts <= ts <= self._close_ts):
            return
        key = f"{EXCH_NAME.get(p.get('exchange_type'))}:{p.get('token')}"
        info = self.token_to_info.get(key)
        if info is None:
            return
        is_idx = info["segment"] == "INDEX"
        px = lambda k: float(p.get(k) or 0) / PRICE_DIV
        bids = list(p.get("best_5_buy_data") or [])
        asks = list(p.get("best_5_sell_data") or [])
        bid1 = float(bids[0].get("price") or 0) / PRICE_DIV if bids else 0
        ask1 = float(asks[0].get("price") or 0) / PRICE_DIV if asks else 0
        new = {
            "ltp": px("last_traded_price"),
            "cum_vol": 0 if is_idx else int(p.get("volume_trade_for_the_day") or 0),
            "atp": 0.0 if is_idx else px("average_traded_price"),
            "best_bid": 0.0 if is_idx else (bid1 if bids else None),
            "best_ask": 0.0 if is_idx else (ask1 if asks else None),
            "oi": int(p.get("open_interest") or 0) if info["segment"] == "FUT" else 0,
            "prev_close": px("closed_price"),
            "day_high": px("high_price_of_the_day"),
            "day_low": px("low_price_of_the_day"),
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
            # Circuit limits come only in SNAP_QUOTE, in paise; an absent value stays None.
            event["last_traded_qty"] = p.get("last_traded_quantity")
            band = lambda k: None if p.get(k) is None else float(p.get(k)) / PRICE_DIV
            event["upper_circuit"] = band("upper_circuit_limit")
            event["lower_circuit"] = band("lower_circuit_limit")
        if not is_idx and (bids or asks):
            # The exchange timestamp normally arrives in epoch milliseconds; store seconds.
            ets = p.get("exchange_timestamp")
            if ets and ets > 10_000_000_000:
                ets = ets / 1000.0
            # Book prices are in paise as well; make_depth divides them by PRICE_DIV.
            event["_depth"] = make_depth(
                receive_ts=ts,
                exchange_ts=ets,
                segment=info["segment"],
                symbol=info["symbol"],
                token=info["token"],
                sequence_number=p.get("sequence_number"),
                bids=bids,
                asks=asks,
                total_buy_qty=p.get("total_buy_quantity"),
                total_sell_qty=p.get("total_sell_quantity"),
                price_divisor=PRICE_DIV,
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
    symbols = load_nifty200_symbols()
    token_to_info, _ = load_symbol_maps(client, symbols)
    segs = [x["segment"] for x in token_to_info.values()]
    print(f"Angel login OK | CASH {segs.count('CASH')} FUT {segs.count('FUT')} INDEX {segs.count('INDEX')}")
    rec = Path(os.getenv("RECORDINGS_DIR", BASE / "full_depth_data" / "angel" / "recordings"))
    path = rec / f"angel_full_{now():%Y-%m-%d}.db"
    writer = FullDepthWriter(
        path, "ANGEL", int(os.getenv("DEPTH_FLUSH_ROWS", "1000")), float(os.getenv("DEPTH_FLUSH_SEC", "2"))
    )
    q = queue.Queue(maxsize=config.QUEUE_MAX)
    stop = {"flag": False}
    feed = FullDepthAngelFeed(client, token_to_info, q)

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
        writer.add_feed_event("CONNECT", time.time(), message="Angel started")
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

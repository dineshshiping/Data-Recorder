#!/usr/bin/env python3
"""Angel One market-data recorder for Nifty 200 cash, stock futures and the Nifty 50 index.

Logs in with SmartAPI (client code, PIN, TOTP) using the ANGEL_* keys in .env and records every
SmartWebSocketV2 packet: SNAP_QUOTE (tick plus five-level depth, prices in paise) for stocks and futures,
QUOTE for the index. data_server.FullDepthWriter stores one SQLite session per day in
full_depth_data/angel/recordings (or RECORDINGS_DIR). Started by the systemd recorder timer on weekdays,
or `python angel_recorder.py`. Only the Angel-specific parts live here; recorder_common.py holds the
shared safety rules and the run loop. The socket verifies TLS and SDK logs carry no secrets.
"""

from __future__ import annotations

import datetime as dt
import functools
import logging
import math
import ssl
import struct
import threading
import time

import certifi
import logzero
import requests
import websocket
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

from data_server import make_depth
from recorder_common import (
    BASE,
    UA,
    BrokerFeed,
    config,
    generate_safe_totp,
    instrument_rows,
    load_nifty200_symbols,
    load_symbol_maps,
    login,
    read_credentials,
    refusal,
    run_recorder,
)

# --- SDK Log Suppression ---


def silence_sdk_logs():
    """Keep SmartAPI logging out of files and journald.

    On errors the SDK logs request parameters (PIN, TOTP) and the API-key header, and each SDK
    constructor attaches a dated log file again. Detaching the file and keeping only CRITICAL on
    stderr keeps credentials out of both. Call it again after every SDK constructor.
    """
    logzero.logfile(None)
    logzero.loglevel(logging.CRITICAL)


silence_sdk_logs()  # at import, before any SmartAPI object is created


# --- Authentication ---

KEYS = ("ANGEL_API_KEY", "ANGEL_CLIENT_CODE", "ANGEL_PIN", "ANGEL_TOTP_SECRET")


def _login_once(env: dict):
    """One SmartAPI login; LoginRejected when Angel refuses the credentials."""
    client = SmartConnect(api_key=env["ANGEL_API_KEY"])
    silence_sdk_logs()  # detach the log file the constructor attached, before any request
    resp = client.generateSession(
        env["ANGEL_CLIENT_CODE"], env["ANGEL_PIN"], generate_safe_totp(env["ANGEL_TOTP_SECRET"])
    )
    data = resp.get("data") if isinstance(resp, dict) else None
    if not (
        isinstance(resp, dict) and resp.get("status") and isinstance(data, dict) and data.get("jwtToken")
    ):
        # Only the message and error code go into the error text; the response can hold tokens.
        err = (resp.get("message"), resp.get("errorcode")) if isinstance(resp, dict) else resp
        raise refusal(f"generateSession failed: {err}", err)
    if not client.getfeedToken():
        raise RuntimeError("generateSession returned no feed token")
    return client


def get_authenticated_client():
    """A SmartConnect client with a JWT and feed token; at most two attempts, so a wrong PIN cannot lock it."""
    env = read_credentials(KEYS)
    return login("Angel One", env, lambda: _login_once(env))


# --- Symbols ---

ANGEL_SCRIP_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
INDEX_SYMBOL = "NIFTY 50"
INDEX_TOKEN = "99926000"  # Nifty 50 index token on Angel One (exchange NSE, instrument type AMXIDX)
SCRIP_CACHE = BASE / "data" / "angel_scrip.db"


def _fetch_scrips() -> list[dict]:
    """Rows of the public Angel One scrip master, a JSON list of about 40 MB."""
    r = requests.get(ANGEL_SCRIP_URL, headers=UA, timeout=120)  # the scrip cache limits this to once a day
    r.raise_for_status()
    rows = r.json()
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Angel One scrip master is empty or malformed")
    return rows


def _expiry(row) -> dt.date | None:
    """Contract expiry from the DDMONYYYY field of the scrip master (for example 30SEP2025), or None."""
    try:
        return dt.datetime.strptime(row.get("expiry", ""), "%d%b%Y").date()
    except ValueError:
        return None


def _fetch_rows(symbols, today: dt.date) -> list[tuple]:
    """(token, segment, symbol, expiry) rows: the index, NSE cash and one stock future per symbol."""
    want = set(symbols)
    scrips = _fetch_scrips()
    cash = {
        r["name"]: r["token"]
        for r in scrips
        if r.get("exch_seg") == "NSE" and r.get("name") in want and r.get("symbol") == f"{r.get('name')}-EQ"
    }

    def futures():
        by_sym: dict = {}
        for r in scrips:
            if r.get("exch_seg") == "NFO" and r.get("instrumenttype") == "FUTSTK" and r.get("name") in want:
                exp = _expiry(r)
                if exp and r.get("token"):
                    by_sym.setdefault(r["name"], []).append((exp, r["token"]))
        return by_sym

    return instrument_rows(symbols, INDEX_TOKEN, INDEX_SYMBOL, cash, futures, today, "NSE -EQ")


def symbol_maps(client):
    """(token_to_info, symbol_to_tokens) for today. `client` is unused: the Angel scrip master is public."""
    return load_symbol_maps(SCRIP_CACHE, lambda today: _fetch_rows(load_nifty200_symbols(), today))


# --- Feed ---

EXCH_TYPE = {"nse_cm": SmartWebSocketV2.NSE_CM, "nse_fo": SmartWebSocketV2.NSE_FO}
EXCH_NAME = {v: k for k, v in EXCH_TYPE.items()}
# Subscription mode per segment. SNAP_QUOTE has LTP, volume, ATP, OHLC, close, OI and best-5 depth;
# the index needs only QUOTE.
MODES = {
    "CASH": SmartWebSocketV2.SNAP_QUOTE,
    "FUT": SmartWebSocketV2.SNAP_QUOTE,
    "INDEX": SmartWebSocketV2.QUOTE,
}
PRICE_DIV = 100.0  # Angel One sends NSE prices in paise; divide by this for rupees
HEARTBEAT_SEC = 25  # the server wants a text "ping" at least every 30 s, and the SDK sends none
OPEN_TIMEOUT_SEC = 30  # limit for connecting and sending every subscription


def _parse(ws, data):
    """Decode one binary packet with the SDK parser, plus a fallback for the 51-byte index frame."""
    try:
        return ws._parse_binary_data(data)
    except struct.error:
        # The SDK parser fails on the short 51-byte QUOTE frame sent for the Nifty index. Only that
        # frame, for that token, is decoded here as LTP only; any other short packet still raises.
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


class FullDepthAngelFeed(BrokerFeed):
    """SmartWebSocketV2 feed: TICK events with each five-level SNAP_QUOTE book attached as `_depth`.

    Each socket runs on its own thread with SDK retries disabled; the watchdog in BrokerFeed sends
    the text heartbeat and does every reconnect.
    """

    BROKER = "Angel"

    def __init__(self, client, token_to_info, tick_queue):
        super().__init__(client, token_to_info, tick_queue)
        self._ws = None
        self._ws_thread = None
        self._on_ready = None
        self._opened = threading.Event()
        self._last_ping = time.time()

    def _login(self):
        return get_authenticated_client()

    def _before_start(self):
        self._last_ping = time.time()  # the heartbeat clock starts with the feed

    def _connect(self, on_ready=None):
        self._open(on_ready)

    def _open(self, on_ready=None):
        """Start a socket thread and wait until _handle_open has subscribed every token."""
        c = self.client
        ws = SmartWebSocketV2(
            f"Bearer {c.access_token}", c.api_key, c.userId, c.getfeedToken(), max_retry_attempt=0
        )
        silence_sdk_logs()  # the WebSocket constructor attaches an INFO log file again
        ws.input_request_dict = {}  # the SDK shares this dict at class level; give each socket its own
        # These callbacks replace the SDK's own, so the SDK never reconnects by itself and errors are
        # handled per packet here.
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

        The SDK passes ``cert_reqs=CERT_NONE``, which would hand the JWT, API key, client code and
        feed token to anyone intercepting the connection. This verifies the certificate chain
        against certifi and checks the hostname.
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
        """Subscribe all tokens in batches; runs on the socket thread before any tick can arrive."""
        if ws is not self._ws:
            return  # late open of a replaced socket: no events and no subscriptions
        try:
            if self._on_ready:
                self._on_ready()  # queue RECONNECT before the first subscription goes out
            items = list(self.token_to_info.values())
            for i in range(0, len(items), config.BATCH_SIZE):
                by_mode: dict = {}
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
                return  # replaced while subscribing; the replacement socket reports its own open
            self._connected_at = time.time()
            self._opened.set()
            print(f"[FEED] Connected, subscribed {len(items)} tokens")
        except Exception as e:
            print(f"[FEED] Subscribe failed: {e!r}")
            # RECONNECT is already queued; close the pair with DISCONNECT before the next attempt.
            if self._on_ready:
                self._mark_down(time.time())

    def _on_data(self, ws, data, dtype):
        # Opcode 2 is a binary frame. Text frames ("pong") and frames from a replaced socket are ignored.
        if dtype != 2 or ws is not self._ws:
            return
        self.handle_packet(lambda: self._on_message(_parse(ws, data)), detail=f" ({len(data)} bytes)")

    def _on_message(self, p):
        """Turn one parsed SNAP_QUOTE or QUOTE packet into a TICK event."""
        ts = time.time()
        if not self.in_market(ts):
            return
        key = f"{EXCH_NAME.get(p.get('exchange_type'))}:{p.get('token')}"
        info = self.token_to_info.get(key)
        if info is None:
            return
        is_idx = info["segment"] == "INDEX"

        def px(k):
            return float(p.get(k) or 0) / PRICE_DIV

        bids = list(p.get("best_5_buy_data") or [])
        asks = list(p.get("best_5_sell_data") or [])

        def best(side, other):
            """Best price of `side`; with a book in the packet an empty side is 0, as in the stored depth."""
            if is_idx:
                return 0.0
            if side:
                return float(side[0].get("price") or 0) / PRICE_DIV
            return 0.0 if other else None  # no book at all: None carries the previous quote

        new = {
            "ltp": px("last_traded_price"),
            "cum_vol": 0 if is_idx else int(p.get("volume_trade_for_the_day") or 0),
            "atp": 0.0 if is_idx else px("average_traded_price"),
            "best_bid": best(bids, asks),
            "best_ask": best(asks, bids),
            "oi": int(p.get("open_interest") or 0) if info["segment"] == "FUT" else 0,
            "prev_close": px("closed_price"),
            "day_high": px("high_price_of_the_day"),
            "day_low": px("low_price_of_the_day"),
        }
        extras = None
        build_depth = None
        if not is_idx:
            # Circuit limits come only in SNAP_QUOTE, in paise; an absent or unreadable limit stays None,
            # so a bad band never drops the tick and its book.
            def band(k):
                value = p.get(k)
                if value is None or value == "" or isinstance(value, bool):
                    return None
                try:
                    number = float(value) / PRICE_DIV
                except (TypeError, ValueError):
                    return None
                return number if math.isfinite(number) else None

            extras = {
                "last_traded_qty": p.get("last_traded_quantity"),
                "upper_circuit": band("upper_circuit_limit"),
                "lower_circuit": band("lower_circuit_limit"),
            }
            if bids or asks:
                build_depth = functools.partial(self._book, p, info, ts, bids, asks)
        self.emit_tick(key, info, ts, new, extras, build_depth)

    @staticmethod
    def _book(p, info, ts, bids, asks):
        """The five-level book of a SNAP_QUOTE packet; prices in paise, divided by PRICE_DIV in make_depth."""
        # exchange_timestamp usually arrives in epoch milliseconds; store it in seconds.
        ets = p.get("exchange_timestamp")
        if ets and ets > 10_000_000_000:
            ets = ets / 1000.0
        return make_depth(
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

    def _heartbeat(self, current):
        if current - self._last_ping >= HEARTBEAT_SEC:
            self._last_ping = current
            try:
                self._ws.wsapp.send("ping")
            except Exception:
                pass  # a missing or dead socket is caught by _is_dead()

    def _is_dead(self):
        return self._ws_thread is None or not self._ws_thread.is_alive() or not self._opened.is_set()

    def _close_ws(self):
        """Close the current socket, if any, forget it and wait up to 5 s for its thread."""
        ws, t = self._ws, self._ws_thread
        self._ws, self._ws_thread = None, None
        if ws is not None:
            try:
                ws.close_connection()
            except Exception as e:
                print(f"[FEED] Close error: {e}")
        if t is not None:
            t.join(timeout=5)


# --- Recorder ---


def main():
    run_recorder("Angel", "ANGEL", get_authenticated_client, symbol_maps, FullDepthAngelFeed)


if __name__ == "__main__":
    main()

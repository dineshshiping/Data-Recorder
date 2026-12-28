#!/usr/bin/env python3
"""Kotak Neo market-data recorder for Nifty 200 cash, stock futures and the Nifty 50 index.

Logs in with the Neo SDK (TOTP, then MPIN) using the KOTAK_* keys in .env and records every
WebSocket packet: ticks with five-level depth for stocks and futures, plain ticks for the index.
data_server.FullDepthWriter stores one SQLite session per day in full_depth_data/kotak/recordings
(or RECORDINGS_DIR). Started by the systemd recorder timer on weekdays, or `python kotak_recorder.py`.
Only the Kotak-specific parts live here; recorder_common.py holds the shared safety rules and the
run loop. Recorder only, with no order code.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import functools
import os
import threading
import time

import requests

# The Neo SDK writes a daily log file under ./logs unless this is false, and it reads the setting at
# import time. Its warnings, which the SDK already censors, still reach stderr and journald.
os.environ.setdefault("NEO_LOG_FILE_ENABLED", "false")
from neo_api_client import NeoAPI  # noqa: E402
from neo_api_client.websocket.feed import WsToken  # noqa: E402

from data_server import make_depth  # noqa: E402
from recorder_common import (  # noqa: E402
    BASE,
    IST,
    UA,
    BrokerFeed,
    config,
    generate_safe_totp,
    instrument_rows,
    load_nifty200_symbols,
    load_symbol_maps,
    login,
    read_csv,
    read_credentials,
    refusal,
    run_recorder,
)

# --- Authentication ---

KEYS = ("KOTAK_CONSUMER_KEY", "KOTAK_MOBILE_NUMBER", "KOTAK_UCC", "KOTAK_MPIN", "KOTAK_TOTP_SECRET")


def _load_env() -> dict:
    """Login keys from .env; ValueError if one is empty or the mobile number lacks +91."""
    env = read_credentials(KEYS)
    if not env["KOTAK_MOBILE_NUMBER"].startswith("+91"):
        raise ValueError("KOTAK_MOBILE_NUMBER must start with +91")
    return env


def _ok(resp) -> bool:
    """True when a Neo login response holds a session token in `data.token`."""
    return isinstance(resp, dict) and isinstance(resp.get("data"), dict) and bool(resp["data"].get("token"))


def _err(resp):
    """Error text of a Neo response, which uses several key spellings for it."""
    return (resp.get("error") or resp.get("Error") or resp.get("message")) if isinstance(resp, dict) else resp


def _login_once(env: dict):
    """One TOTP-then-MPIN login; LoginRejected when Neo refuses the credentials."""
    client = NeoAPI(consumer_key=env["KOTAK_CONSUMER_KEY"], environment="prod")
    resp = client.totp_login(
        mobile_number=env["KOTAK_MOBILE_NUMBER"],
        ucc=env["KOTAK_UCC"],
        totp=generate_safe_totp(env["KOTAK_TOTP_SECRET"]),
    )
    if not _ok(resp):
        raise refusal(f"totp_login failed: {_err(resp)}", _err(resp))
    resp = client.totp_validate(mpin=env["KOTAK_MPIN"])
    if not _ok(resp):
        raise refusal(f"totp_validate failed: {_err(resp)}", _err(resp))
    return client


def get_authenticated_client():
    """An authenticated NeoAPI client; at most two attempts, so a wrong MPIN cannot lock the account."""
    env = _load_env()
    return login("Kotak Neo", env, lambda: _login_once(env))


# --- Symbols ---

INDEX_SYMBOL = "NIFTY 50"
INDEX_TOKEN = "Nifty 50"  # Neo subscribes indices by name rather than by numeric token
# Seconds from the Unix epoch to 1980-01-01 00:00 IST, the epoch of NSE F&O expiry timestamps.
FO_EPOCH_OFFSET = 315513000
SCRIP_CACHE = BASE / "data" / "kotak_scrip.db"


def _fetch_segment(client, segment: str) -> list[dict]:
    """Rows of one Neo scrip-master CSV. The SDK returns the CSV URL, or an error object on failure."""
    url = client.scrip_master(exchange_segment=segment)
    if not isinstance(url, str):
        raise RuntimeError(f"scrip_master({segment}) failed: {url}")
    r = requests.get(url, headers=UA, timeout=60)
    r.raise_for_status()
    rows = read_csv(r.content.decode("utf-8-sig", "replace"))
    if not rows:
        raise RuntimeError(f"scrip_master({segment}) CSV is empty")
    return rows


def _expiry(row) -> dt.date | None:
    """Contract expiry date or None; timestamps in the NSE 1980 epoch are converted to Unix time.

    A malformed value (blank, "N/A", out of range) gives None, so one bad row cannot drop every future.
    """
    try:
        raw = row.get("lExpiryDate") or row.get("pExpiryDate") or 0
        if isinstance(raw, bool):
            return None  # True would read as 1 and become 1980-01-01
        ts = int(float(raw))
        # Read as Unix time, a 1980-epoch value lands about ten years in the past. No listed contract
        # expired more than a year ago, so such a value gets FO_EPOCH_OFFSET added.
        if 0 < ts < time.time() - 365 * 86400:
            ts += FO_EPOCH_OFFSET
        return dt.datetime.fromtimestamp(ts, IST).date() if ts > 0 else None
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _fetch_rows(client, symbols, today: dt.date) -> list[tuple]:
    """(token, segment, symbol, expiry) rows: the index, NSE cash and one stock future per symbol."""
    want = set(symbols)
    cash = {
        r["pSymbolName"]: r["pSymbol"]
        for r in _fetch_segment(client, "nse_cm")
        if r.get("pGroup") == "EQ" and r.get("pSymbolName") in want and r.get("pSymbol")
    }

    def futures():
        by_sym: dict = {}
        for r in _fetch_segment(client, "nse_fo"):
            if r.get("pInstType") == "FUTSTK" and r.get("pSymbolName") in want and r.get("pSymbol"):
                exp = _expiry(r)
                if exp:
                    by_sym.setdefault(r["pSymbolName"], []).append((exp, r["pSymbol"]))
        return by_sym

    return instrument_rows(symbols, INDEX_TOKEN, INDEX_SYMBOL, cash, futures, today, "nse_cm EQ")


def symbol_maps(client):
    """(token_to_info, symbol_to_tokens) for today, from the scrip cache or the Neo scrip masters."""
    return load_symbol_maps(SCRIP_CACHE, lambda today: _fetch_rows(client, load_nifty200_symbols(), today))


# --- Feed ---


class FullDepthKotakFeed(BrokerFeed):
    """Neo WebSocket feed: TICK events with each five-level book attached as `_depth`.

    The SDK runs on a private asyncio loop thread with its own reconnect disabled; the watchdog in
    BrokerFeed does every reconnect.
    """

    BROKER = "Kotak"

    def __init__(self, client, token_to_info, tick_queue):
        super().__init__(client, token_to_info, tick_queue)
        # Index packets can name the index instead of the subscribed token; _resolve() maps them back.
        self._alias = {}
        for key, info in token_to_info.items():
            if info["segment"] == "INDEX":
                self._alias[info["token"].lower()] = key
                self._alias[info["symbol"].lower()] = key
        self._raw_seen: set = set()
        self._ws = None
        self._pump_task = None
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._loop.run_forever, name="feed-loop", daemon=True)

    def _login(self):
        return get_authenticated_client()

    def _run(self, coro, timeout=90):
        """Run `coro` on the feed loop thread and wait at most 90 s; cancel it on timeout or error.

        Each subscribe call can wait up to the SDK's 5 s ack timeout, and the full Nifty 200 cash,
        futures and index set takes about 15 calls. 90 s covers slow acks and stays well inside
        systemd's TimeoutStopSec.
        """
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return fut.result(min(timeout, 90))
        except BaseException:
            fut.cancel()
            raise

    def _before_start(self):
        self._loop_thread.start()

    def _connect(self, on_ready=None):
        self._run(self._open(on_ready))

    async def _open(self, on_ready=None):
        """Connect and subscribe in batches: depth for cash and futures (unless KOTAK_FUT_DEPTH=0), index ticks."""
        ws = self.client.create_websocket(max_reconnect_attempts=0)  # the watchdog does reconnects
        ws.on_error = lambda e: print(f"[FEED] WebSocket error: {e}")
        await ws.connect()
        self._ws = ws
        if on_ready:
            on_ready()  # queue RECONNECT before this connection's first tick
        self._pump_task = self._loop.create_task(self._pump(ws))
        try:
            items = list(self.token_to_info.values())
            fut_depth = os.getenv("KOTAK_FUT_DEPTH", "1") == "1"
            for i in range(0, len(items), config.BATCH_SIZE):
                batch = items[i : i + config.BATCH_SIZE]
                cash = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "CASH"]
                fut = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "FUT"]
                idx = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "INDEX"]
                if cash:
                    await ws.subscribe_depth(cash)
                if fut:
                    await (ws.subscribe_depth(fut) if fut_depth else ws.subscribe_scrips(fut))
                if idx:
                    await ws.subscribe_index(idx)
                await asyncio.sleep(config.BATCH_DELAY_SEC)
        except BaseException:
            # RECONNECT is already queued; close the pair with DISCONNECT before the next attempt.
            if on_ready:
                self._mark_down(time.time())
            raise
        self._connected_at = time.time()
        print(f"[FEED] Connected, subscribed {ws.subscription_count} tokens (Kotak full-depth)")

    async def _pump(self, ws):
        """Hand every SDK message to _on_message until the socket closes."""
        try:
            async for msg in ws:
                self.handle_packet(lambda: self._on_message(msg))
        except Exception as e:
            if not self._stop.is_set():
                print(f"[FEED] Stream ended: {e}")

    def _resolve(self, m):
        """token_to_info key for a message, with the index aliases as fallback; None if unmapped."""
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
        """Turn one SFeedScrip or SFeedIndex message into a TICK event."""
        ts = time.time()
        if not self.in_market(ts) or m.type not in ("scrip", "index"):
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
            # With a book in the packet, an empty side has no best price (0), as in the stored depth.
            # A packet without any book leaves both as None, so the previous quote is carried.
            "best_bid": 0.0 if is_idx else (float(bids[0].price or 0) if bids else (0.0 if asks else None)),
            "best_ask": 0.0 if is_idx else (float(asks[0].price or 0) if asks else (0.0 if bids else None)),
            "oi": int(m.open_interest or 0) if info["segment"] == "FUT" else 0,
            "prev_close": float(m.close_price or 0),
            "day_high": float(m.high_price or 0),
            "day_low": float(m.low_price or 0),
        }
        extras = None
        build_depth = None
        if not is_idx:
            extras = {
                "last_traded_qty": getattr(m, "last_trade_qty", None),
                "upper_circuit": getattr(m, "upper_circuit_limit", None),
                "lower_circuit": getattr(m, "lower_circuit_limit", None),
            }
            if bids or asks:
                build_depth = functools.partial(self._book, m, info, ts, bids, asks)
        self.emit_tick(key, info, ts, new, extras, build_depth)

    @staticmethod
    def _book(m, info, ts, bids, asks):
        """The five-level book of a message. Neo has no sequence number; last_update_time is the exchange time."""
        return make_depth(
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

    @staticmethod
    async def _close(ws, pump_task):
        """Cancel the pump task and close the socket; runs on the feed loop thread."""
        if pump_task:
            pump_task.cancel()
        await ws.close()

    def _close_ws(self):
        """Close the current socket, if any, and forget it."""
        ws, task = self._ws, self._pump_task
        self._ws, self._pump_task = None, None
        if ws is not None:
            try:
                self._run(self._close(ws, task), timeout=10)
            except Exception as e:
                print(f"[FEED] Close error: {e}")

    def _is_dead(self):
        return self._ws is None or not self._ws.is_connected

    def _shutdown(self):
        if self._loop_thread.is_alive():
            self._close_ws()
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join(timeout=5)


# --- Recorder ---


def main():
    run_recorder("Kotak", "KOTAK", get_authenticated_client, symbol_maps, FullDepthKotakFeed)


if __name__ == "__main__":
    main()

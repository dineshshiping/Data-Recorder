#!/usr/bin/env python3
"""Storage, one-minute summaries, export and read-only API shared by the full-depth recorders.

Each trading session is one SQLite file with the tables ticks, depth5, price_bands, depth_summary_1m,
feed_events, summary_publication and session_meta, written in batches by FullDepthWriter and
exported to Zstd Parquet at finalize. The FastAPI app serves it behind a bearer token.
CLI: `python data_server.py finalize|finalize-today|archive ...`; API: `uvicorn data_server:app`.
Raw packets are stored as received; finalize, downloads and archive fail closed on unverified files.
"""

from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import gzip
import hashlib
import hmac
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import tempfile
import threading
import time
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq
from fastapi import Depends, FastAPI, HTTPException, Query, Security
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.background import BackgroundTask
from starlette.middleware.gzip import DEFAULT_EXCLUDED_CONTENT_TYPES

# --- Schema ---

TICK_FIELDS = (
    "id",
    "ts",
    "segment",
    "symbol",
    "ltp",
    "cum_vol",
    "atp",
    "best_bid",
    "best_ask",
    "oi",
    "prev_close",
    "day_high",
    "day_low",
    "last_traded_qty",
)

PRICE_BAND_FIELDS = (
    "event_id",
    "ts",
    "segment",
    "symbol",
    "upper_circuit",
    "lower_circuit",
    "reason",
)

DEPTH_META_FIELDS = (
    "event_id",
    "receive_ts",
    "exchange_ts",
    "segment",
    "symbol",
    "token",
    "sequence_number",
    "levels_received",
    "nonzero_bid_levels",
    "nonzero_ask_levels",
    "total_buy_qty",
    "total_sell_qty",
    "book_valid",
)

DEPTH_LEVEL_FIELDS = tuple(
    f"{side}_{kind}_{level}"
    for side in ("bid", "ask")
    for level in range(1, 6)
    for kind in ("price", "qty", "orders")
)
DEPTH_FIELDS = DEPTH_META_FIELDS + DEPTH_LEVEL_FIELDS

SUMMARY_FIELDS = (
    "minute_ts",
    "segment",
    "symbol",
    "first_event_id",
    "last_event_id",
    "packet_count",
    "depth_packet_count",
    "invalid_book_count",
    "observed_seconds",
    "open",
    "high",
    "low",
    "close",
    "volume_start",
    "volume_end",
    "volume_delta",
    "interval_vwap",
    "atp_close",
    "spread_bps_time_avg",
    "spread_bps_packet_p90",
    "spread_bps_max",
    "bid_value_top5_time_avg",
    "ask_value_top5_time_avg",
    "book_imbalance_time_avg",
    "book_imbalance_close",
    "bid_avg_order_size_time_avg",
    "ask_avg_order_size_time_avg",
    "bid_update_count",
    "ask_update_count",
    "bid_cancel_candidate_count",
    "ask_cancel_candidate_count",
    "estimated_buy_aggressor_volume",
    "estimated_sell_aggressor_volume",
    "bid_refill_candidate_count",
    "ask_refill_candidate_count",
    "liquidity_collapse_count",
    "missing_data_flag",
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ticks(
    id INTEGER PRIMARY KEY,
    ts REAL NOT NULL,
    segment TEXT NOT NULL,
    symbol TEXT NOT NULL,
    ltp REAL NOT NULL,
    cum_vol INTEGER NOT NULL,
    atp REAL NOT NULL,
    best_bid REAL NOT NULL,
    best_ask REAL NOT NULL,
    oi INTEGER NOT NULL,
    prev_close REAL NOT NULL,
    day_high REAL NOT NULL,
    day_low REAL NOT NULL,
    last_traded_qty INTEGER
);
CREATE INDEX IF NOT EXISTS idx_ticks_ts ON ticks(ts);
CREATE INDEX IF NOT EXISTS idx_ticks_sym_ts ON ticks(symbol, ts);

-- Live circuit limits, stored only at the first valid value per symbol and on a real change.
CREATE TABLE IF NOT EXISTS price_bands(
    id INTEGER PRIMARY KEY,
    event_id INTEGER NOT NULL UNIQUE,
    ts REAL NOT NULL,
    segment TEXT NOT NULL,
    symbol TEXT NOT NULL,
    upper_circuit REAL NOT NULL,
    lower_circuit REAL NOT NULL,
    reason TEXT NOT NULL CHECK(reason IN ('session_start','changed')),
    FOREIGN KEY(event_id) REFERENCES ticks(id)
);
CREATE INDEX IF NOT EXISTS idx_price_bands_sym_ts ON price_bands(symbol, ts);

CREATE TABLE IF NOT EXISTS depth5(
    event_id INTEGER PRIMARY KEY,
    receive_ts REAL NOT NULL,
    exchange_ts REAL,
    segment TEXT NOT NULL,
    symbol TEXT NOT NULL,
    token TEXT,
    sequence_number INTEGER,
    levels_received INTEGER NOT NULL,
    nonzero_bid_levels INTEGER NOT NULL,
    nonzero_ask_levels INTEGER NOT NULL,
    total_buy_qty INTEGER,
    total_sell_qty INTEGER,
    book_valid INTEGER NOT NULL,
    bid_price_1 REAL, bid_qty_1 INTEGER, bid_orders_1 INTEGER,
    bid_price_2 REAL, bid_qty_2 INTEGER, bid_orders_2 INTEGER,
    bid_price_3 REAL, bid_qty_3 INTEGER, bid_orders_3 INTEGER,
    bid_price_4 REAL, bid_qty_4 INTEGER, bid_orders_4 INTEGER,
    bid_price_5 REAL, bid_qty_5 INTEGER, bid_orders_5 INTEGER,
    ask_price_1 REAL, ask_qty_1 INTEGER, ask_orders_1 INTEGER,
    ask_price_2 REAL, ask_qty_2 INTEGER, ask_orders_2 INTEGER,
    ask_price_3 REAL, ask_qty_3 INTEGER, ask_orders_3 INTEGER,
    ask_price_4 REAL, ask_qty_4 INTEGER, ask_orders_4 INTEGER,
    ask_price_5 REAL, ask_qty_5 INTEGER, ask_orders_5 INTEGER,
    FOREIGN KEY(event_id) REFERENCES ticks(id)
);
CREATE INDEX IF NOT EXISTS idx_depth_ts ON depth5(receive_ts);
CREATE INDEX IF NOT EXISTS idx_depth_sym_ts ON depth5(symbol, receive_ts);

CREATE TABLE IF NOT EXISTS depth_summary_1m(
    minute_ts INTEGER NOT NULL,
    segment TEXT NOT NULL,
    symbol TEXT NOT NULL,
    first_event_id INTEGER NOT NULL,
    last_event_id INTEGER NOT NULL,
    packet_count INTEGER NOT NULL,
    depth_packet_count INTEGER NOT NULL,
    invalid_book_count INTEGER NOT NULL,
    observed_seconds REAL NOT NULL,
    open REAL, high REAL, low REAL, close REAL,
    volume_start INTEGER, volume_end INTEGER, volume_delta INTEGER,
    interval_vwap REAL, atp_close REAL,
    spread_bps_time_avg REAL, spread_bps_packet_p90 REAL, spread_bps_max REAL,
    bid_value_top5_time_avg REAL, ask_value_top5_time_avg REAL,
    book_imbalance_time_avg REAL, book_imbalance_close REAL,
    bid_avg_order_size_time_avg REAL, ask_avg_order_size_time_avg REAL,
    bid_update_count INTEGER NOT NULL, ask_update_count INTEGER NOT NULL,
    bid_cancel_candidate_count INTEGER NOT NULL, ask_cancel_candidate_count INTEGER NOT NULL,
    estimated_buy_aggressor_volume INTEGER NOT NULL,
    estimated_sell_aggressor_volume INTEGER NOT NULL,
    bid_refill_candidate_count INTEGER NOT NULL,
    ask_refill_candidate_count INTEGER NOT NULL,
    liquidity_collapse_count INTEGER NOT NULL,
    missing_data_flag INTEGER NOT NULL,
    PRIMARY KEY(minute_ts, segment, symbol)
);
CREATE INDEX IF NOT EXISTS idx_summary_symbol_time ON depth_summary_1m(symbol, minute_ts);

CREATE TABLE IF NOT EXISTS feed_events(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    event_type TEXT NOT NULL,
    gap_sec REAL,
    message TEXT
);

CREATE TABLE IF NOT EXISTS summary_publication(
    id INTEGER PRIMARY KEY CHECK(id=1),
    closed_before INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_meta(
    trade_date TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    started_ts REAL,
    ended_ts REAL,
    tick_count INTEGER NOT NULL DEFAULT 0,
    depth_count INTEGER NOT NULL DEFAULT 0,
    summary_count INTEGER NOT NULL DEFAULT 0,
    cash_symbols INTEGER NOT NULL DEFAULT 0,
    fut_symbols INTEGER NOT NULL DEFAULT 0,
    depth_coverage_pct REAL NOT NULL DEFAULT 0,
    finalized INTEGER NOT NULL DEFAULT 0,
    integrity_status TEXT,
    file_sha256 TEXT
);
"""

SCHEMA_VERSION = 2  # sessions below 2 were recorded before last_traded_qty and price_bands existed


# --- Value Parsing ---

MAX_SQLITE_INT = 2**63 - 1
MAX_BAND_PRICE = 1e9  # rupees; no NSE price comes close, so a larger value is corrupt data


def optional_qty(value) -> int | None:
    """Return a per-packet quantity such as LTQ exactly as the broker sent it, or None if unusable.

    None is stored as NULL. A missing value is never filled in from an earlier packet.
    """
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        qty = value if isinstance(value, int) else float(value)
    except (TypeError, ValueError):
        return None
    if isinstance(qty, float):
        if not math.isfinite(qty) or not qty.is_integer():
            return None
        qty = int(qty)
    # A value outside the 64-bit range would fail the batched insert and stall every later flush.
    return qty if 0 <= qty <= MAX_SQLITE_INT else None


MAX_RECEIVE_TS = 10_000_000_000  # time.time() seconds in year 2286; larger values are a corrupt clock
OPTIONAL_TICK_PRICES = ("atp", "best_bid", "best_ask", "prev_close", "day_high", "day_low")


def tick_number(value, kind):
    """Return `value` as a finite float (kind=float) or a 64-bit int (kind=int); None if unstorable."""
    if isinstance(value, bool):
        return None
    try:
        if kind is int and isinstance(value, int):
            number = value
        else:
            number = float(value)
            if not math.isfinite(number):
                return None
            if kind is int:
                number = int(number)
    except (TypeError, ValueError, OverflowError):
        return None
    if kind is int and not -MAX_SQLITE_INT - 1 <= number <= MAX_SQLITE_INT:
        return None
    return number


def sqlite_safe(values: Iterable[Any]) -> bool:
    """True when SQLite can store every number: finite floats and 64-bit integers.

    One unstorable value would fail the whole batched insert and block every later flush.
    """
    for value in values:
        if isinstance(value, bool):
            continue
        if isinstance(value, int) and not -MAX_SQLITE_INT - 1 <= value <= MAX_SQLITE_INT:
            return False
        if isinstance(value, float) and not math.isfinite(value):
            return False
    return True


def band_paise(value) -> int | None:
    """Return a circuit price as integer paise, or None when the packet carried no usable band.

    Zero, negative and malformed values mean the broker did not send a band. Integer paise
    compare exactly, without float rounding noise.
    """
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(price) or not 0 < price < MAX_BAND_PRICE:
        return None
    paise = int(round(price * 100))
    return paise if paise > 0 else None  # a positive price under half a paisa is not a usable band


# --- Depth Normalisation ---

ZERO_LEVEL = {"price": 0.0, "qty": 0, "orders": 0}


def _value(item: Any, *names: str, default=0):
    """Return the first key or attribute in `names` that `item` has; brokers name fields differently."""
    for name in names:
        if isinstance(item, dict) and name in item:
            return item.get(name)
        if hasattr(item, name):
            return getattr(item, name)
    return default


def normalize_levels(items: Iterable[Any] | None, price_divisor: float = 1.0) -> list[dict]:
    """Return exactly five book levels, padding missing ones with zero levels.

    Prices are divided by `price_divisor`, which is 100 for feeds that quote in paise.
    """
    out = []
    for item in list(items or [])[:5]:
        price = tick_number(_value(item, "price", default=0) or 0, float)
        qty = tick_number(_value(item, "quantity", "qty", default=0) or 0, int)
        orders = tick_number(_value(item, "orders", "no of orders", "num_of_orders", default=0) or 0, int)
        if price is None or qty is None or orders is None:
            # An unparseable level gets a NaN price. That marks the book invalid, and the writer
            # stores the tick without this depth (plus a FEED_WARNING) instead of failing the packet.
            out.append({"price": float("nan"), "qty": 0, "orders": 0})
            continue
        out.append({"price": price / price_divisor, "qty": qty, "orders": orders})
    while len(out) < 5:
        out.append(dict(ZERO_LEVEL))
    return out


def validate_book(bids: list[dict], asks: list[dict]) -> bool:
    """True when the book can feed summary metrics.

    All values are finite and non-negative, both sides have a price, empty (zero-price) levels carry
    no size and follow the filled ones, each side is sorted away from the touch, and best bid < best ask.
    """
    all_levels = bids + asks
    if any(not math.isfinite(x["price"]) for x in all_levels):
        return False
    if any(x["price"] < 0 or x["qty"] < 0 or x["orders"] < 0 for x in all_levels):
        return False
    if any(x["price"] == 0 and (x["qty"] or x["orders"]) for x in all_levels):
        return False
    for side in (bids, asks):
        filled = [x["price"] > 0 for x in side]
        if any(not a and b for a, b in zip(filled, filled[1:])):
            return False  # an empty level sits before a filled one
    bp = [x["price"] for x in bids if x["price"] > 0]
    ap = [x["price"] for x in asks if x["price"] > 0]
    if not bp or not ap:
        return False
    if any(bp[i] < bp[i + 1] for i in range(len(bp) - 1)):
        return False
    if any(ap[i] > ap[i + 1] for i in range(len(ap) - 1)):
        return False
    if bp and ap and bp[0] >= ap[0]:
        return False
    return True


def make_depth(
    *,
    receive_ts: float,
    exchange_ts: float | None,
    segment: str,
    symbol: str,
    token: str | None,
    sequence_number: int | None,
    bids: Iterable[Any] | None,
    asks: Iterable[Any] | None,
    total_buy_qty: int | float | None = None,
    total_sell_qty: int | float | None = None,
    price_divisor: float = 1.0,
) -> dict:
    """Return the depth dict stored with a tick.

    A book that fails validation (crossed, one-sided, negative values or totals) is stored as well,
    marked `book_valid=0`.
    """
    raw_bids, raw_asks = list(bids or []), list(asks or [])
    b = normalize_levels(raw_bids, price_divisor)
    a = normalize_levels(raw_asks, price_divisor)
    levels = max(min(len(raw_bids), 5), min(len(raw_asks), 5))
    # The totals are optional metadata: an unstorable value becomes NULL instead of raising.
    tbq = tick_number(total_buy_qty, int) if total_buy_qty is not None else None
    tsq = tick_number(total_sell_qty, int) if total_sell_qty is not None else None
    totals_valid = (tbq is None or tbq >= 0) and (tsq is None or tsq >= 0)
    return {
        "receive_ts": float(receive_ts),
        "exchange_ts": tick_number(exchange_ts, float) if exchange_ts else None,
        "segment": segment,
        "symbol": symbol,
        "token": str(token) if token is not None else None,
        "sequence_number": tick_number(sequence_number, int) if sequence_number is not None else None,
        "levels_received": int(levels),
        "nonzero_bid_levels": sum(x["price"] > 0 for x in b),
        "nonzero_ask_levels": sum(x["price"] > 0 for x in a),
        "total_buy_qty": tbq,
        "total_sell_qty": tsq,
        "book_valid": int(totals_valid and validate_book(b, a)),
        "bids": b,
        "asks": a,
    }


def flatten_depth(event_id: int, depth: dict) -> tuple:
    """Return the depth5 row for `depth`, in DEPTH_FIELDS order."""
    vals = [
        event_id,
        depth["receive_ts"],
        depth.get("exchange_ts"),
        depth["segment"],
        depth["symbol"],
        depth.get("token"),
        depth.get("sequence_number"),
        depth["levels_received"],
        depth["nonzero_bid_levels"],
        depth["nonzero_ask_levels"],
        depth.get("total_buy_qty"),
        depth.get("total_sell_qty"),
        depth["book_valid"],
    ]
    for side in ("bids", "asks"):
        for x in depth[side]:
            vals.extend((x["price"], x["qty"], x["orders"]))
    return tuple(vals)


# --- One-Minute Summaries ---

METRICS = ("spread", "bid_value", "ask_value", "imbalance", "bid_order_size", "ask_order_size")


def percentile90(values):
    """Return the nearest-rank 90th percentile of `values`, or None when it is empty."""
    if not values:
        return None
    x = sorted(values)
    return x[min(len(x) - 1, math.ceil(0.9 * len(x)) - 1)]


def book_metrics(depth):
    """Return spread (bps), top-5 bid/ask value, imbalance and mean order sizes; None if invalid."""
    if not depth or not depth.get("book_valid"):
        return None
    bids, asks = depth["bids"], depth["asks"]
    bp, ap = bids[0]["price"], asks[0]["price"]
    mid = (bp + ap) / 2 if bp > 0 and ap > 0 else 0
    spread = (ap - bp) / mid * 10000 if mid else None
    bv = sum(x["price"] * x["qty"] for x in bids)
    av = sum(x["price"] * x["qty"] for x in asks)
    imb = (bv - av) / (bv + av) if bv + av else None
    bq, bo = sum(x["qty"] for x in bids), sum(x["orders"] for x in bids)
    aq, ao = sum(x["qty"] for x in asks), sum(x["orders"] for x in asks)
    return {
        "spread": spread,
        "bid_value": bv,
        "ask_value": av,
        "imbalance": imb,
        "bid_order_size": bq / bo if bo else None,
        "ask_order_size": aq / ao if ao else None,
    }


@dataclass
class Agg:
    """Running totals for one symbol in one minute."""

    minute: int
    first_id: int
    last_id: int
    packets: int = 0
    depth_packets: int = 0
    invalid: int = 0
    observed: float = 0.0
    o: float | None = None
    h: float | None = None
    l: float | None = None
    c: float | None = None
    vol_start: int | None = None
    vol_end: int | None = None
    vol_delta: int = 0
    pv: float = 0.0
    atp: float = 0.0
    weighted: dict = field(default_factory=lambda: {k: 0.0 for k in METRICS})
    weighted_sec: dict = field(default_factory=lambda: {k: 0.0 for k in METRICS})
    spreads: list = field(default_factory=list)
    spread_max: float | None = None
    bid_updates: int = 0
    ask_updates: int = 0
    bid_cancels: int = 0
    ask_cancels: int = 0
    buy_aggr: int = 0
    sell_aggr: int = 0
    bid_refills: int = 0
    ask_refills: int = 0
    collapse: int = 0
    close_imbalance: float | None = None
    had_gap: bool = False


@dataclass
class State:
    """Open minute of one symbol, with the last valid book and quote used for change and aggressor counts."""

    agg: Agg
    last_ts: float
    last_metrics: dict | None = None
    last_depth: dict | None = None
    last_cum: int | None = None
    last_bid: float = 0.0
    last_ask: float = 0.0
    quote_valid: bool = False


class MinuteAggregator:
    """Build one-minute summaries per (segment, symbol) from raw packets.

    Summaries are derived data; ticks and depth5 remain the source of truth. Book metrics are
    weighted by the seconds each valid book was in force. A gap or an invalid book clears the
    baseline, so no quote or book state carries across it.
    """

    def __init__(self):
        self.states: dict[tuple[str, str], State] = {}
        self.baselines: dict[
            tuple[str, str], tuple[int | None, float, float, dict | None, dict | None, bool, bool]
        ] = {}

    def seed(
        self,
        segment: str,
        symbol: str,
        cum_vol: int | None,
        best_bid: float = 0,
        best_ask: float = 0,
        depth: dict | None = None,
    ):
        """Set the state a symbol's next minute starts from; an invalid book seeds no quote or depth."""
        metrics = book_metrics(depth)
        valid = metrics is not None
        self.baselines[(segment, symbol)] = (
            cum_vol,
            best_bid if valid else 0,
            best_ask if valid else 0,
            metrics,
            depth if valid else None,
            valid,
            False,
        )

    @staticmethod
    def _weight(st: State, until: float):
        end = min(until, st.agg.minute + 60)
        sec = max(0.0, end - st.last_ts)
        if sec and st.last_metrics:
            st.agg.observed += sec
            for k, v in st.last_metrics.items():
                if v is not None:
                    st.agg.weighted[k] += v * sec
                    st.agg.weighted_sec[k] += sec
        # The cursor only moves forward, so an out-of-order packet cannot count the same seconds twice.
        st.last_ts = max(st.last_ts, end)

    @staticmethod
    def _changes(old, new, side):
        """Return (changed levels, same-price size decreases, same-price refills) for one side."""
        if not old or not new:
            return 0, 0, 0
        updates = decreases = refills = 0
        for a, b in zip(old[side], new[side]):
            if (a["price"], a["qty"], a["orders"]) != (b["price"], b["qty"], b["orders"]):
                updates += 1
            # Less size at the same price is a cancel or a fill; the feed does not say which.
            if a["price"] == b["price"] and b["qty"] < a["qty"]:
                decreases += 1
            if a["price"] == b["price"] and b["qty"] > a["qty"]:
                refills += 1
        return updates, decreases, refills

    def _new_state(self, key, minute, eid, ts, previous=None):
        if previous:
            aggregate = Agg(minute, eid, eid)
            aggregate.had_gap = previous.agg.had_gap and not previous.quote_valid
            st = State(
                aggregate,
                minute,
                previous.last_metrics,
                previous.last_depth,
                previous.last_cum,
                previous.last_bid,
                previous.last_ask,
                previous.quote_valid,
            )
        else:
            cum, bid, ask, metrics, depth, quote_valid, pending_gap = self.baselines.get(
                key, (None, 0.0, 0.0, None, None, False, False)
            )
            aggregate = Agg(minute, eid, eid)
            aggregate.had_gap = pending_gap
            st = State(
                aggregate,
                minute,
                last_metrics=metrics,
                last_depth=depth,
                last_cum=cum,
                last_bid=bid,
                last_ask=ask,
                quote_valid=quote_valid,
            )
        # A valid baseline book is in force from the minute start until the first packet.
        # A baseline cleared by a gap or an invalid book carries no metrics and adds no time.
        self._weight(st, ts)
        self.states[key] = st
        return st

    def roll(self, before_minute: int) -> list[tuple]:
        """Close every minute before `before_minute`, so each minute closes for all symbols together."""
        out = []
        for key, st in list(self.states.items()):
            if st.agg.minute < before_minute:
                self._weight(st, st.agg.minute + 60)
                out.append(self._finish(key, st))
                del self.states[key]
        return out

    def add(self, eid: int, event: dict) -> list[tuple]:
        """Aggregate one tick (with optional `_depth`) and return the rows of any minute it closes."""
        ts = float(event["ts"])
        minute = int(ts // 60) * 60
        key = (event["segment"], event["symbol"])
        out = []
        st = self.states.get(key)
        if st and minute != st.agg.minute:
            self._weight(st, st.agg.minute + 60)
            out.append(self._finish(key, st))
            st = self._new_state(key, minute, eid, ts, st)
        elif st is None:
            st = self._new_state(key, minute, eid, ts)
        else:
            self._weight(st, ts)
        a = st.agg
        a.last_id = eid
        a.packets += 1
        px = float(event["ltp"])
        a.o = px if a.o is None else a.o
        a.h = px if a.h is None else max(a.h, px)
        a.l = px if a.l is None else min(a.l, px)
        a.c = px
        cum = int(event.get("cum_vol") or 0)
        a.vol_start = cum if a.vol_start is None else a.vol_start
        a.vol_end = cum
        a.atp = float(event.get("atp") or a.atp)
        dv = max(0, cum - st.last_cum) if st.last_cum is not None else 0
        a.vol_delta += dv
        a.pv += px * dv
        if dv and st.quote_valid and st.last_ask and px >= st.last_ask:
            a.buy_aggr += dv
        elif dv and st.quote_valid and st.last_bid and px <= st.last_bid:
            a.sell_aggr += dv
        depth = event.get("_depth")
        invalid_depth = bool(depth is not None and not depth["book_valid"])
        if depth:
            a.depth_packets += 1
            a.invalid += int(invalid_depth)
            metrics = book_metrics(depth)
            if metrics is None:
                # The raw packet is stored anyway, but an invalid or crossed book never feeds
                # time weighting, update counts or aggressor inference.
                st.last_metrics = None
                st.last_depth = None
                st.quote_valid = False
            else:
                if metrics["spread"] is not None:
                    a.spreads.append(metrics["spread"])
                    a.spread_max = (
                        metrics["spread"] if a.spread_max is None else max(a.spread_max, metrics["spread"])
                    )
                bu, bc, br = self._changes(st.last_depth, depth, "bids")
                au, ac, ar = self._changes(st.last_depth, depth, "asks")
                a.bid_updates += bu
                a.bid_cancels += bc
                a.bid_refills += br
                a.ask_updates += au
                a.ask_cancels += ac
                a.ask_refills += ar
                if st.last_metrics:
                    oldbv, newbv = st.last_metrics.get("bid_value") or 0, metrics.get("bid_value") or 0
                    olds, news = st.last_metrics.get("spread") or 0, metrics.get("spread") or 0
                    if (oldbv > 0 and newbv < 0.5 * oldbv) or (olds > 0 and news >= max(50, 3 * olds)):
                        a.collapse += 1
                a.close_imbalance = metrics.get("imbalance")
                st.last_metrics = metrics
                st.last_depth = depth
                st.quote_valid = True
        st.last_cum = max(cum, st.last_cum or 0)
        if invalid_depth:
            st.last_bid = st.last_ask = 0
            st.quote_valid = False
        elif depth is not None and st.quote_valid:
            st.last_bid = float(event.get("best_bid") or 0)
            st.last_ask = float(event.get("best_ask") or 0)
        elif st.quote_valid:
            # A tick without depth may refresh a valid quote, but cannot restore one that a
            # crossed book or a gap cleared.
            st.last_bid = float(event.get("best_bid") or st.last_bid)
            st.last_ask = float(event.get("best_ask") or st.last_ask)
        else:
            st.last_bid = st.last_ask = 0
        st.last_ts = max(st.last_ts, ts)
        self.baselines[key] = (
            st.last_cum,
            st.last_bid,
            st.last_ask,
            st.last_metrics,
            st.last_depth,
            st.quote_valid,
            bool(a.had_gap and not st.quote_valid),
        )
        return out

    def pause(self, until_ts: float) -> list[tuple]:
        """At a disconnect, stop time weighting and clear every quote and depth baseline."""
        out = []
        cumulative = {key: values[0] for key, values in self.baselines.items()}
        for key, st in list(self.states.items()):
            cumulative[key] = st.last_cum
            st.agg.had_gap = True
            st.quote_valid = False
            if until_ts >= st.agg.minute + 60:
                self._weight(st, st.agg.minute + 60)
                out.append(self._finish(key, st))
                del self.states[key]
            else:
                self._weight(st, until_ts)  # also moves the cursor to until_ts, never backwards
                st.last_metrics = None
                st.last_depth = None
                st.last_bid = st.last_ask = 0
        # After a reconnect, no book or trade may be compared with pre-gap state. This also
        # covers symbols whose minute was closed and removed above.
        for key, cum_vol in cumulative.items():
            self.baselines[key] = (cum_vol, 0, 0, None, None, False, True)
        return out

    def _finish(self, key, st):
        """Return the SUMMARY_FIELDS row of a finished minute.

        `missing_data_flag` is 1 after a gap, for a minute with no packets, and for a
        non-index symbol observed for under 45 seconds.
        """
        a = st.agg
        avg = lambda k: a.weighted[k] / a.weighted_sec[k] if a.weighted_sec[k] else None
        vals = (
            a.minute,
            key[0],
            key[1],
            a.first_id,
            a.last_id,
            a.packets,
            a.depth_packets,
            a.invalid,
            round(a.observed, 3),
            a.o,
            a.h,
            a.l,
            a.c,
            a.vol_start,
            a.vol_end,
            a.vol_delta,
            a.pv / a.vol_delta if a.vol_delta else a.c,
            a.atp,
            avg("spread"),
            percentile90(a.spreads),
            a.spread_max,
            avg("bid_value"),
            avg("ask_value"),
            avg("imbalance"),
            a.close_imbalance,
            avg("bid_order_size"),
            avg("ask_order_size"),
            a.bid_updates,
            a.ask_updates,
            a.bid_cancels,
            a.ask_cancels,
            a.buy_aggr,
            a.sell_aggr,
            a.bid_refills,
            a.ask_refills,
            a.collapse,
            int(a.had_gap or a.packets == 0 or (key[0] != "INDEX" and a.observed < 45)),
        )
        assert len(vals) == len(SUMMARY_FIELDS)
        return vals

    def flush(self, until_ts: float) -> list[tuple]:
        """Close every open minute at `until_ts` and return its rows."""
        out = []
        for key, st in list(self.states.items()):
            self._weight(st, until_ts)
            out.append(self._finish(key, st))
            del self.states[key]
        return out


def merge_summary(old: tuple, new: tuple) -> tuple:
    """Merge two partial rows of one minute and symbol, as left by a restart inside that minute.

    Counts and volumes are summed, time averages are weighted by observed seconds, and the result
    is flagged as missing data.
    """

    def max_opt(*xs):
        vals = [x for x in xs if x is not None]
        return max(vals) if vals else None

    def min_opt(*xs):
        vals = [x for x in xs if x is not None]
        return min(vals) if vals else None

    a, b = dict(zip(SUMMARY_FIELDS, old)), dict(zip(SUMMARY_FIELDS, new))
    obs = a["observed_seconds"] + b["observed_seconds"]
    weighted = (
        "spread_bps_time_avg",
        "bid_value_top5_time_avg",
        "ask_value_top5_time_avg",
        "book_imbalance_time_avg",
        "bid_avg_order_size_time_avg",
        "ask_avg_order_size_time_avg",
    )
    out = dict(a)
    for k in weighted:
        vals = [(a[k], a["observed_seconds"]), (b[k], b["observed_seconds"])]
        out[k] = (
            sum(v * w for v, w in vals if v is not None) / sum(w for v, w in vals if v is not None)
            if any(v is not None and w for v, w in vals)
            else None
        )
    for k in (
        "packet_count",
        "depth_packet_count",
        "invalid_book_count",
        "volume_delta",
        "bid_update_count",
        "ask_update_count",
        "bid_cancel_candidate_count",
        "ask_cancel_candidate_count",
        "estimated_buy_aggressor_volume",
        "estimated_sell_aggressor_volume",
        "bid_refill_candidate_count",
        "ask_refill_candidate_count",
        "liquidity_collapse_count",
    ):
        out[k] = a[k] + b[k]
    out.update(
        last_event_id=max(a["last_event_id"], b["last_event_id"]),
        observed_seconds=obs,
        high=max_opt(a["high"], b["high"]),
        low=min_opt(a["low"], b["low"]),
        close=b["close"],
        volume_end=b["volume_end"],
        atp_close=b["atp_close"],
        book_imbalance_close=b["book_imbalance_close"],
        spread_bps_max=max_opt(a["spread_bps_max"], b["spread_bps_max"]),
        # The exact p90 of the whole minute cannot come from two partial p90s; NULL beats a wrong value.
        spread_bps_packet_p90=None,
        missing_data_flag=1,
    )
    total_v = out["volume_delta"]
    out["interval_vwap"] = (
        ((a["interval_vwap"] or 0) * a["volume_delta"] + (b["interval_vwap"] or 0) * b["volume_delta"])
        / total_v
        if total_v
        else b["close"]
    )
    return tuple(out[k] for k in SUMMARY_FIELDS)


# --- Session Lock ---


class SessionLock:
    """Exclusive flock on `<db>.lock` that keeps recorder, finalize and archive off one session at once.

    The recorder holds it for its whole run. It is non-blocking by default: a held lock raises
    BlockingIOError.
    """

    def __init__(self, db_path: str | Path, blocking: bool = False):
        self.path = Path(str(db_path) + ".lock")
        self.blocking = blocking
        self.file = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = self.path.open("a+")
        flags = fcntl.LOCK_EX | (0 if self.blocking else fcntl.LOCK_NB)
        try:
            fcntl.flock(self.file.fileno(), flags)
        except Exception:
            self.file.close()
            self.file = None
            raise
        return self

    def close(self):
        if self.file:
            fcntl.flock(self.file.fileno(), fcntl.LOCK_UN)
            self.file.close()
            self.file = None

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *_):
        self.close()


# --- Writer ---

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def connect(path: str | Path, readonly: bool = False) -> sqlite3.Connection:
    """Open a session DB read-only, or writable with WAL and synchronous=FULL so each commit is durable."""
    path = str(path)
    if readonly:
        conn = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=10)
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


# Idle publication waits longer than the slowest feed-outage detector (Kotak/Angel 15 s plus a
# 5 s poll, OpenAlgo 30 s). A minute in which the feed died is then still open when DISCONNECT
# arrives, so it gets `missing_data_flag=1` instead of passing as fully observed. While packets
# flow, the event-time roll publishes minutes sooner.
SUMMARY_IDLE_GRACE_SEC = float(os.getenv("SUMMARY_IDLE_GRACE_SEC", "40"))


def is_listed_holiday(data_dir: str | Path, day: dt.date) -> bool:
    """True when `day` appears in `data_dir`/nse_holidays.txt (one YYYY-MM-DD per line, `#` comments)."""
    path = Path(data_dir) / "nse_holidays.txt"
    if not path.exists():
        return False
    listed = {line.split("#", 1)[0].strip() for line in path.read_text(encoding="utf-8-sig").splitlines()}
    return day.isoformat() in listed


def summary_closed_before(conn: sqlite3.Connection) -> int:
    """Return the committed summary watermark, or 0 if none exists; minutes below it never change."""
    try:
        row = conn.execute("SELECT closed_before FROM summary_publication WHERE id=1").fetchone()
    except sqlite3.OperationalError:
        return 0
    return int(row[0]) if row else 0


def migrate_schema(conn: sqlite3.Connection) -> bool:
    """Add missing tables and columns to a session DB without rewriting any stored row.

    Returns True when the LTQ column was added, that is, for a session recorded before
    last_traded_qty and price_bands existed.
    """
    conn.executescript(SCHEMA_SQL)
    meta_cols = {r[1] for r in conn.execute("PRAGMA table_info(session_meta)")}
    if "summary_count" not in meta_cols:
        conn.execute("ALTER TABLE session_meta ADD COLUMN summary_count INTEGER NOT NULL DEFAULT 0")
    tick_cols = {r[1] for r in conn.execute("PRAGMA table_info(ticks)")}
    upgraded = "last_traded_qty" not in tick_cols
    if upgraded:
        # Rows already stored stay NULL because their LTQ was never captured.
        conn.execute("ALTER TABLE ticks ADD COLUMN last_traded_qty INTEGER")
    conn.execute(
        "UPDATE session_meta SET schema_version=? WHERE schema_version<?", (SCHEMA_VERSION, SCHEMA_VERSION)
    )
    conn.commit()
    return upgraded


class FullDepthWriter:
    """Batched writer for one session DB; a tick and its five-level book share one event ID.

    The writer holds the SessionLock until close(). Every flush commits raw rows, closed
    summaries and the summary watermark in a single transaction.
    """

    def __init__(
        self,
        db_path: str | Path,
        source: str,
        flush_size: int = 1000,
        flush_sec: float = 2.0,
        trade_date: str | None = None,
        reopen_reason: str = "writer reopened existing session",
        recovery_only: bool = False,
    ):
        self.path = Path(db_path)
        self.source = source.upper()
        self.reopen_reason = reopen_reason
        self.recovery_only = recovery_only  # finalize rebuild: ended_ts stays at the last packet
        self.lock = SessionLock(self.path).acquire()
        # New rows make any finalized artifact of this session stale, so the manifest goes first.
        self.path.with_suffix(".manifest.json").unlink(missing_ok=True)
        try:
            self.conn = connect(self.path)
        except Exception:
            self.lock.close()
            raise
        upgraded = migrate_schema(self.conn)
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.next_id = int(self.conn.execute("SELECT COALESCE(MAX(id),0)+1 FROM ticks").fetchone()[0])
        self.flush_size, self.flush_sec = flush_size, flush_sec
        self.tick_buf: list[tuple] = []
        self.depth_buf: list[tuple] = []
        self.summary_buf: list[tuple] = []
        self.event_buf: list[tuple] = []
        self.band_buf: list[tuple] = []
        # Last stored band per (segment, symbol) in paise, so a restart writes no duplicate row.
        self.bands: dict[tuple[str, str], tuple[int, int]] = {}
        for r in self.conn.execute(
            "SELECT b.segment,b.symbol,b.upper_circuit,b.lower_circuit FROM price_bands b JOIN "
            "(SELECT segment,symbol,MAX(id) AS id FROM price_bands GROUP BY segment,symbol) x ON b.id=x.id"
        ):
            self.bands[(r["segment"], r["symbol"])] = (
                band_paise(r["upper_circuit"]),
                band_paise(r["lower_circuit"]),
            )
        self.bands_written = 0
        self.rejected_packets = 0
        self.dropped_packets = 0
        if upgraded:
            # Marks the point from which this DB stores LTQ and bands. The first band row after it
            # means "first seen here", not the band in force at the session start.
            self.event_buf.append(
                (
                    time.time(),
                    "SCHEMA_MIGRATED",
                    None,
                    "schema 1 -> 2: last_traded_qty and price_bands recorded only from here",
                )
            )
        self.summary = MinuteAggregator()
        self.last_flush = time.monotonic()
        self.ticks_written = self.depth_written = 0
        self.closed_before = summary_closed_before(self.conn)
        self.persisted_closed_before = self.closed_before
        self._recover_recent_summaries()
        self.trade_date = trade_date or dt.datetime.now(IST).date().isoformat()
        self.conn.execute(
            "INSERT OR IGNORE INTO session_meta(trade_date,source,schema_version,started_ts) VALUES(?,?,?,?)",
            (self.trade_date, self.source, SCHEMA_VERSION, time.time()),
        )
        self.conn.execute(
            "UPDATE session_meta SET finalized=0,integrity_status=NULL,file_sha256=NULL,ended_ts=NULL WHERE trade_date=?",
            (self.trade_date,),
        )
        self.conn.commit()

    @staticmethod
    def _depth_from_row(r):
        """Rebuild a make_depth() dict from a ticks/depth5 join row; None when the tick has no depth."""
        if r["depth_event_id"] is None:
            return None
        return {
            "receive_ts": r["ts"],
            "exchange_ts": r["exchange_ts"],
            "segment": r["segment"],
            "symbol": r["symbol"],
            "token": r["token"],
            "sequence_number": r["sequence_number"],
            "levels_received": r["levels_received"],
            "nonzero_bid_levels": r["nonzero_bid_levels"],
            "nonzero_ask_levels": r["nonzero_ask_levels"],
            "total_buy_qty": r["total_buy_qty"],
            "total_sell_qty": r["total_sell_qty"],
            "book_valid": r["book_valid"],
            "bids": [
                {"price": r[f"bid_price_{i}"], "qty": r[f"bid_qty_{i}"], "orders": r[f"bid_orders_{i}"]}
                for i in range(1, 6)
            ],
            "asks": [
                {"price": r[f"ask_price_{i}"], "qty": r[f"ask_qty_{i}"], "orders": r[f"ask_orders_{i}"]}
                for i in range(1, 6)
            ],
        }

    def _summary_add(self, eid: int, event: dict) -> None:
        """Advance the event-time watermark, close all older minutes together, then aggregate the event."""
        minute = int(float(event["ts"]) // 60) * 60
        if minute > self.closed_before:
            self.summary_buf.extend(self.summary.roll(minute))
            self.closed_before = minute
        elif float(event["ts"]) < self.closed_before:
            # A packet whose receive clock stepped back cannot reopen a published minute; it counts
            # in the first open minute instead. The raw row keeps its true timestamp.
            event = dict(event, ts=float(self.closed_before))
        self.summary_buf.extend(self.summary.add(eid, event))

    def _summary_pause(self, until_ts: float) -> None:
        """Pause the summaries at a gap and publish the minutes the pause closed.

        pause() closes every minute that ended by `until_ts`, so the watermark moves to the minute
        holding `until_ts`, as a roll would. Without this, a minute closed by a disconnect just before
        the end of the session would stay above the watermark and never be served.
        """
        self.summary_buf.extend(self.summary.pause(until_ts))
        self.closed_before = max(self.closed_before, int(until_ts // 60) * 60)

    def idle(self, now: float | None = None) -> None:
        """Close minutes that ended more than SUMMARY_IDLE_GRACE_SEC ago without new packets, then flush."""
        current = time.time() if now is None else now
        minute = int((current - SUMMARY_IDLE_GRACE_SEC) // 60) * 60
        if minute > self.closed_before:
            self.summary_buf.extend(self.summary.roll(minute))
            self.closed_before = minute
        self.flush()

    def _recover_recent_summaries(self):
        """Rebuild every unpublished minute from committed raw rows, for example after a hard crash.

        Finishes with a RESTART_GAP at the last committed packet, so new packets start from a
        cleared baseline.
        """
        max_ts = self.conn.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
        if max_ts is None:
            return
        if self.closed_before:
            # Minutes below the watermark are published and never change; open minutes start at it.
            start = self.closed_before
        else:
            start = int(float(self.conn.execute("SELECT MIN(ts) FROM ticks").fetchone()[0]) // 60) * 60
        self.conn.execute("DELETE FROM depth_summary_1m WHERE minute_ts>=?", (start,))
        # Replay by event ID rather than time: a packet received after a backward clock step has
        # ts < start but was counted in an open (clamped) minute.
        first_open_id = self.conn.execute("SELECT MIN(id) FROM ticks WHERE ts>=?", (start,)).fetchone()[0]
        first_open_id = int(first_open_id) if first_open_id is not None else self.next_id
        if self.closed_before:
            # Minutes take events in ID order (a late packet is clamped forward), so every event after
            # the last published one is open. This also finds clamped packets with ts < start.
            published = self.conn.execute(
                "SELECT MAX(last_event_id) FROM depth_summary_1m WHERE minute_ts<?", (self.closed_before,)
            ).fetchone()[0]
            if published is not None:
                first_open_id = min(first_open_id, int(published) + 1)
        depth_cols = ",".join(
            f"d.{side}_{kind}_{i}"
            for side in ("bid", "ask")
            for i in range(1, 6)
            for kind in ("price", "qty", "orders")
        )
        base_q = (
            "SELECT t.*,d.event_id AS depth_event_id,d.exchange_ts,d.token,d.sequence_number,d.levels_received,"
            "d.nonzero_bid_levels,d.nonzero_ask_levels,d.total_buy_qty,d.total_sell_qty,d.book_valid,"
            + depth_cols
            + " FROM ticks t JOIN (SELECT segment,symbol,MAX(id) AS id FROM ticks WHERE id<? GROUP BY segment,symbol) x ON t.id=x.id "
            "LEFT JOIN depth5 d ON d.event_id=t.id"
        )
        q = (
            "SELECT t.*,d.event_id AS depth_event_id,d.exchange_ts,d.token,d.sequence_number,d.levels_received,"
            "d.nonzero_bid_levels,d.nonzero_ask_levels,d.total_buy_qty,d.total_sell_qty,d.book_valid,"
            + depth_cols
            + " FROM ticks t LEFT JOIN depth5 d ON d.event_id=t.id WHERE t.id>=? ORDER BY t.id"
        )
        disconnects = [
            float(r[0])
            for r in self.conn.execute(
                "SELECT ts FROM feed_events WHERE event_type IN ('DISCONNECT','RESTART_GAP') AND ts>=? ORDER BY ts",
                (start,),
            )
        ]
        last_disconnect_before = self.conn.execute(
            "SELECT MAX(ts) FROM feed_events WHERE event_type IN ('DISCONNECT','RESTART_GAP') AND ts<?",
            (start,),
        ).fetchone()[0]
        depth_q = (
            "SELECT d.event_id AS depth_event_id,d.receive_ts AS ts,d.exchange_ts,d.segment,d.symbol,d.token,"
            "d.sequence_number,d.levels_received,d.nonzero_bid_levels,d.nonzero_ask_levels,d.total_buy_qty,d.total_sell_qty,"
            "d.book_valid," + depth_cols + " FROM depth5 d JOIN "
            "(SELECT segment,symbol,MAX(event_id) AS event_id FROM depth5 WHERE event_id<? GROUP BY segment,symbol) x "
            "ON d.event_id=x.event_id"
        )
        # Seed each symbol from its last row before the replay. A book from before the latest gap is stale.
        prior_depth = {
            (r["segment"], r["symbol"]): self._depth_from_row(r)
            for r in self.conn.execute(depth_q, (first_open_id,))
        }
        for r in self.conn.execute(base_q, (first_open_id,)):
            depth = prior_depth.get((r["segment"], r["symbol"]))
            depth_ts = depth.get("receive_ts") if depth else None
            stale = (
                depth_ts is not None
                and last_disconnect_before is not None
                and float(last_disconnect_before) >= float(depth_ts)
            )
            self.summary.seed(
                r["segment"],
                r["symbol"],
                r["cum_vol"],
                0 if stale else r["best_bid"],
                0 if stale else r["best_ask"],
                None if stale else depth,
            )
        di = 0
        for r in self.conn.execute(q, (first_open_id,)):
            # A gap stamped with a packet's time begins after that packet.
            while di < len(disconnects) and disconnects[di] < r["ts"]:
                self._summary_pause(disconnects[di])
                di += 1
            event = {
                "type": "TICK",
                "ts": r["ts"],
                "segment": r["segment"],
                "symbol": r["symbol"],
                "ltp": r["ltp"],
                "cum_vol": r["cum_vol"],
                "atp": r["atp"],
                "best_bid": r["best_bid"],
                "best_ask": r["best_ask"],
                "oi": r["oi"],
                "prev_close": r["prev_close"],
                "day_high": r["day_high"],
                "day_low": r["day_low"],
            }
            depth = self._depth_from_row(r)
            if depth is not None:
                event["_depth"] = depth
            self._summary_add(r["id"], event)
        while di < len(disconnects):
            self._summary_pause(disconnects[di])
            di += 1
        # Nothing is known about the time between the last committed packet and this restart.
        # Stop weighting at that packet and require a fresh valid book. The event carries the
        # gap start, so a later replay pauses at the same point.
        restart_ts = time.time()
        self._summary_pause(float(max_ts))
        self.event_buf.append(
            (
                float(max_ts),
                "RESTART_GAP",
                max(0.0, restart_ts - float(max_ts)),
                f"{self.reopen_reason}; quote/depth baseline invalidated",
            )
        )
        self.flush()
        self.conn.commit()

    def add(self, event: dict) -> int | None:
        """Buffer one feed event and return its event ID.

        Non-TICK events become feed_events rows and return None; a DISCONNECT also pauses the
        summaries.
        """
        typ = event.get("type")
        if typ != "TICK":
            if typ == "DISCONNECT":
                self._summary_pause(float(event.get("ts") or time.time()))
            self.add_feed_event(
                typ or "UNKNOWN", event.get("ts", time.time()), event.get("gap_sec"), event.get("message")
            )
            return None
        eid = self.next_id
        # Time, LTP, volume and OI describe the trade; a packet without usable values is not stored.
        core = {
            "ts": tick_number(event.get("ts"), float),
            "ltp": tick_number(event.get("ltp"), float),
            "cum_vol": tick_number(event.get("cum_vol") or 0, int),
            "oi": tick_number(event.get("oi") or 0, int),
        }
        if core["ts"] is not None and not 0 < core["ts"] < MAX_RECEIVE_TS:
            core["ts"] = None  # minute numbers are derived from ts; an absurd value would overflow
        # A traded price is positive and volume and OI never go below zero; the recorders skip such
        # packets, and the writer refuses them too.
        if core["ltp"] is not None and core["ltp"] <= 0:
            core["ltp"] = None
        for k in ("cum_vol", "oi"):
            if core[k] is not None and core[k] < 0:
                core[k] = None
        if any(v is None for v in core.values()):
            self._reject(event, "time, LTP, volume or OI is not a storable number; packet not stored")
            return None
        # The other prices are optional. An unusable one is stored as 0, the schema's "not sent" value.
        optional = {k: tick_number(event.get(k) or 0, float) for k in OPTIONAL_TICK_PRICES}
        bad = sorted(k for k, v in optional.items() if v is None)
        if bad:
            self._reject(event, f"{', '.join(bad)} not a storable number; stored as 0", stored=True)
            optional = {k: (0.0 if v is None else v) for k, v in optional.items()}
            event = dict(event, **{k: 0.0 for k in bad})
        row = (
            eid,
            core["ts"],
            event["segment"],
            event["symbol"],
            core["ltp"],
            core["cum_vol"],
            optional["atp"],
            optional["best_bid"],
            optional["best_ask"],
            core["oi"],
            optional["prev_close"],
            optional["day_high"],
            optional["day_low"],
            optional_qty(event.get("last_traded_qty")),
        )
        depth_row = flatten_depth(eid, event["_depth"]) if event.get("_depth") is not None else None
        if depth_row is not None and not sqlite_safe(depth_row):
            self._reject(
                event, "depth has a non-finite or out-of-range number; tick stored without depth", stored=True
            )
            depth_row = None
            event = {k: v for k, v in event.items() if k != "_depth"}
        self.next_id += 1
        self.tick_buf.append(row)
        # The summaries see the same numbers as the stored row, not the feed's raw values (a numeric
        # string such as "1200.0" for the volume would otherwise break the minute aggregation).
        event = dict(event, **core, **optional)
        self._band_add(eid, event)
        if depth_row is not None:
            self.depth_buf.append(depth_row)
        self._summary_add(eid, event)
        if len(self.tick_buf) >= self.flush_size or time.monotonic() - self.last_flush >= self.flush_sec:
            self.flush()
        return eid

    def _reject(self, event: dict, reason: str, stored: bool = False) -> None:
        """Count a malformed packet; the first 20 in a run also become FEED_WARNING events.

        `stored=True` means the tick was kept and only some of its values were dropped.
        """
        self.rejected_packets += 1
        if not stored:
            self.dropped_packets += 1
        if self.rejected_packets <= 20:
            ts = tick_number(event.get("ts"), float)
            ts = ts if ts is not None and 0 < ts < MAX_RECEIVE_TS else time.time()
            self.add_feed_event(
                "FEED_WARNING", ts, None, f"{event.get('segment')}:{event.get('symbol')}: {reason}"
            )

    def _band_add(self, eid: int, event: dict) -> None:
        """Store a circuit band for the first valid value of a symbol and on each real change.

        A zero, missing or invalid value means the packet carried no band, so it never counts as
        a change and no earlier band is carried forward for it. Bands compare as integer paise to
        ignore float noise. Indices have no circuit limits.
        """
        if event.get("segment") == "INDEX":
            return
        upper_raw, lower_raw = event.get("upper_circuit"), event.get("lower_circuit")
        upper, lower = band_paise(upper_raw), band_paise(lower_raw)
        if upper is None or lower is None or upper <= lower:
            return
        key = (event["segment"], event["symbol"])
        previous = self.bands.get(key)
        if previous == (upper, lower):
            return
        self.bands[key] = (upper, lower)
        self.band_buf.append(
            (
                eid,
                float(event["ts"]),
                event["segment"],
                event["symbol"],
                float(upper_raw),
                float(lower_raw),
                "session_start" if previous is None else "changed",
            )
        )

    def add_feed_event(self, event_type: str, ts: float | None = None, gap_sec=None, message=None):
        self.event_buf.append((float(ts or time.time()), str(event_type), gap_sec, message))
        if len(self.event_buf) >= 50:
            self.flush()

    def flush(self):
        """Commit all buffers and the summary watermark in a single transaction."""
        self.last_flush = time.monotonic()
        watermark_changed = self.closed_before != self.persisted_closed_before
        if not (
            self.tick_buf
            or self.depth_buf
            or self.band_buf
            or self.summary_buf
            or self.event_buf
            or watermark_changed
        ):
            return
        with self.conn:
            if self.tick_buf:
                self.conn.executemany(
                    f"INSERT INTO ticks({','.join(TICK_FIELDS)}) VALUES({','.join('?' * len(TICK_FIELDS))})",
                    self.tick_buf,
                )
            if self.depth_buf:
                self.conn.executemany(
                    f"INSERT INTO depth5({','.join(DEPTH_FIELDS)}) VALUES({','.join('?' * len(DEPTH_FIELDS))})",
                    self.depth_buf,
                )
            if self.band_buf:
                self.conn.executemany(
                    f"INSERT INTO price_bands({','.join(PRICE_BAND_FIELDS)}) VALUES({','.join('?' * len(PRICE_BAND_FIELDS))})",
                    self.band_buf,
                )
            if self.summary_buf:
                merged = []
                for row in self.summary_buf:
                    old = self.conn.execute(
                        f"SELECT {','.join(SUMMARY_FIELDS)} FROM depth_summary_1m WHERE minute_ts=? AND segment=? AND symbol=?",
                        row[:3],
                    ).fetchone()
                    merged.append(merge_summary(tuple(old), row) if old else row)
                self.conn.executemany(
                    f"INSERT OR REPLACE INTO depth_summary_1m({','.join(SUMMARY_FIELDS)}) VALUES({','.join('?' * len(SUMMARY_FIELDS))})",
                    merged,
                )
            if self.event_buf:
                self.conn.executemany(
                    "INSERT INTO feed_events(ts,event_type,gap_sec,message) VALUES(?,?,?,?)", self.event_buf
                )
            if watermark_changed:
                # Written with the closed rows, so the API never sees a watermark ahead of the
                # summaries it marks complete.
                self.conn.execute(
                    "INSERT INTO summary_publication(id,closed_before) VALUES(1,?) "
                    "ON CONFLICT(id) DO UPDATE SET closed_before=MAX(closed_before,excluded.closed_before)",
                    (self.closed_before,),
                )
        self.persisted_closed_before = self.closed_before
        self.ticks_written += len(self.tick_buf)
        self.depth_written += len(self.depth_buf)
        self.bands_written += len(self.band_buf)
        self.tick_buf.clear()
        self.depth_buf.clear()
        self.band_buf.clear()
        self.summary_buf.clear()
        self.event_buf.clear()

    def close(self, publish_open: bool = True):
        """Flush, store the session counts in session_meta, and release the connection and lock.

        `publish_open=True` (end of day, finalize recovery) also publishes the minute the
        recorder stopped in. A mid-session exit passes False: the partial minute stays above
        the watermark, and the restarted writer rebuilds it from raw rows together with its
        new packets instead of moving them to a later minute.
        """
        try:
            if self.rejected_packets > 20:
                # Only the first 20 have their own row, so record the totals for the run.
                self.add_feed_event(
                    "FEED_WARNING",
                    time.time(),
                    None,
                    f"{self.rejected_packets} malformed packets in this run ({self.dropped_packets} not stored); "
                    "the first 20 are listed",
                )
            open_minutes = [st.agg.minute for st in self.summary.states.values()]
            self.summary_buf.extend(self.summary.flush(time.time()))
            if open_minutes and publish_open:
                self.closed_before = max(self.closed_before, max(open_minutes) + 60)
            self.flush()
            tick_count = self.conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
            depth_count = self.conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
            summary_count = self.conn.execute("SELECT COUNT(*) FROM depth_summary_1m").fetchone()[0]
            cash = self.conn.execute(
                "SELECT COUNT(DISTINCT symbol) FROM ticks WHERE segment='CASH'"
            ).fetchone()[0]
            fut = self.conn.execute(
                "SELECT COUNT(DISTINCT symbol) FROM ticks WHERE segment='FUT'"
            ).fetchone()[0]
            eligible = self.conn.execute(
                "SELECT COUNT(*) FROM ticks WHERE segment IN ('CASH','FUT')"
            ).fetchone()[0]
            coverage = depth_count * 100.0 / max(1, eligible)
            ended = time.time()
            if self.recovery_only:
                # A finalize rebuild: the recording ended at its last packet, not at rebuild time.
                last_ts = self.conn.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
                ended = float(last_ts) if last_ts is not None else ended
            self.conn.execute(
                "UPDATE session_meta SET ended_ts=?,tick_count=?,depth_count=?,summary_count=?,cash_symbols=?,fut_symbols=?,depth_coverage_pct=? WHERE trade_date=?",
                (
                    ended,
                    tick_count,
                    depth_count,
                    summary_count,
                    cash,
                    fut,
                    round(coverage, 3),
                    self.trade_date,
                ),
            )
            self.conn.commit()
        finally:
            self.conn.close()
            self.lock.close()


# --- Parquet Export ---


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def fsync_file(path: Path):
    with path.open("rb") as handle:
        os.fsync(handle.fileno())


def fsync_directory(path: Path):
    """fsync a directory so that a rename inside it survives a crash."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def arrow_schema(conn: sqlite3.Connection, table: str) -> pa.Schema:
    """Map declared SQLite types to int64, float64 or string; NOT NULL columns become non-nullable."""
    fields = []
    for _, name, typ, notnull, _, _ in conn.execute(f"PRAGMA table_info({table})"):
        typ = (typ or "").upper()
        at = (
            pa.int64()
            if "INT" in typ
            else (pa.float64() if any(x in typ for x in ("REAL", "FLOA", "DOUB")) else pa.string())
        )
        fields.append(pa.field(name, at, nullable=not bool(notnull)))
    return pa.schema(fields)


def export_table(conn: sqlite3.Connection, table: str, out: Path, row_group=100_000) -> dict:
    """Export one table to Zstd Parquet in row-group chunks and return its manifest entry.

    Values are copied exactly as stored (lossless). The temp file's row count is checked and the
    file is fsynced before the atomic rename, so `out` is either missing or complete.
    """
    schema = arrow_schema(conn, table)
    cols = schema.names
    cur = conn.execute(f"SELECT {','.join(cols)} FROM {table} ORDER BY 1")
    tmp = out.with_name(out.name + ".tmp")
    tmp.unlink(missing_ok=True)
    dictionary = [x for x in ("segment", "symbol", "token") if x in cols]
    writer = pq.ParquetWriter(
        tmp, schema, compression="zstd", compression_level=6, use_dictionary=dictionary, write_statistics=True
    )
    count = 0
    try:
        while True:
            rows = cur.fetchmany(row_group)
            if not rows:
                break
            data = {
                name: pa.array([r[i] for r in rows], type=schema.field(name).type)
                for i, name in enumerate(cols)
            }
            writer.write_table(pa.Table.from_pydict(data, schema=schema), row_group_size=row_group)
            count += len(rows)
        writer.close()
        writer = None
        check = pq.ParquetFile(tmp).metadata.num_rows
        if check != count:
            raise RuntimeError(f"Parquet row-count mismatch for {table}: {check}/{count}")
        fsync_file(tmp)
        os.replace(tmp, out)
        fsync_directory(out.parent)
        return {
            "file": out.name,
            "rows": count,
            "size_bytes": out.stat().st_size,
            "sha256": sha256(out),
            "compression": "zstd-6",
            "lossless_sqlite_values": True,
        }
    finally:
        if writer is not None:
            writer.close()
        tmp.unlink(missing_ok=True)


def export_session(db: Path) -> dict:
    """Export the six session tables next to the DB and return their manifest entries by kind."""
    conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        stem = db.with_suffix("")
        return {
            "ticks": export_table(conn, "ticks", Path(str(stem) + ".ticks.parquet")),
            "depth": export_table(conn, "depth5", Path(str(stem) + ".depth.parquet")),
            "summary_1m": export_table(conn, "depth_summary_1m", Path(str(stem) + ".summary_1m.parquet")),
            "feed_events": export_table(conn, "feed_events", Path(str(stem) + ".feed_events.parquet")),
            "session_meta": export_table(conn, "session_meta", Path(str(stem) + ".session_meta.parquet")),
            "price_bands": export_table(conn, "price_bands", Path(str(stem) + ".price_bands.parquet")),
        }
    finally:
        conn.close()


# --- Finalize ---


def atomic_json(path: Path, obj: dict):
    """Write `obj` as JSON to a temp file, fsync it and rename it over `path`."""
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w") as handle:
        json.dump(obj, handle, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    fsync_directory(path.parent)


def finalize(path: Path, compress: bool = False, export_parquet: bool = False) -> dict:
    """Publish a session: an integrity-checked standalone DB, optional Parquet and gzip, then the manifest.

    The manifest is written last, so its presence means every artifact it lists is complete.
    Raises BlockingIOError while a recorder holds the session lock.
    """
    path = path.resolve()
    if not path.exists():
        raise FileNotFoundError(path)
    probe = connect(path, readonly=True)
    try:
        max_ts = probe.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
        meta = probe.execute(
            "SELECT source,trade_date FROM session_meta ORDER BY trade_date DESC LIMIT 1"
        ).fetchone()
        unpublished = max_ts is not None and summary_closed_before(probe) <= float(max_ts)
    finally:
        probe.close()
    if unpublished and meta:
        # The recorder stopped without a clean close. Rebuild and publish its open minutes from
        # committed raw rows before the session is frozen.
        FullDepthWriter(
            path,
            meta["source"],
            trade_date=meta["trade_date"],
            reopen_reason="finalize recovery after unclean shutdown",
            recovery_only=True,
        ).close(publish_open=True)
    # The recorder holds this lock while it runs; publishing during a recording would miss later rows.
    with SessionLock(path, blocking=False):
        # Remove any existing manifest and gzip first, so the session does not look published while
        # its data is being rewritten.
        path.with_suffix(".manifest.json").unlink(missing_ok=True)
        Path(str(path) + ".gz").unlink(missing_ok=True)
        Path(str(path) + ".gz.tmp").unlink(missing_ok=True)
        tmp_db = path.with_name(path.name + ".finalizing")
        tmp_db.unlink(missing_ok=True)
        src = connect(path)
        try:
            # A session recorded before LTQ and price bands existed gets an empty price_bands table
            # and a NULL last_traded_qty column, so every finalized session has the same six artifacts.
            migrate_schema(src)
            ticks = src.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
            bands = src.execute("SELECT COUNT(*) FROM price_bands").fetchone()[0]
            depth = src.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
            summary = src.execute("SELECT COUNT(*) FROM depth_summary_1m").fetchone()[0]
            eligible = src.execute("SELECT COUNT(*) FROM ticks WHERE segment IN ('CASH','FUT')").fetchone()[0]
            coverage = depth * 100.0 / max(1, eligible)
            first_ts, last_ts = src.execute("SELECT MIN(ts),MAX(ts) FROM ticks").fetchone()
            valid = src.execute("SELECT COUNT(*) FROM depth5 WHERE book_valid=1").fetchone()[0]
            source_row = src.execute(
                "SELECT source,trade_date FROM session_meta ORDER BY trade_date DESC LIMIT 1"
            ).fetchone()
            if not source_row:
                raise RuntimeError("session_meta is missing")
            src.execute(
                "UPDATE session_meta SET ended_ts=COALESCE(ended_ts,?),tick_count=?,depth_count=?,summary_count=?,depth_coverage_pct=?,"
                "finalized=1,integrity_status='ok' WHERE trade_date=?",
                (last_ts, ticks, depth, summary, round(coverage, 3), source_row[1]),
            )
            src.commit()
            dst = sqlite3.connect(tmp_db)
            try:
                src.backup(dst)  # copies committed WAL pages too, giving one standalone file
                status = dst.execute("PRAGMA integrity_check").fetchone()[0]
                bt = dst.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
                bd = dst.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
                bs = dst.execute("SELECT COUNT(*) FROM depth_summary_1m").fetchone()[0]
                bb = dst.execute("SELECT COUNT(*) FROM price_bands").fetchone()[0]
                if status != "ok" or bt != ticks or bd != depth or bs != summary or bb != bands:
                    raise RuntimeError(
                        f"standalone backup validation failed: integrity={status}, ticks={bt}/{ticks}, depth={bd}/{depth}, summary={bs}/{summary}, price_bands={bb}/{bands}"
                    )
                dst.commit()
                # The backup inherits WAL mode from the source. Rollback-journal mode makes the
                # published file self-contained, so readers need no -wal or -shm file beside it.
                if dst.execute("PRAGMA journal_mode=DELETE").fetchone()[0].lower() != "delete":
                    raise RuntimeError("could not switch the standalone backup to rollback-journal mode")
            finally:
                dst.close()
            # Empty the source -wal before the swap, so a crash between os.replace and the unlinks
            # below leaves no stale WAL to replay. Best effort: with a reader attached it returns at once.
            src.execute("PRAGMA busy_timeout=0")
            src.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            src.close()
        fsync_file(tmp_db)
        os.replace(tmp_db, path)
        fsync_directory(path.parent)
        Path(str(path) + "-wal").unlink(missing_ok=True)
        Path(str(path) + "-shm").unlink(missing_ok=True)
        manifest = {
            "source": source_row[0],
            "trade_date": source_row[1],
            "schema_version": SCHEMA_VERSION,
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "sha256": sha256(path),
            "tick_count": ticks,
            "depth_count": depth,
            "summary_count": summary,
            "valid_depth_count": valid,
            "price_band_count": bands,
            "depth_coverage_pct": round(coverage, 3),
            "first_ts": first_ts,
            "last_ts": last_ts,
            "integrity": "ok",
            "finalized": True,
        }
        if export_parquet:
            manifest["parquet"] = export_session(path)
        if compress:
            gz = Path(str(path) + ".gz")
            tmp_gz = gz.with_name(gz.name + ".tmp")
            tmp_gz.unlink(missing_ok=True)
            with path.open("rb") as inp, gzip.open(tmp_gz, "wb", compresslevel=6) as out:
                shutil.copyfileobj(inp, out, 8 * 1024 * 1024)
            with gzip.open(tmp_gz, "rb") as f:
                while f.read(8 * 1024 * 1024):
                    pass
            manifest.update(
                {
                    "gzip_file": gz.name,
                    "gzip_size_bytes": tmp_gz.stat().st_size,
                    "gzip_sha256": sha256(tmp_gz),
                }
            )
            fsync_file(tmp_gz)
            os.replace(tmp_gz, gz)
            fsync_directory(gz.parent)
        # The manifest goes last, so a consumer never sees a finalized manifest listing an incomplete file.
        atomic_json(path.with_suffix(".manifest.json"), manifest)
        return manifest


# --- API ---

# Each API process serves the recordings of one broker; every setting comes from the environment.
SOURCE = os.getenv("DATA_SOURCE", "unknown").lower()
RECORDINGS_DIR = Path(os.environ.get("RECORDINGS_DIR", "recordings")).resolve()
FILE_PREFIX = os.getenv("FILE_PREFIX", f"{SOURCE}_full_")
API_TOKEN = os.getenv("DATA_API_TOKEN", "")
SNAPSHOT_DIR = Path(os.environ.get("SNAPSHOT_DIR", str(RECORDINGS_DIR / "snapshots"))).resolve()
EOD_DB_PATH = Path(os.environ.get("EOD_DB_PATH", "data/eod.db")).resolve()
# The holiday list the recorders read: data/nse_holidays.txt beside this file.
HOLIDAY_DIR = Path(os.environ.get("HOLIDAY_DIR", str(Path(__file__).resolve().parent / "data")))
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MAX_LIMIT = int(os.getenv("API_MAX_ROWS", "50000"))
STALE_TICK_SEC = float(os.getenv("API_STALE_TICK_SEC", "120"))
EOD_MIN_ROWS = int(os.getenv("EOD_MIN_EQ_ROWS", "1500"))
MAX_DOWNLOAD_BYTES = int(os.getenv("API_MAX_DOWNLOAD_BYTES", str(20 * 1024**3)))
DOWNLOAD_SLOTS = threading.BoundedSemaphore(int(os.getenv("API_MAX_CONCURRENT_DOWNLOADS", "2")))
SNAPSHOT_LOCK = threading.Lock()
_RECORDINGS_FD: int | None = None
_RECORDINGS_FD_LOCK = threading.Lock()


def recordings_fd() -> int:
    """Return a descriptor of RECORDINGS_DIR, opened on first use rather than at import.

    Recorders and the CLI import this module only for its helpers and never open it.
    """
    global _RECORDINGS_FD
    with _RECORDINGS_FD_LOCK:
        if _RECORDINGS_FD is None:
            RECORDINGS_DIR.mkdir(parents=True, exist_ok=True)
            _RECORDINGS_FD = os.open(RECORDINGS_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        return _RECORDINGS_FD


def open_nofollow(name: str, directory: Path | None = None) -> int:
    """Open `name` read-only in RECORDINGS_DIR (or `directory`) without following symlinks."""
    if directory is None:
        return os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=recordings_fd())
    dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        return os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
    finally:
        os.close(dir_fd)


def same_text(a, b) -> bool:
    """Constant-time equality of two values as UTF-8 text; non-ASCII input compares instead of raising."""
    return hmac.compare_digest(
        str(a).encode("utf-8", "surrogatepass"),
        str(b).encode("utf-8", "surrogatepass"),
    )


def verified_download(
    path: Path,
    expected_sha: str | None,
    expected_size: int | None = None,
    directory: Path | None = None,
    fd: int | None = None,
):
    """Verify an artifact's size and SHA-256 on an O_NOFOLLOW descriptor, then stream that descriptor.

    Nothing is copied to disk. The descriptor pins the verified inode, so renaming or replacing
    the path afterwards cannot change what is sent. Published artifacts are never rewritten in
    place; if an operator did so during a stream, the consumer's own SHA-256 check (required by
    API.md) catches it. A caller that already pinned the file passes its descriptor as `fd`.
    """
    rejection = None
    if Path(path.name).name != path.name:
        rejection = "artifact name is unsafe"
    elif not expected_sha:
        rejection = "artifact checksum is missing from manifest"
    elif isinstance(expected_size, bool) or not isinstance(expected_size, int) or expected_size < 0:
        rejection = "artifact size in manifest is missing or not a byte count"
    if rejection:
        if fd is not None:
            os.close(fd)  # a descriptor handed in by the caller is owned here on every path
        raise HTTPException(409, rejection)
    # Opened relative to a directory descriptor with O_NOFOLLOW, so a symlink cannot redirect it.
    if fd is None:
        try:
            fd = open_nofollow(path.name, directory)
        except OSError:
            raise HTTPException(409, "artifact is missing, unsafe, or a symlink")
    # Checked on the raw descriptor: os.fdopen() itself raises on a directory and would leave fd open.
    try:
        info = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise HTTPException(409, "artifact is missing, unsafe, or a symlink")
    if not stat.S_ISREG(info.st_mode) or info.st_size != expected_size:
        os.close(fd)
        raise HTTPException(409, "artifact type/size does not match manifest")
    src = os.fdopen(fd, "rb")
    if info.st_size > MAX_DOWNLOAD_BYTES:
        src.close()
        raise HTTPException(413, "artifact exceeds configured download limit")
    if not DOWNLOAD_SLOTS.acquire(blocking=False):
        src.close()
        raise HTTPException(429, "too many concurrent artifact downloads")

    released = threading.Event()

    def release():
        # Idempotent. It runs from the body, the post-response task or garbage collection,
        # whichever comes first, so a client that disconnects before streaming starts leaks
        # neither a download slot nor a descriptor.
        if not released.is_set():
            released.set()
            src.close()
            DOWNLOAD_SLOTS.release()

    try:
        checksum = hashlib.sha256()
        remaining = info.st_size
        while remaining:
            block = src.read(min(8 * 1024 * 1024, remaining))
            if not block:
                break
            checksum.update(block)
            remaining -= len(block)
        if remaining or not same_text(checksum.hexdigest(), expected_sha):
            raise HTTPException(409, "artifact checksum does not match manifest")
        src.seek(0)
    except BaseException:
        release()
        raise

    def body():
        try:
            remaining = info.st_size
            while remaining:
                block = src.read(min(8 * 1024 * 1024, remaining))
                if not block:
                    break
                remaining -= len(block)
                yield block
        finally:
            release()

    headers = {
        "Content-Length": str(info.st_size),
        "Content-Disposition": f'attachment; filename="{path.name}"',
    }
    response = StreamingResponse(
        body(), media_type="application/octet-stream", headers=headers, background=BackgroundTask(release)
    )
    weakref.finalize(response, release)
    return response


OPENAPI_TAGS = [
    {"name": "Service", "description": "Recorder and EOD availability checks."},
    {
        "name": "Market data",
        "description": "Cursor-paginated ticks, five-level depth, circuit limits, feed events, and closed-minute summaries.",
    },
    {
        "name": "Sessions",
        "description": "Session discovery, manifests, verified bulk artifacts, and consistent snapshots.",
    },
    {"name": "EOD", "description": "Verified complete NSE EQ end-of-day price, volume, and delivery data."},
]
API_DESCRIPTION = """
Authenticated, read-only market-data API for one recorder server.

Use this API only over loopback or the server's WireGuard address. Every data route requires a
source-specific bearer token. Incremental endpoints provide at-least-once pages; commit rows before
persisting `next_after`. Finalized bulk files are checksum-verified before download.
"""
BEARER_SCHEME = HTTPBearer(
    auto_error=False,
    scheme_name="BearerAuth",
    description="Source-specific token from /etc/data-recorder-SOURCE.env",
)
app = FastAPI(
    title=f"{SOURCE.upper()} Full Depth Data API",
    version="1.2.0",
    description=API_DESCRIPTION,
    openapi_tags=OPENAPI_TAGS,
)
# JSON responses are compressed; binary artifacts stream unchanged with their Content-Length.
app.add_middleware(
    GZipMiddleware,
    minimum_size=1000,
    exclude_content_types=(*DEFAULT_EXCLUDED_CONTENT_TYPES, "application/octet-stream"),
)


PARQUET_KINDS = ("ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands")


def auth(credentials: HTTPAuthorizationCredentials | None = Security(BEARER_SCHEME)):
    """Require the source-specific bearer token; a configured token under 32 characters gives 503."""
    if len(API_TOKEN) < 32:
        raise HTTPException(503, "DATA_API_TOKEN is not configured")
    if (
        credentials is None
        or credentials.scheme.lower() != "bearer"
        or not same_text(credentials.credentials, API_TOKEN)
    ):
        raise HTTPException(401, "invalid bearer token")


@app.get("/v1/help", dependencies=[Depends(auth)], tags=["Service"], summary="Show API usage and cursor help")
def api_help():
    """Return a machine-readable endpoint list, the authentication rule and the cursor contract."""
    return {
        "name": app.title,
        "version": app.version,
        "source": SOURCE,
        "authentication": "Authorization: Bearer <source-specific-token>",
        "documentation": {
            "interactive": "/docs",
            "openapi": "/openapi.json",
            "repository": "API.md",
        },
        "delivery": "at-least-once; commit rows before persisting next_after",
        "cursors": {
            "ticks": ["after_id"],
            "depth": ["after_event_id"],
            "feed_events": ["after_id"],
            "price_bands": ["after_id"],
            "depth_summary": ["after_minute_ts", "after_segment", "after_symbol"],
            "eod": ["after_date", "after_symbol"],
        },
        "parquet_kinds": list(PARQUET_KINDS),
        "endpoints": [
            "GET /v1/help",
            "GET /v1/health",
            "GET /v1/sessions",
            "GET /v1/sessions/{day}/manifest",
            "GET /v1/ticks",
            "GET /v1/depth",
            "GET /v1/feed-events",
            "GET /v1/price-bands",
            "GET /v1/depth-summary",
            "GET /v1/eod/health",
            "GET /v1/eod",
            "GET /v1/sessions/{day}/file",
            "GET /v1/sessions/{day}/parquet/{kind}",
            "POST /v1/sessions/{day}/snapshot",
            "GET /v1/sessions/{day}/snapshot",
        ],
    }


def session_paths(day: str) -> tuple[Path, Path]:
    """Return the session DB path and its gzip path for `day`; 400 unless it is `YYYY-MM-DD`."""
    if not DATE_RE.fullmatch(day):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    p = RECORDINGS_DIR / f"{FILE_PREFIX}{day}.db"
    return p, Path(str(p) + ".gz")


def db_path(day: str) -> Path:
    """Return the session DB path; 410 when only archived artifacts remain, 404 for an unknown session."""
    p, gz = session_paths(day)
    if p.exists():
        return p
    if gz.exists() or p.with_suffix(".manifest.json").exists():
        raise HTTPException(410, "session SQLite is archived; download its verified Parquet artifacts")
    raise HTTPException(404, "session not found")


def scalar(conn, sql, args=()):
    return conn.execute(sql, args).fetchone()[0]


class ManifestError(ValueError):
    """A published .manifest.json that cannot be read or is not a JSON object."""


@app.exception_handler(ManifestError)
async def manifest_error_response(request, exc: ManifestError):
    return JSONResponse(status_code=409, content={"detail": str(exc)})


@app.exception_handler(sqlite3.DatabaseError)
async def database_error_response(request, exc: sqlite3.DatabaseError):
    """A corrupt, truncated or 0-byte SQLite file is a 409 for every endpoint, not a server error."""
    text = str(exc).lower()
    if isinstance(exc, sqlite3.OperationalError) and ("locked" in text or "busy" in text):
        return JSONResponse(status_code=503, content={"detail": "database is busy; retry shortly"})
    return JSONResponse(status_code=409, content={"detail": "database is unreadable or corrupt"})


# Cursors are compared with SQLite INTEGER columns, which hold signed 64-bit values.
CURSOR_MIN, CURSOR_MAX = -(2**63), 2**63 - 1


def read_manifest(path: Path) -> dict:
    """Load a manifest sidecar; an unreadable or malformed file raises ManifestError (HTTP 409)."""
    try:
        payload = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ManifestError(f"manifest {path.name} is unreadable or corrupt") from exc
    if not isinstance(payload, dict):
        raise ManifestError(f"manifest {path.name} is unreadable or corrupt")
    return payload


def api_manifest(payload: dict) -> dict:
    """Return a copy of a manifest with `source` set to this API's source."""
    result = dict(payload)
    result["source"] = SOURCE
    return result


def session_manifest(path: Path) -> dict:
    """Return the published manifest, or live counts marked `finalized: False` when there is none."""
    sidecar = path.with_suffix(".manifest.json")
    if sidecar.exists():
        return api_manifest(read_manifest(sidecar))
    conn = connect(path, readonly=True)
    try:
        meta = conn.execute("SELECT * FROM session_meta ORDER BY trade_date DESC LIMIT 1").fetchone()
        ticks, eligible, first_ts, last_ts = conn.execute(
            "SELECT COUNT(*),COALESCE(SUM(segment IN ('CASH','FUT')),0),MIN(ts),MAX(ts) FROM ticks"
        ).fetchone()
        depth = scalar(conn, "SELECT COUNT(*) FROM depth5")
        return {
            "source": SOURCE,
            "trade_date": meta["trade_date"] if meta else path.stem[-10:],
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "tick_count": ticks,
            "depth_count": depth,
            "first_ts": first_ts,
            "last_ts": last_ts,
            # Computed live, because session_meta holds coverage only after the writer closes.
            "depth_coverage_pct": round(depth * 100.0 / eligible, 3) if eligible else 0,
            # Only the atomically written manifest file publishes a session; the DB flag is not enough.
            "finalized": False,
        }
    finally:
        conn.close()


def padded_hhmm(value: str, default: str) -> str:
    """`value` as zero-padded "HH:MM" ("9:15" -> "09:15"), so string comparison orders it; else `default`.

    The recorders read these settings as numbers, so "9:15" is valid there and must be here too.
    """
    try:
        hours, minutes = (int(part) for part in value.strip().split(":"))
        return dt.time(hours, minutes).strftime("%H:%M")
    except (ValueError, TypeError):
        return default


@app.get("/v1/health", dependencies=[Depends(auth)], tags=["Service"], summary="Get recorder health")
def health():
    """Report the latest session's counts, coverage and tick age, with status ok, stale, closed or empty."""
    files = sorted(RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.db"))
    if not files:
        return {"source": SOURCE, "status": "empty", "recordings_dir": str(RECORDINGS_DIR)}
    m = session_manifest(files[-1])
    current_ts = time.time()
    # A session without ticks has no tick age; it is reported as None, not as the age of the epoch.
    age = current_ts - m["last_ts"] if m.get("last_ts") is not None else None
    local_now = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30)))
    open_hm = padded_hhmm(os.getenv("FULL_DEPTH_MARKET_OPEN", ""), "09:15")
    # Recording stops at market close, so tick age counts as stale only during market hours.
    close_hm = padded_hhmm(os.getenv("FULL_DEPTH_MARKET_CLOSE", ""), "15:30")
    holiday = is_listed_holiday(HOLIDAY_DIR, local_now.date())
    in_market = local_now.weekday() < 5 and not holiday and open_hm <= local_now.strftime("%H:%M") < close_hm
    stale = age is None or age > STALE_TICK_SEC
    status = "stale" if in_market and stale else ("ok" if in_market else "closed")
    m.update(
        {
            "status": status,
            "last_tick_age_sec": None if age is None else round(age, 1),
            "api_time": current_ts,
            "holiday": holiday,
        }
    )
    return m


@app.get("/v1/sessions", dependencies=[Depends(auth)], tags=["Sessions"], summary="List recording sessions")
def sessions():
    """List known trade dates, newest first; finalized sessions include checksums and Parquet metadata."""
    found = {}
    for p in RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.db"):
        try:
            found[p.stem[-10:]] = session_manifest(p)
        except (sqlite3.Error, OSError, ValueError) as exc:
            # An unreadable file is listed with an error instead of hiding every other session.
            found[p.stem[-10:]] = {
                "source": SOURCE,
                "trade_date": p.stem[-10:],
                "file": p.name,
                "finalized": False,
                "error": f"unreadable: {type(exc).__name__}",
            }
    for mp in RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.manifest.json"):
        day = mp.name[: -len(".manifest.json")][-10:]  # the file name's date, like the .db entries
        try:
            found[day] = api_manifest(read_manifest(mp))
        except ManifestError:
            found[day] = {
                "source": SOURCE,
                "trade_date": day,
                "file": mp.name,
                "finalized": False,
                "error": "unreadable: ManifestError",
            }
    return {"source": SOURCE, "sessions": [found[k] for k in sorted(found, reverse=True)]}


@app.get(
    "/v1/sessions/{day}/manifest",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Get a session manifest",
)
def manifest(day: str):
    """Return the finalized manifest for `YYYY-MM-DD` if it is published, otherwise live counts."""
    p, gz = session_paths(day)
    sidecar = p.with_suffix(".manifest.json")
    if sidecar.exists():
        return api_manifest(read_manifest(sidecar))
    return session_manifest(db_path(day))


def page(table: str, id_col: str, day: str, after: int, limit: int, symbol: str | None):
    """Return one cursor page of `table` with `id_col > after`, optionally for one symbol."""
    p = db_path(day)
    conn = connect(p, readonly=True)
    try:
        if (
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            is None
        ):
            if table != "price_bands":
                # Every session has ticks and depth5; without them the file is empty or damaged.
                raise HTTPException(409, "database is unreadable or corrupt")
            # A session recorded before price bands existed has no table and no rows.
            return {"source": SOURCE, "date": day, "rows": [], "next_after": after, "count": 0}
        where, args = [f"{id_col}>?"], [after]
        if symbol:
            where.append("symbol=?")
            args.append(symbol.upper())
        args.append(limit)
        columns = "*"
        if table == "ticks" and "last_traded_qty" not in {
            r[1] for r in conn.execute("PRAGMA table_info(ticks)")
        }:
            # A session recorded before LTQ existed returns the same fields, with LTQ as NULL.
            columns = "*, NULL AS last_traded_qty"
        rows = [
            dict(r)
            for r in conn.execute(
                f"SELECT {columns} FROM {table} WHERE {' AND '.join(where)} ORDER BY {id_col} LIMIT ?", args
            )
        ]
        nxt = rows[-1][id_col] if rows else after
        return {"source": SOURCE, "date": day, "rows": rows, "next_after": nxt, "count": len(rows)}
    finally:
        conn.close()


@app.get("/v1/ticks", dependencies=[Depends(auth)], tags=["Market data"], summary="Page normalized ticks")
def ticks(
    date: str,
    after_id: int = Query(0, ge=CURSOR_MIN, le=CURSOR_MAX),
    limit: int = Query(10000, ge=1, le=MAX_LIMIT),
    symbol: str | None = None,
):
    """Return ticks with `id > after_id`; store `next_after` only after committing the rows downstream."""
    return page("ticks", "id", date, after_id, limit, symbol)


@app.get(
    "/v1/depth", dependencies=[Depends(auth)], tags=["Market data"], summary="Page five-level order books"
)
def depth(
    date: str,
    after_event_id: int = Query(0, ge=CURSOR_MIN, le=CURSOR_MAX),
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
    symbol: str | None = None,
):
    """Return five-level books with `event_id > after_event_id`; `event_id` equals the tick's `id`."""
    return page("depth5", "event_id", date, after_event_id, limit, symbol)


@app.get(
    "/v1/feed-events",
    dependencies=[Depends(auth)],
    tags=["Market data"],
    summary="Page feed lifecycle events",
)
def feed_events(
    date: str,
    after_id: int = Query(0, ge=CURSOR_MIN, le=CURSOR_MAX),
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
):
    """Return connect, disconnect, reconnect, restart-gap, stale-feed, warning and session events by `id`."""
    conn = connect(db_path(date), readonly=True)
    try:
        rows = [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM feed_events WHERE id>? ORDER BY id LIMIT ?", (after_id, limit)
            )
        ]
        return {
            "source": SOURCE,
            "date": date,
            "rows": rows,
            "next_after": rows[-1]["id"] if rows else after_id,
            "count": len(rows),
        }
    finally:
        conn.close()


@app.get(
    "/v1/price-bands",
    dependencies=[Depends(auth)],
    tags=["Market data"],
    summary="Page live circuit-limit changes",
)
def price_bands(
    date: str,
    after_id: int = Query(0, ge=CURSOR_MIN, le=CURSOR_MAX),
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
    symbol: str | None = None,
):
    """Return circuit limits with `id > after_id`: one `session_start` row per symbol, then each change."""
    return page("price_bands", "id", date, after_id, limit, symbol)


@app.get(
    "/v1/depth-summary",
    dependencies=[Depends(auth)],
    tags=["Market data"],
    summary="Page immutable one-minute summaries",
)
def depth_summary(
    date: str,
    after_minute_ts: int = Query(0, ge=CURSOR_MIN, le=CURSOR_MAX),
    after_segment: str = "",
    after_symbol: str = "",
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
    symbol: str | None = None,
):
    """Return closed-minute rows after the composite `(minute_ts, segment, symbol)` cursor."""
    conn = connect(db_path(date), readonly=True)
    try:
        # Only minutes below the committed watermark are served. The writer closes a minute for
        # every symbol in the transaction that advances the watermark, so no key appears late.
        closed_before = summary_closed_before(conn)
        if closed_before == 0 and scalar(conn, "SELECT COALESCE(MAX(finalized),0) FROM session_meta"):
            # Finalized but without a watermark row: every stored row is final.
            closed_before = 2**62
        if symbol:
            rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM depth_summary_1m WHERE symbol=? AND minute_ts<? "
                    "AND (minute_ts>? OR (minute_ts=? AND segment>?)) "
                    "ORDER BY minute_ts,segment LIMIT ?",
                    (
                        symbol.upper(),
                        closed_before,
                        after_minute_ts,
                        after_minute_ts,
                        after_segment.upper(),
                        limit,
                    ),
                )
            ]
        else:
            rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM depth_summary_1m WHERE minute_ts<? AND (minute_ts>? OR "
                    "(minute_ts=? AND (segment>? OR (segment=? AND symbol>?)))) "
                    "ORDER BY minute_ts,segment,symbol LIMIT ?",
                    (
                        closed_before,
                        after_minute_ts,
                        after_minute_ts,
                        after_segment.upper(),
                        after_segment.upper(),
                        after_symbol.upper(),
                        limit,
                    ),
                )
            ]
        nxt = (
            {"minute_ts": rows[-1]["minute_ts"], "segment": rows[-1]["segment"], "symbol": rows[-1]["symbol"]}
            if rows
            else {"minute_ts": after_minute_ts, "segment": after_segment, "symbol": after_symbol}
        )
        return {"source": SOURCE, "date": date, "rows": rows, "next_after": nxt, "count": len(rows)}
    finally:
        conn.close()


@app.get("/v1/eod/health", dependencies=[Depends(auth)], tags=["EOD"], summary="Get EOD verification health")
def eod_health():
    """Report EOD recency and whether every stored date has loader verification and a matching count."""
    if not EOD_DB_PATH.exists():
        return {"source": SOURCE, "status": "empty", "path": str(EOD_DB_PATH)}
    conn = connect(EOD_DB_PATH, readonly=True)
    try:
        if (
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='eod_bhavcopy'").fetchone()
            is None
        ):
            return {"source": SOURCE, "status": "empty", "path": str(EOD_DB_PATH)}
        count, sessions, first, last = conn.execute(
            "SELECT COUNT(*),COUNT(DISTINCT trade_date),MIN(trade_date),MAX(trade_date) FROM eod_bhavcopy"
        ).fetchone()
        has_meta = (
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='eod_sessions'").fetchone()
            is not None
        )
        incomplete = 0
        verified_sessions = 0
        if has_meta:
            try:
                verified_sessions = conn.execute(
                    "SELECT COUNT(*) FROM eod_sessions WHERE complete=1"
                ).fetchone()[0]
                bad_counts = conn.execute(
                    "SELECT COUNT(*) FROM eod_sessions s WHERE s.complete!=1 OR s.row_count<? OR s.row_count!="
                    "(SELECT COUNT(*) FROM eod_bhavcopy e WHERE e.trade_date=s.trade_date)",
                    (EOD_MIN_ROWS,),
                ).fetchone()[0]
                untracked = conn.execute(
                    "SELECT COUNT(*) FROM (SELECT DISTINCT e.trade_date FROM eod_bhavcopy e "
                    "LEFT JOIN eod_sessions s ON s.trade_date=e.trade_date WHERE s.trade_date IS NULL)"
                ).fetchone()[0]
                incomplete = bad_counts + untracked
            except sqlite3.Error:
                verified_sessions = 0
                incomplete = max(1, sessions)
        else:
            # Without loader verification metadata the rows cannot drive primary/failover
            # decisions, even when their dates look fresh.
            incomplete = max(1, sessions)
        age = (
            (
                dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
                - dt.date.fromisoformat(last)
            ).days
            if last
            else None
        )
        if count == 0 and (not has_meta or not incomplete):
            status = "empty"  # schema exists but no rows were loaded yet
        else:
            status = "incomplete" if incomplete else ("ok" if age is not None and age <= 5 else "stale")
        return {
            "source": SOURCE,
            "status": status,
            "rows": count,
            "sessions": sessions,
            "verified_sessions": verified_sessions,
            "incomplete_sessions": incomplete,
            "first_date": first,
            "last_date": last,
            "age_days": age,
        }
    finally:
        conn.close()


def require_verified_eod(conn: sqlite3.Connection):
    """Raise 409 unless the loader marked every EOD date complete, with enough rows and a matching count."""
    try:
        has_meta = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='eod_sessions'"
        ).fetchone()
        if not has_meta:
            raise HTTPException(409, "EOD verification metadata is missing")
        bad = conn.execute(
            "SELECT COUNT(*) FROM eod_sessions s WHERE s.complete!=1 OR s.row_count<? OR s.row_count!="
            "(SELECT COUNT(*) FROM eod_bhavcopy e WHERE e.trade_date=s.trade_date)",
            (EOD_MIN_ROWS,),
        ).fetchone()[0]
        untracked = conn.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT e.trade_date FROM eod_bhavcopy e "
            "LEFT JOIN eod_sessions s ON s.trade_date=e.trade_date WHERE s.trade_date IS NULL)"
        ).fetchone()[0]
    except HTTPException:
        raise
    except sqlite3.Error as exc:
        raise HTTPException(409, "EOD verification metadata is malformed") from exc
    if bad or untracked:
        raise HTTPException(409, "EOD database contains incomplete or unverified sessions")


@app.get("/v1/eod", dependencies=[Depends(auth)], tags=["EOD"], summary="Page verified NSE EQ EOD rows")
def eod(
    after_date: str = "",
    after_symbol: str = "",
    start: str | None = None,
    end: str | None = None,
    symbol: str | None = None,
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
):
    """Return verified NSE EQ rows after the `(trade_date, symbol)` cursor; fail closed on unverified data."""
    for name, value in (("after_date", after_date), ("start", start), ("end", end)):
        if value and not DATE_RE.fullmatch(value):
            raise HTTPException(400, f"{name} must be YYYY-MM-DD")
    if start and end and start > end:
        raise HTTPException(400, "start must not be after end")
    if not EOD_DB_PATH.exists():
        raise HTTPException(404, "EOD database not found")
    conn = connect(EOD_DB_PATH, readonly=True)
    try:
        require_verified_eod(conn)
        where, args = [], []
        if start:
            where.append("trade_date>=?")
            args.append(start)
        if end:
            where.append("trade_date<=?")
            args.append(end)
        if symbol:
            where.append("symbol=?")
            args.append(symbol.upper())
            where.append("trade_date>?")
            args.append(after_date)
        else:
            where.append("(trade_date>? OR (trade_date=? AND symbol>?))")
            args.extend((after_date, after_date, after_symbol.upper()))
        sql = (
            "SELECT * FROM eod_bhavcopy"
            + (" WHERE " + " AND ".join(where) if where else "")
            + " ORDER BY trade_date,symbol LIMIT ?"
        )
        rows = [dict(r) for r in conn.execute(sql, (*args, limit))]
        nxt = (
            {"trade_date": rows[-1]["trade_date"], "symbol": rows[-1]["symbol"]}
            if rows
            else {"trade_date": after_date, "symbol": after_symbol}
        )
        return {"source": SOURCE, "rows": rows, "next_after": nxt, "count": len(rows)}
    finally:
        conn.close()


@app.get(
    "/v1/sessions/{day}/file",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Download a finalized SQLite session",
)
def session_file(day: str):
    """Download the finalized gzip if one is published, otherwise the verified standalone SQLite file."""
    p, gz = session_paths(day)
    if not p.exists() and not gz.exists():
        raise HTTPException(404, "session not found")
    sidecar = p.with_suffix(".manifest.json")
    if not sidecar.exists():
        raise HTTPException(
            409, "session has not been atomically published; use incremental endpoints or snapshot"
        )
    m = read_manifest(sidecar)
    if not m.get("finalized"):
        raise HTTPException(409, "session is not finalized")
    if p.exists():
        try:
            conn = connect(p, readonly=True)
            try:
                db_finalized = scalar(conn, "SELECT COALESCE(MAX(finalized),0) FROM session_meta")
            finally:
                conn.close()
        except sqlite3.Error:
            raise HTTPException(409, "session database is unreadable or corrupt")
        if not db_finalized:
            raise HTTPException(409, "database was reopened after finalization; wait for a new manifest")
    use_gz = gz.exists() and m.get("gzip_file") == gz.name and bool(m.get("gzip_sha256"))
    return (
        verified_download(gz, m.get("gzip_sha256"), m.get("gzip_size_bytes"))
        if use_gz
        else verified_download(p, m.get("sha256"), m.get("size_bytes"))
    )


@app.get(
    "/v1/sessions/{day}/parquet/{kind}",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Download a verified Parquet artifact",
)
def parquet_file(day: str, kind: str):
    """Download one Parquet artifact listed in the finalized manifest, after verifying its checksum.

    `kind` is one of ticks, depth, summary_1m, feed_events, session_meta or price_bands.
    """
    if kind not in PARQUET_KINDS:
        raise HTTPException(400, "kind must be one of " + ", ".join(PARQUET_KINDS))
    p, _ = session_paths(day)
    sidecar = p.with_suffix(".manifest.json")
    if not sidecar.exists():
        raise HTTPException(404, "finalized manifest not found")
    parquet = read_manifest(sidecar).get("parquet") or {}
    if not isinstance(parquet, dict):
        raise ManifestError(f"manifest {sidecar.name} is unreadable or corrupt")
    meta = parquet.get(kind)
    if not meta:
        raise HTTPException(404, "Parquet artifact not available")
    if not isinstance(meta, dict) or not isinstance(meta.get("file"), str) or not Path(meta["file"]).name:
        raise ManifestError(f"manifest {sidecar.name} is unreadable or corrupt")
    artifact = RECORDINGS_DIR / Path(meta["file"]).name
    return verified_download(artifact, meta.get("sha256"), meta.get("size_bytes"))


@app.post(
    "/v1/sessions/{day}/snapshot",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Create a consistent live SQLite snapshot",
)
def create_snapshot(day: str):
    """Create an integrity-checked, self-contained backup of the live session DB and its checksum record."""
    src = db_path(day)
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    dst = SNAPSHOT_DIR / f"{FILE_PREFIX}{day}.snapshot.db"
    with SNAPSHOT_LOCK:
        fd, tmp_name = tempfile.mkstemp(prefix=dst.name + ".", suffix=".tmp", dir=SNAPSHOT_DIR)
        os.close(fd)
        tmp = Path(tmp_name)
        try:
            source = connect(src, readonly=True)
            target = sqlite3.connect(tmp)
            try:
                source.backup(target)
                status = target.execute("PRAGMA integrity_check").fetchone()[0]
                if status != "ok":
                    raise HTTPException(409, f"session database is corrupt: {status}")
                # No -wal/-shm needed, as for finalize.
                if target.execute("PRAGMA journal_mode=DELETE").fetchone()[0].lower() != "delete":
                    raise RuntimeError("could not switch the snapshot to rollback-journal mode")
            finally:
                target.close()
                source.close()
            fsync_file(tmp)
            # Hash the temp file, so the record describes exactly the file moved into place below.
            result = {
                "source": SOURCE,
                "date": day,
                "file": dst.name,
                "size_bytes": tmp.stat().st_size,
                "sha256": sha256(tmp),
            }
            os.replace(tmp, dst)
            fsync_directory(dst.parent)
            # GET checks the download against this record, as for finalized artifacts.
            atomic_json(snapshot_record(dst), result)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
    return result


@app.get(
    "/v1/sessions/{day}/snapshot",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Download the latest live snapshot",
)
def get_snapshot(day: str):
    """Download the latest snapshot of the session after verifying it against its checksum record."""
    if not DATE_RE.fullmatch(day):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    p = SNAPSHOT_DIR / f"{FILE_PREFIX}{day}.snapshot.db"
    # POST replaces the file and then its record. Reading the record and pinning the file under the
    # lock keeps the two matched; the slow hash runs outside it, so GETs never block each other.
    if not SNAPSHOT_LOCK.acquire(blocking=False):
        raise HTTPException(503, "a snapshot is being created; retry shortly", headers={"Retry-After": "5"})
    try:
        try:
            record = json.loads(snapshot_record(p).read_text())
            if not isinstance(record, dict):
                raise ValueError("snapshot record is not a JSON object")
        except (OSError, ValueError):
            raise HTTPException(404, "no verified snapshot for this date; create one with POST")
        try:
            fd = open_nofollow(p.name, SNAPSHOT_DIR)
        except OSError:
            raise HTTPException(409, "snapshot is missing, unsafe, or a symlink")
    finally:
        SNAPSHOT_LOCK.release()
    return verified_download(p, record.get("sha256"), record.get("size_bytes"), fd=fd)


def snapshot_record(snapshot: Path) -> Path:
    """Return the path of a snapshot's checksum record: `<name>.snapshot.json`."""
    return snapshot.with_suffix(".json")


# --- Archive And CLI ---


def digest(path: Path) -> str:
    return sha256(path)


def managed_file(root: Path, path: Path) -> bool:
    """True only for an existing regular file directly under `root` that is not a symlink."""
    try:
        resolved_root = root.resolve(strict=True)
        candidate = Path(path)
        if candidate.parent.resolve(strict=True) != resolved_root or candidate.is_symlink():
            return False
        resolved = candidate.resolve(strict=True)
        info = candidate.stat(follow_symlinks=False)
        return resolved == resolved_root / candidate.name and stat.S_ISREG(info.st_mode)
    except (FileNotFoundError, OSError, RuntimeError):
        return False


def _db_has_table(db: Path, table: str) -> bool:
    # immutable=1 reads the verified finalized file without creating -wal or -shm files.
    conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        return (
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            is not None
        )
    finally:
        conn.close()


def same_size(recorded, path: Path) -> bool:
    """True when `recorded` is a byte count (an int, not a bool) equal to the file's size."""
    return isinstance(recorded, int) and not isinstance(recorded, bool) and recorded == path.stat().st_size


def _verified_archive(recordings: Path, db: Path) -> dict | None:
    """Return the manifest if the DB and every Parquet artifact match its sizes and SHA-256s, else None.

    Any error counts as unverified, so archive keeps the SQLite file (fail closed).
    """
    required = ["ticks", "depth", "summary_1m", "feed_events", "session_meta"]
    manifest_path = db.with_suffix(".manifest.json")
    if not managed_file(recordings, db) or not managed_file(recordings, manifest_path):
        return None
    try:
        manifest = json.loads(manifest_path.read_text())
        if not isinstance(manifest, dict) or not manifest.get("finalized") or manifest.get("file") != db.name:
            return None
        if not same_size(manifest.get("size_bytes"), db):
            return None
        if not same_text(manifest.get("sha256", ""), digest(db)):
            return None
        # A DB finalized without a price_bands table lists five artifacts; a DB that has the
        # table must also have its Parquet copy.
        if _db_has_table(db, "price_bands"):
            required.append("price_bands")
        parquet = manifest.get("parquet") or {}
        if not isinstance(parquet, dict) or set(required) - set(parquet):
            return None
        for kind in required:
            meta = parquet[kind]
            if not isinstance(meta, dict):
                return None
            name = meta.get("file")
            if not isinstance(name, str) or Path(name).name != name:
                return None
            artifact = recordings / name
            if not managed_file(recordings, artifact):
                return None
            if not same_size(meta.get("size_bytes"), artifact):
                return None
            if not same_text(meta.get("sha256", ""), digest(artifact)):
                return None
        return manifest
    except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error):
        return None


def prune_snapshots(snapshots: Path, cutoff: dt.date):
    """Delete managed live snapshots, with their checksum records, dated before `cutoff`."""
    if not snapshots.is_dir():
        return
    for snap in sorted(snapshots.glob("*_full_????-??-??.snapshot.db")):
        try:
            day = dt.date.fromisoformat(snap.name[-22:-12])
        except ValueError:
            continue
        if day < cutoff and managed_file(snapshots, snap):
            try:
                snap.unlink()
                snapshot_record(snap).unlink(missing_ok=True)
                print("PRUNED snapshot", snap.name)
            except OSError as exc:
                # Snapshots are disposable copies, so a failure here does not stop archiving SQLite files.
                print("KEEP snapshot", snap.name, type(exc).__name__)


def archive_old(recordings: Path, keep_days: int = 5):
    """Delete SQLite sessions older than `keep_days` whose finalized artifacts verify; keep the rest.

    Snapshots before the same cutoff are pruned first. Only the .db and its -wal/-shm files go;
    the manifest and Parquet files stay.
    """
    recordings = recordings.resolve()
    cutoff = dt.datetime.now(IST).date() - dt.timedelta(days=keep_days)
    prune_snapshots(Path(os.environ.get("SNAPSHOT_DIR", str(recordings / "snapshots"))), cutoff)
    for db in sorted(recordings.glob("*_full_????-??-??.db")):
        try:
            day = dt.date.fromisoformat(db.stem[-10:])
        except ValueError:
            continue
        if day >= cutoff:
            continue
        if _verified_archive(recordings, db) is None:
            print("KEEP unverified archive", db.name)
            continue
        try:
            lock = SessionLock(db).acquire()
        except BlockingIOError:
            print("KEEP active", db.name)
            continue
        try:
            # Verify again while holding the session lock, which closes the check/use race.
            # Any doubt leaves the SQLite file in place.
            if _verified_archive(recordings, db) is None:
                print("KEEP archive changed", db.name)
                continue
            db.unlink()
            Path(str(db) + "-wal").unlink(missing_ok=True)
            Path(str(db) + "-shm").unlink(missing_ok=True)
            fsync_directory(recordings)
            print("ARCHIVED", db.name)
        finally:
            lock.close()


def finalize_pending(recordings: Path, prefix: str):
    """Finalize every session that has no manifest, skipping sessions a recorder still holds.

    Raises RuntimeError when any session fails, so the scheduled job reports an error.
    """
    done = 0
    failed = 0
    for db in sorted(recordings.glob(f"{prefix}????-??-??.db")):
        if db.with_suffix(".manifest.json").exists():
            continue
        try:
            print(json.dumps(finalize(db, False, True), indent=2))
            done += 1
        except BlockingIOError:
            print("SKIP active", db.name)
        except Exception as exc:
            failed += 1
            print("FAILED", db.name, repr(exc))
    if not done:
        print("No inactive session was finalized")
    if failed:
        raise RuntimeError(f"{failed} session(s) failed finalization")


def cli():
    """Command-line entry: `finalize DB`, `finalize-today RECORDINGS --prefix P`, `archive RECORDINGS`."""
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("finalize")
    f.add_argument("db", type=Path)
    f.add_argument("--parquet", action="store_true", default=True)
    f.add_argument("--gzip", action="store_true")
    ft = sub.add_parser("finalize-today")
    ft.add_argument("recordings", type=Path)
    ft.add_argument("--prefix", required=True)
    a = sub.add_parser("archive")
    a.add_argument("recordings", type=Path)
    a.add_argument("--keep-days", type=int, default=5)
    x = p.parse_args()
    if x.cmd == "finalize":
        print(json.dumps(finalize(x.db, x.gzip, x.parquet), indent=2))
    elif x.cmd == "finalize-today":
        finalize_pending(x.recordings, x.prefix)
    else:
        archive_old(x.recordings, x.keep_days)


if __name__ == "__main__":
    cli()

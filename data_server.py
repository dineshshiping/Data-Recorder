#!/usr/bin/env python3
"""Shared storage, summaries, export and read-only API for the full-depth market-data recorders.

Holds the SQLite session schema (ticks, depth5, price_bands, depth_summary_1m, summary_publication,
feed_events, session_meta), the batched writer with one-minute summaries, Parquet/Zstd export,
finalize, archive and the bearer-authenticated FastAPI app.
CLI: `python data_server.py finalize|finalize-today|archive ...`; API: `uvicorn data_server:app`.
Raw rows are stored losslessly; finalize, downloads and archive fail closed on unverified artifacts.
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
from fastapi.responses import StreamingResponse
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

SCHEMA_VERSION = 2  # version 2 has ticks.last_traded_qty and the price_bands table


# --- Value Parsing ---

MAX_SQLITE_INT = 2**63 - 1
MAX_BAND_PRICE = 1e9  # rupees; far above any NSE price, so larger values are corrupt data, not limits


def optional_qty(value) -> int | None:
    """Return a per-packet quantity (such as LTQ) as sent by the broker, or None when absent or malformed.

    None is stored as NULL; a missing value is never replaced by an earlier packet's value.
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
    # Out-of-range values would make the SQLite insert fail and block every later flush.
    return qty if 0 <= qty <= MAX_SQLITE_INT else None


def finite_float(value) -> float | None:
    """Return `value` as a finite float, or None when it is malformed, NaN or infinite."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def sqlite_int(value) -> int | None:
    """Return `value` as an integer SQLite can store (fractions truncate), or None when it cannot.

    NaN, infinity, malformed strings and values outside the signed 64-bit range give None, so a
    single corrupt packet can never make an insert fail and block every later flush.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        number = value
    else:
        parsed = finite_float(value)
        if parsed is None or abs(parsed) > MAX_SQLITE_INT:
            return None
        number = int(parsed)
    return number if -MAX_SQLITE_INT <= number <= MAX_SQLITE_INT else None


def band_paise(value) -> int | None:
    """Return a circuit price in integer paise, or None when the packet did not carry one.

    0, negative and malformed values mean "not sent". Paise avoid float noise in comparisons.
    """
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(price) or not 0 < price < MAX_BAND_PRICE:
        return None
    return int(round(price * 100))


# --- Depth Normalisation ---

ZERO_LEVEL = {"price": 0.0, "qty": 0, "orders": 0}


def _value(item: Any, *names: str, default=0):
    """Return the first present key or attribute from `names`; brokers name the same field differently."""
    for name in names:
        if isinstance(item, dict) and name in item:
            return item.get(name)
        if hasattr(item, name):
            return getattr(item, name)
    return default


def _level_value(raw, integer: bool):
    """Absent (None or "") means an empty level and gives 0; a malformed value gives None."""
    if raw is None or raw == "":
        return 0 if integer else 0.0
    return sqlite_int(raw) if integer else finite_float(raw)


def normalize_levels(items: Iterable[Any] | None, price_divisor: float = 1.0) -> list[dict]:
    """Return exactly five levels, padded with zero levels.

    Prices are divided by `price_divisor` (100 for feeds that send paise). A malformed, NaN,
    infinite or out-of-range value is stored as None (NULL) and makes the book invalid, instead
    of dropping the whole packet.
    """
    out = []
    for item in list(items or [])[:5]:
        price = _level_value(_value(item, "price", default=0), integer=False)
        qty = _level_value(_value(item, "quantity", "qty", default=0), integer=True)
        orders = _level_value(_value(item, "orders", "no of orders", "num_of_orders", default=0), integer=True)
        out.append({"price": None if price is None else price / price_divisor, "qty": qty, "orders": orders})
    while len(out) < 5:
        out.append(dict(ZERO_LEVEL))
    return out


def _side_valid(levels: list[dict]) -> bool:
    """One side is valid when level 1 has a price, prices are a gap-free prefix, and empty levels are empty."""
    seen_empty = False
    for x in levels:
        values = (x["price"], x["qty"], x["orders"])
        if any(v is None or isinstance(v, bool) or not math.isfinite(v) for v in values):
            return False
        if x["price"] < 0 or x["qty"] < 0 or x["orders"] < 0:
            return False
        if x["price"] == 0:
            if x["qty"] or x["orders"]:
                return False  # quantity or orders at no price: malformed level
            seen_empty = True
        elif seen_empty:
            return False  # a priced level after an empty one: the book has a gap
    return bool(levels) and levels[0]["price"] > 0


def validate_book(bids: list[dict], asks: list[dict]) -> bool:
    """True when every value is present and non-negative, both sides start at level 1 without gaps,
    each side is ordered and bid < ask."""
    if not _side_valid(bids) or not _side_valid(asks):
        return False
    bp = [x["price"] for x in bids if x["price"] > 0]
    ap = [x["price"] for x in asks if x["price"] > 0]
    if any(bp[i] < bp[i + 1] for i in range(len(bp) - 1)):
        return False
    if any(ap[i] > ap[i + 1] for i in range(len(ap) - 1)):
        return False
    return bp[0] < ap[0]


def _optional_total(raw) -> tuple[int | None, bool]:
    """Return (stored value, valid) for a total buy/sell quantity; absent is valid, malformed is not."""
    if raw is None or raw == "":
        return None, True
    value = sqlite_int(raw)
    return value, value is not None and value >= 0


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
    """Build the depth dict stored with a tick.

    An invalid book (crossed, one-sided, gapped, negative or malformed values or totals) is still
    stored, with `book_valid=0`. Malformed metadata (exchange time, sequence) is stored as NULL.
    """
    raw_bids, raw_asks = list(bids or []), list(asks or [])
    b = normalize_levels(raw_bids, price_divisor)
    a = normalize_levels(raw_asks, price_divisor)
    levels = max(min(len(raw_bids), 5), min(len(raw_asks), 5))
    tbq, tbq_valid = _optional_total(total_buy_qty)
    tsq, tsq_valid = _optional_total(total_sell_qty)
    return {
        "receive_ts": float(receive_ts),
        "exchange_ts": finite_float(exchange_ts) if exchange_ts else None,
        "segment": segment,
        "symbol": symbol,
        "token": str(token) if token is not None else None,
        "sequence_number": sqlite_int(sequence_number),
        "levels_received": int(levels),
        "nonzero_bid_levels": sum((x["price"] or 0) > 0 for x in b),
        "nonzero_ask_levels": sum((x["price"] or 0) > 0 for x in a),
        "total_buy_qty": tbq,
        "total_sell_qty": tsq,
        "book_valid": int(tbq_valid and tsq_valid and validate_book(b, a)),
        "bids": b,
        "asks": a,
    }


def flatten_depth(event_id: int, depth: dict) -> tuple:
    """Return a depth5 row in DEPTH_FIELDS order."""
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
    """Nearest-rank 90th percentile, or None for no values."""
    if not values:
        return None
    x = sorted(values)
    return x[min(len(x) - 1, math.ceil(0.9 * len(x)) - 1)]


def book_metrics(depth):
    """Return spread (bps), top-5 bid/ask value, imbalance and avg order sizes; None for an invalid book."""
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
    """Running totals of one symbol for one minute."""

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
    """Open aggregate of one symbol plus the last valid book and quote for change and aggressor counts."""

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

    Summaries are derived data; the raw ticks and depth5 rows stay authoritative. Book metrics are
    weighted by the seconds a valid book was active. A gap or an invalid book clears the baseline,
    so no quote or book state is carried across it.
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
        """Set the baseline a symbol's next minute starts from; an invalid book seeds no quote."""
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
        # Never move the cursor backwards: an out-of-order packet must not let
        # the same seconds be counted twice.
        st.last_ts = max(st.last_ts, end)

    @staticmethod
    def _changes(old, new, side):
        """Count changed levels, same-price quantity decreases and same-price refills on one side."""
        if not old or not new:
            return 0, 0, 0
        updates = decreases = refills = 0
        for a, b in zip(old[side], new[side]):
            if (a["price"], a["qty"], a["orders"]) != (b["price"], b["qty"], b["orders"]):
                updates += 1
            # A smaller quantity at the same price is a cancel or an execution; the feed does not say which.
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
        # A valid baseline book counts as active from the minute start to the first packet.
        # A baseline cleared by a gap or an invalid book has no metrics and adds no time.
        self._weight(st, ts)
        self.states[key] = st
        return st

    def roll(self, before_minute: int) -> list[tuple]:
        """Close every aggregate older than `before_minute`, so a minute is published for all symbols."""
        out = []
        for key, st in list(self.states.items()):
            if st.agg.minute < before_minute:
                self._weight(st, st.agg.minute + 60)
                out.append(self._finish(key, st))
                del self.states[key]
        return out

    def add(self, eid: int, event: dict) -> list[tuple]:
        """Aggregate one tick (with optional `_depth`) and return the rows of any minute it closed."""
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
                # The raw packet is still stored, but an invalid or crossed book never
                # feeds time weighting, update counts or aggressor inference.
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
            # A tick without depth may update a valid quote, but it cannot revive
            # a quote cleared by a crossed book or a gap.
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
        """Stop weighting at a disconnect and clear every quote and depth baseline."""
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
                self._weight(st, until_ts)
                st.last_metrics = None
                st.last_depth = None
                st.last_bid = st.last_ask = 0
                st.last_ts = until_ts
        # A reconnect must never compare a new book or trade with pre-gap state,
        # including when the disconnect closed and removed the prior minute.
        for key, cum_vol in cumulative.items():
            self.baselines[key] = (cum_vol, 0, 0, None, None, False, True)
        return out

    def _finish(self, key, st):
        """Return the SUMMARY_FIELDS row.

        `missing_data_flag` is 1 after a gap, for a minute without packets, and for a
        non-index symbol observed for less than 45 seconds.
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
        """Close every open aggregate at `until_ts` and return the rows."""
        out = []
        for key, st in list(self.states.items()):
            self._weight(st, until_ts)
            out.append(self._finish(key, st))
            del self.states[key]
        return out


def merge_summary(old: tuple, new: tuple) -> tuple:
    """Merge two partial rows of the same minute and symbol, as written around a same-minute restart.

    Counts and volumes add up, time averages are weighted by observed seconds, and the merged
    row is flagged as missing data.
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
        # Two partial p90s cannot give the exact combined p90; NULL is safer than a wrong number.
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
    """Exclusive flock on `<db>.lock`, so recorder, finalize and archive never work on one session at once.

    The recorder holds it for its whole life. Non-blocking by default: a held lock raises BlockingIOError.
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
    """Open a session DB read-only, or for writing with WAL and synchronous=FULL (durable commits)."""
    path = str(path)
    if readonly:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


# Idle publication waits longer than the slowest feed-outage detector (Kotak/Angel
# 15 s + 5 s poll, OpenAlgo 30 s). A minute in which the feed died is therefore still
# open when DISCONNECT arrives and gets `missing_data_flag=1` instead of being
# published as fully observed. A live feed publishes sooner through the event-time roll.
SUMMARY_IDLE_GRACE_SEC = float(os.getenv("SUMMARY_IDLE_GRACE_SEC", "40"))


def is_listed_holiday(data_dir: str | Path, day: dt.date) -> bool:
    """True when `day` is listed in data/nse_holidays.txt (YYYY-MM-DD per line)."""
    path = Path(data_dir) / "nse_holidays.txt"
    if not path.exists():
        return False
    listed = {line.split("#", 1)[0].strip() for line in path.read_text(encoding="utf-8").splitlines()}
    return day.isoformat() in listed


# --- Broker Login Guard ---

# Exit status of a recorder that stopped because the broker refused its credentials.
# install.sh sets RestartPreventExitStatus to this value, so systemd does not retry.
AUTH_REJECTED_EXIT = 78  # EX_CONFIG
MAX_REJECTED_LOGINS_PER_DAY = int(os.getenv("MAX_REJECTED_LOGINS_PER_DAY", "2"))


class AuthRejected(RuntimeError):
    """The broker answered and refused the login; another try could lock the account."""


class LoginGuard:
    """Count broker-rejected logins per IST day in a small state file, across process restarts.

    Only logins the broker answered and refused count; network errors and timeouts do not.
    The count resets on a successful login, on a new day, and when `.env` changes (the
    operator fixed the credentials).
    """

    def __init__(self, state_path: str | Path, env_path: str | Path, limit: int = MAX_REJECTED_LOGINS_PER_DAY):
        self.path = Path(state_path)
        self.env_path = Path(env_path)
        self.limit = limit

    def _key(self) -> dict:
        try:
            env_mtime = self.env_path.stat().st_mtime_ns
        except OSError:
            env_mtime = None
        return {"date": dt.datetime.now(IST).date().isoformat(), "env_mtime_ns": env_mtime}

    def _load(self) -> int:
        try:
            state = json.loads(self.path.read_text())
        except (OSError, ValueError):
            return 0
        if not isinstance(state, dict) or any(state.get(k) != v for k, v in self._key().items()):
            return 0
        rejections = state.get("rejections")
        return rejections if isinstance(rejections, int) and rejections > 0 else 0

    def _save(self, rejections: int) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps({**self._key(), "rejections": rejections}))
        os.replace(tmp, self.path)

    def check(self) -> None:
        """Raise AuthRejected when today's limit of refused logins is used up."""
        count = self._load()
        if count >= self.limit:
            raise AuthRejected(
                f"broker refused {count} login(s) today; not trying again to avoid an account lock. "
                f"Fix the credentials in {self.env_path} (saving the file re-enables login), then start the recorder"
            )

    def rejected(self) -> int:
        count = self._load() + 1
        self._save(count)
        return count

    def succeeded(self) -> None:
        if self._load():
            self._save(0)


def summary_closed_before(conn: sqlite3.Connection) -> int:
    """Return the committed publication watermark (0 if absent); minutes below it are immutable."""
    try:
        row = conn.execute("SELECT closed_before FROM summary_publication WHERE id=1").fetchone()
    except sqlite3.OperationalError:
        return 0
    return int(row[0]) if row else 0


def migrate_schema(conn: sqlite3.Connection) -> bool:
    """Create missing tables and add missing columns to a session DB; existing rows are never rewritten.

    Returns True when a schema-1 DB was upgraded (LTQ column added).
    """
    conn.executescript(SCHEMA_SQL)
    meta_cols = {r[1] for r in conn.execute("PRAGMA table_info(session_meta)")}
    if "summary_count" not in meta_cols:
        conn.execute("ALTER TABLE session_meta ADD COLUMN summary_count INTEGER NOT NULL DEFAULT 0")
    tick_cols = {r[1] for r in conn.execute("PRAGMA table_info(ticks)")}
    upgraded = "last_traded_qty" not in tick_cols
    if upgraded:
        # Existing rows keep NULL: their LTQ was never recorded.
        conn.execute("ALTER TABLE ticks ADD COLUMN last_traded_qty INTEGER")
    conn.execute(
        "UPDATE session_meta SET schema_version=? WHERE schema_version<?", (SCHEMA_VERSION, SCHEMA_VERSION)
    )
    conn.commit()
    return upgraded


class FullDepthWriter:
    """Batched writer for one session DB; a tick and its five-level book share one event ID.

    Holds the SessionLock until close(). Each flush commits raw rows, closed summaries and
    the summary watermark in one transaction.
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
        self.recovery_only = recovery_only  # finalize-time rebuild: keep the real recording end time
        self.lock = SessionLock(self.path).acquire()
        # Appending makes any finalized artifact of this session stale, so drop its manifest first.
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
        # Last stored band per (segment, symbol) in paise, so a restart never repeats a row.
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
        self.unstorable_ticks = 0
        if upgraded:
            # Marks where this DB starts storing LTQ and bands; the first band row
            # after it means "first seen here", not the true session start.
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
        """Rebuild a make_depth() dict from a ticks/depth5 join row; None when the tick had no depth."""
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
        """Advance the event-time watermark, close older minutes together, then aggregate."""
        minute = int(float(event["ts"]) // 60) * 60
        if minute > self.closed_before:
            self.summary_buf.extend(self.summary.roll(minute))
            self.closed_before = minute
        elif float(event["ts"]) < self.closed_before:
            # A packet whose receive clock moved backwards cannot reopen an
            # already-published minute. Raw rows keep their true timestamp.
            event = dict(event, ts=float(self.closed_before))
        self.summary_buf.extend(self.summary.add(eid, event))

    def idle(self, now: float | None = None) -> None:
        """Close minutes that ended while the feed queue was empty, then flush."""
        current = time.time() if now is None else now
        minute = int((current - SUMMARY_IDLE_GRACE_SEC) // 60) * 60
        if minute > self.closed_before:
            self.summary_buf.extend(self.summary.roll(minute))
            self.closed_before = minute
        self.flush()

    def _recover_recent_summaries(self):
        """Rebuild every unpublished minute from committed raw rows, as needed after a hard crash.

        Ends with a RESTART_GAP at the last committed packet, so new packets start from a cleared baseline.
        """
        max_ts = self.conn.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
        if max_ts is None:
            return
        if self.closed_before:
            # Published minutes are immutable; every open aggregate lies at or after the watermark.
            start = self.closed_before
        else:
            start = int(float(self.conn.execute("SELECT MIN(ts) FROM ticks").fetchone()[0]) // 60) * 60
        self.conn.execute("DELETE FROM depth_summary_1m WHERE minute_ts>=?", (start,))
        # Replay by event ID, not timestamp: a packet received after a backward
        # clock step has ts < start but belongs to an open (clamped) minute. Every
        # event after the last one in a published row is unpublished, even when no
        # packet with ts >= start arrived before the crash.
        published_last = self.conn.execute(
            "SELECT MAX(last_event_id) FROM depth_summary_1m WHERE minute_ts<?", (start,)
        ).fetchone()[0]
        if published_last is not None:
            first_open_id = int(published_last) + 1
        else:
            first_open_id = self.conn.execute("SELECT MIN(id) FROM ticks WHERE ts>=?", (start,)).fetchone()[0]
            first_open_id = int(first_open_id) if first_open_id is not None else self.next_id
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
        # Seed each symbol from its last row before the replay; a book older than the last gap is stale.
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
            # A gap stamped at a packet time starts after that packet.
            while di < len(disconnects) and disconnects[di] < r["ts"]:
                self.summary_buf.extend(self.summary.pause(disconnects[di]))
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
            self.summary_buf.extend(self.summary.pause(disconnects[di]))
            di += 1
        # A process restart creates an unknown interval after the last committed
        # packet. Stop weighting at that packet and require a fresh valid book.
        # The event is stamped at the gap start so a later replay pauses there.
        restart_ts = time.time()
        self.summary_buf.extend(self.summary.pause(float(max_ts)))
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

        Non-TICK events become feed_events rows and return None; DISCONNECT also pauses the summaries.
        """
        typ = event.get("type")
        if typ != "TICK":
            if typ == "DISCONNECT":
                self.summary_buf.extend(self.summary.pause(float(event.get("ts") or time.time())))
            self.add_feed_event(
                typ or "UNKNOWN", event.get("ts", time.time()), event.get("gap_sec"), event.get("message")
            )
            return None
        event = self._storable_tick(event)
        if event is None:
            return None
        eid = self.next_id
        self.next_id += 1
        row = (
            eid,
            float(event["ts"]),
            event["segment"],
            event["symbol"],
            event["ltp"],
            event["cum_vol"],
            event["atp"],
            event["best_bid"],
            event["best_ask"],
            event["oi"],
            event["prev_close"],
            event["day_high"],
            event["day_low"],
            optional_qty(event.get("last_traded_qty")),
        )
        self.tick_buf.append(row)
        self._band_add(eid, event)
        if event.get("_depth") is not None:
            self.depth_buf.append(flatten_depth(eid, event["_depth"]))
        self._summary_add(eid, event)
        if len(self.tick_buf) >= self.flush_size or time.monotonic() - self.last_flush >= self.flush_sec:
            self.flush()
        return eid

    def _storable_tick(self, event: dict) -> dict | None:
        """Return a copy of a TICK with values SQLite can always store, or None to skip it.

        A NaN would become NULL in a NOT NULL column, and an integer above 2**63-1 cannot be bound;
        either would fail every later flush and stop the recorder. A tick without a finite LTP or a
        storable cumulative volume is skipped; other fields that cannot be stored become 0, the
        recorders' value for "not sent". Both cases are reported as FEED_WARNING rows.
        """
        ltp = finite_float(event.get("ltp"))
        cum_vol = sqlite_int(event.get("cum_vol") or 0)
        if ltp is None or cum_vol is None or cum_vol < 0:
            self._unstorable(event, "tick skipped: ltp or cum_vol is not storable")
            return None
        clean = dict(event, ltp=ltp, cum_vol=cum_vol)
        replaced = []
        for name in ("atp", "best_bid", "best_ask", "prev_close", "day_high", "day_low", "oi"):
            raw = event.get(name) or 0
            value = sqlite_int(raw) if name == "oi" else finite_float(raw)
            if value is None:
                replaced.append(name)
                value = 0 if name == "oi" else 0.0
            clean[name] = value
        if replaced:
            self._unstorable(event, f"stored 0 for unstorable {','.join(replaced)}")
        return clean

    def _unstorable(self, event: dict, what: str) -> None:
        """Count a malformed tick; the first 20 and then every 1000th become FEED_WARNING rows."""
        self.unstorable_ticks += 1
        n = self.unstorable_ticks
        if n <= 20 or n % 1000 == 0:
            self.add_feed_event(
                "FEED_WARNING",
                event.get("ts") or time.time(),
                message=f"malformed tick #{n} {event.get('segment')}:{event.get('symbol')}: {what}"[:500],
            )

    def _band_add(self, eid: int, event: dict) -> None:
        """Store a circuit band only for the first valid value and on a real change.

        0/None/invalid values mean the packet did not carry a band and are never
        treated as a change. Comparison is in integer paise to ignore float noise.
        Indices have no circuit limits.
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
        """Commit every buffer and the watermark in one transaction."""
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
                # Same transaction as the closed rows: the API never sees a
                # watermark ahead of the summaries it promises are complete.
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
        """Flush and close the session.

        `publish_open=True` (end of day, finalize recovery) publishes the minute the
        recorder stopped in. A mid-session exit passes False: the partial minute is
        written above the watermark, and the restarted writer rebuilds it from raw
        rows together with its new packets instead of shifting them to a later minute.
        """
        try:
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
                # Finalize-time rebuild: the recording really ended at its last packet.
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
    """fsync a directory, so a rename inside it survives a crash."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def arrow_schema(conn: sqlite3.Connection, table: str) -> pa.Schema:
    """Map SQLite declared types to int64, float64 or string; NOT NULL columns become non-nullable."""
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
    """Export one table in chunks to Zstd Parquet and return its manifest entry.

    Values are copied as stored (lossless). The temp file is row-count checked and fsynced
    before the atomic rename, so `out` is either absent or complete.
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
    """Export the six session tables next to the DB and return their manifest entries."""
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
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
    """Write JSON to a temp file, fsync it and rename it into place."""
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w") as handle:
        json.dump(obj, handle, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    fsync_directory(path.parent)


def finalize(path: Path, compress: bool = False, export_parquet: bool = False) -> dict:
    """Publish a session: standalone integrity-checked DB, optional Parquet and gzip, then the manifest.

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
        # The recorder did not close cleanly: rebuild and publish its open minutes
        # from committed raw rows before freezing the session.
        FullDepthWriter(
            path,
            meta["source"],
            trade_date=meta["trade_date"],
            reopen_reason="finalize recovery after unclean shutdown",
            recovery_only=True,
        ).close(publish_open=True)
    # The recorder owns this lock for its entire life. Publishing while it is active would lose later rows.
    with SessionLock(path, blocking=False):
        # Invalidate any previous publication marker/artifact before touching same-day data.
        path.with_suffix(".manifest.json").unlink(missing_ok=True)
        Path(str(path) + ".gz").unlink(missing_ok=True)
        Path(str(path) + ".gz.tmp").unlink(missing_ok=True)
        tmp_db = path.with_name(path.name + ".finalizing")
        tmp_db.unlink(missing_ok=True)
        src = connect(path)
        try:
            # A schema-1 session gets the empty price_bands table and NULL LTQ column,
            # so every finalized session publishes the same six artifacts.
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
                src.backup(dst)  # includes committed WAL pages and creates a standalone DB
                # The backup copies the source header, which marks the file as WAL. A published
                # file must open read-only anywhere, also where no -shm file can be created.
                mode = dst.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
                if str(mode).lower() != "delete":
                    raise RuntimeError(f"standalone backup kept journal_mode={mode}")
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
            finally:
                dst.close()
            # Empty the source WAL before the rename: if the process dies between the rename and
            # the -wal unlink below, SQLite must not find old frames next to the new file.
            # Best effort: an open API reader can keep the WAL busy; wait for it only briefly.
            src.execute("PRAGMA busy_timeout=1000")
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
        # Publish manifest last: consumers never observe a finalized manifest pointing at an incomplete gzip.
        atomic_json(path.with_suffix(".manifest.json"), manifest)
        return manifest


def main():
    """Finalize one DB from the command line; the script entry point is cli()."""
    p = argparse.ArgumentParser()
    p.add_argument("db", type=Path)
    p.add_argument("--compress", action="store_true")
    p.add_argument("--parquet", action="store_true")
    a = p.parse_args()
    print(json.dumps(finalize(a.db, a.compress, a.parquet), indent=2))


# --- API ---

# One API process serves one broker's recordings; all settings come from the environment.
SOURCE = os.getenv("DATA_SOURCE", "unknown").lower()
RECORDINGS_DIR = Path(os.environ.get("RECORDINGS_DIR", "recordings")).resolve()
RECORDINGS_DIR.mkdir(parents=True, exist_ok=True)
# Downloads open artifacts relative to this descriptor with O_NOFOLLOW, so symlinks cannot redirect them.
RECORDINGS_DIR_FD = os.open(RECORDINGS_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
FILE_PREFIX = os.getenv("FILE_PREFIX", f"{SOURCE}_full_")
API_TOKEN = os.getenv("DATA_API_TOKEN", "")
SNAPSHOT_DIR = Path(os.environ.get("SNAPSHOT_DIR", str(RECORDINGS_DIR / "snapshots"))).resolve()
EOD_DB_PATH = Path(os.environ.get("EOD_DB_PATH", "data/eod.db")).resolve()
# nse_holidays.txt lives in the data directory, next to eod.db, like the recorders expect it.
HOLIDAYS_DIR = Path(os.environ.get("NSE_HOLIDAYS_DIR", str(EOD_DB_PATH.parent))).resolve()
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MAX_LIMIT = int(os.getenv("API_MAX_ROWS", "50000"))
STALE_TICK_SEC = float(os.getenv("API_STALE_TICK_SEC", "120"))
EOD_MIN_ROWS = int(os.getenv("EOD_MIN_EQ_ROWS", "1500"))
MAX_DOWNLOAD_BYTES = int(os.getenv("API_MAX_DOWNLOAD_BYTES", str(20 * 1024**3)))
DOWNLOAD_SLOTS = threading.BoundedSemaphore(int(os.getenv("API_MAX_CONCURRENT_DOWNLOADS", "2")))
SNAPSHOT_LOCK = threading.Lock()


def verified_download(path: Path, expected_sha: str | None, expected_size: int | None = None):
    """Open via dir_fd/O_NOFOLLOW, verify size and SHA-256 on that descriptor, then stream it.

    No copy is written to disk. The descriptor pins the verified inode, so a later
    rename/replacement of the path cannot change what is sent. Published artifacts
    are never rewritten in place; if an operator did so mid-stream, the consumer's
    own SHA-256 check (required by API.md) detects it.
    """
    if not expected_sha:
        raise HTTPException(409, "artifact checksum is missing from manifest")
    return _stream_regular_file(path.name, RECORDINGS_DIR_FD, expected_sha, expected_size)


def _stream_regular_file(name: str, dir_fd: int, expected_sha: str | None, expected_size: int | None = None):
    """Stream one regular file opened relative to `dir_fd` with O_NOFOLLOW, under the download limits.

    With `expected_sha`, the file is hashed on the open descriptor before the first byte is sent.
    """
    if Path(name).name != name:
        raise HTTPException(409, "artifact name is unsafe")
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dir_fd)
    except OSError:
        raise HTTPException(409, "artifact is missing, unsafe, or a symlink")
    src = os.fdopen(fd, "rb")
    info = os.fstat(src.fileno())
    if not stat.S_ISREG(info.st_mode) or (expected_size is not None and info.st_size != int(expected_size)):
        src.close()
        raise HTTPException(409, "artifact type/size does not match manifest")
    if info.st_size > MAX_DOWNLOAD_BYTES:
        src.close()
        raise HTTPException(413, "artifact exceeds configured download limit")
    if not DOWNLOAD_SLOTS.acquire(blocking=False):
        src.close()
        raise HTTPException(429, "too many concurrent artifact downloads")

    released = threading.Event()

    def release():
        # Idempotent: runs from the body, the post-response task, or garbage
        # collection, whichever comes first, so a client that disconnects before
        # streaming starts cannot leak a slot or an open descriptor.
        if not released.is_set():
            released.set()
            src.close()
            DOWNLOAD_SLOTS.release()

    try:
        if expected_sha:
            checksum = hashlib.sha256()
            remaining = info.st_size
            while remaining:
                block = src.read(min(8 * 1024 * 1024, remaining))
                if not block:
                    break
                checksum.update(block)
                remaining -= len(block)
            if remaining or not hmac.compare_digest(checksum.hexdigest(), expected_sha):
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
        "Content-Disposition": f'attachment; filename="{name}"',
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
# JSON pages are compressed; binary artifacts are streamed unchanged with their Content-Length.
app.add_middleware(
    GZipMiddleware,
    minimum_size=1000,
    exclude_content_types=(*DEFAULT_EXCLUDED_CONTENT_TYPES, "application/octet-stream"),
)


PARQUET_KINDS = ("ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands")


def auth(credentials: HTTPAuthorizationCredentials | None = Security(BEARER_SCHEME)):
    """Require the source-specific bearer token; a token shorter than 32 characters disables the API (503)."""
    if len(API_TOKEN) < 32:
        raise HTTPException(503, "DATA_API_TOKEN is not configured")
    if (
        credentials is None
        or credentials.scheme.lower() != "bearer"
        or not hmac.compare_digest(credentials.credentials, API_TOKEN)
    ):
        raise HTTPException(401, "invalid bearer token")


@app.get("/v1/help", dependencies=[Depends(auth)], tags=["Service"], summary="Show API usage and cursor help")
def api_help():
    """Return a machine-readable endpoint index, authentication rule, and durable cursor contract."""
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
    """Return the session DB path and its gzip path for a validated `YYYY-MM-DD`."""
    if not DATE_RE.fullmatch(day):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    p = RECORDINGS_DIR / f"{FILE_PREFIX}{day}.db"
    return p, Path(str(p) + ".gz")


def db_path(day: str) -> Path:
    """Return the session DB; 410 when only archived artifacts remain, 404 when the session is unknown."""
    p, gz = session_paths(day)
    if p.exists():
        return p
    if gz.exists() or p.with_suffix(".manifest.json").exists():
        raise HTTPException(410, "session SQLite is archived; download its verified Parquet artifacts")
    raise HTTPException(404, "session not found")


def scalar(conn, sql, args=()):
    return conn.execute(sql, args).fetchone()[0]


def api_manifest(payload: dict) -> dict:
    """Copy a manifest and stamp it with this API's source."""
    result = dict(payload)
    result["source"] = SOURCE
    return result


def session_manifest(path: Path) -> dict:
    """Return the published manifest, or live counts marked `finalized: False`."""
    sidecar = path.with_suffix(".manifest.json")
    if sidecar.exists():
        return api_manifest(json.loads(sidecar.read_text()))
    conn = connect(path, readonly=True)
    try:
        meta = conn.execute("SELECT * FROM session_meta ORDER BY trade_date DESC LIMIT 1").fetchone()
        ticks = scalar(conn, "SELECT COUNT(*) FROM ticks")
        depth = scalar(conn, "SELECT COUNT(*) FROM depth5")
        first_ts, last_ts = conn.execute("SELECT MIN(ts),MAX(ts) FROM ticks").fetchone()
        return {
            "source": SOURCE,
            "trade_date": meta["trade_date"] if meta else path.stem[-10:],
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "tick_count": ticks,
            "depth_count": depth,
            "first_ts": first_ts,
            "last_ts": last_ts,
            "depth_coverage_pct": meta["depth_coverage_pct"] if meta else 0,
            # Only the atomic external manifest publishes a session; the DB flag alone does not.
            "finalized": False,
        }
    finally:
        conn.close()


@app.get("/v1/health", dependencies=[Depends(auth)], tags=["Service"], summary="Get recorder health")
def health():
    """Return latest session counts, depth coverage, tick age and `ok`/`stale`/`closed`/`empty` status."""
    files = sorted(RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.db"))
    if not files:
        return {"source": SOURCE, "status": "empty", "recordings_dir": str(RECORDINGS_DIR)}
    m = session_manifest(files[-1])
    current_ts = time.time()
    age = current_ts - (m.get("last_ts") or 0)
    local_now = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30)))
    open_hm = os.getenv("FULL_DEPTH_MARKET_OPEN", "09:15")
    # Ingestion stops at market close, so staleness is judged only until then.
    close_hm = os.getenv("FULL_DEPTH_MARKET_CLOSE", "15:30")
    in_market = (
        local_now.weekday() < 5
        and open_hm <= local_now.strftime("%H:%M") < close_hm
        # The recorders do not run on a listed holiday, so silence then is not staleness.
        and not is_listed_holiday(HOLIDAYS_DIR, local_now.date())
    )
    status = "stale" if in_market and age > STALE_TICK_SEC else ("ok" if in_market else "closed")
    m.update({"status": status, "last_tick_age_sec": round(age, 1), "api_time": current_ts})
    return m


@app.get("/v1/sessions", dependencies=[Depends(auth)], tags=["Sessions"], summary="List recording sessions")
def sessions():
    """List discovered trade dates newest first; finalized sessions include checksums and Parquet metadata."""
    found = {}
    for p in RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.db"):
        try:
            found[p.stem[-10:]] = session_manifest(p)
        except (sqlite3.Error, OSError, ValueError) as exc:
            # One unreadable file must not hide every other session.
            found[p.stem[-10:]] = {
                "source": SOURCE,
                "trade_date": p.stem[-10:],
                "file": p.name,
                "finalized": False,
                "error": f"unreadable session file: {type(exc).__name__}",
            }
    for mp in RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.manifest.json"):
        try:
            m = api_manifest(json.loads(mp.read_text()))
            found[m["trade_date"]] = m
        except Exception:
            pass
    return {"source": SOURCE, "sessions": [found[k] for k in sorted(found, reverse=True)]}


@app.get(
    "/v1/sessions/{day}/manifest",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Get a session manifest",
)
def manifest(day: str):
    """Return live counts or the atomically published finalized manifest for `YYYY-MM-DD`."""
    p, gz = session_paths(day)
    sidecar = p.with_suffix(".manifest.json")
    if sidecar.exists():
        return api_manifest(json.loads(sidecar.read_text()))
    return session_manifest(db_path(day))


def page(table: str, id_col: str, day: str, after: int, limit: int, symbol: str | None):
    """Return one page of `table` with `id_col > after`, optionally for one symbol."""
    p = db_path(day)
    conn = connect(p, readonly=True)
    try:
        if (
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            is None
        ):
            # A schema-1 session has no price_bands table; nothing was recorded.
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
            columns = "*, NULL AS last_traded_qty"  # schema-1 session: same field set, value not recorded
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
    date: str, after_id: int = 0, limit: int = Query(10000, ge=1, le=MAX_LIMIT), symbol: str | None = None
):
    """Return ticks with `id > after_id`; persist `next_after` only after downstream commit."""
    return page("ticks", "id", date, after_id, limit, symbol)


@app.get(
    "/v1/depth", dependencies=[Depends(auth)], tags=["Market data"], summary="Page five-level order books"
)
def depth(
    date: str,
    after_event_id: int = 0,
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
    symbol: str | None = None,
):
    """Return five-level books with `event_id > after_event_id`; join to ticks by event ID."""
    return page("depth5", "event_id", date, after_event_id, limit, symbol)


@app.get(
    "/v1/feed-events",
    dependencies=[Depends(auth)],
    tags=["Market data"],
    summary="Page feed lifecycle events",
)
def feed_events(date: str, after_id: int = 0, limit: int = Query(5000, ge=1, le=MAX_LIMIT)):
    """Return connect, disconnect, reconnect, restart-gap, stale-feed, warning, and session events."""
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
    date: str, after_id: int = 0, limit: int = Query(5000, ge=1, le=MAX_LIMIT), symbol: str | None = None
):
    """Return circuit limits with `id > after_id`: one `session_start` row per symbol, then real changes."""
    return page("price_bands", "id", date, after_id, limit, symbol)


@app.get(
    "/v1/depth-summary",
    dependencies=[Depends(auth)],
    tags=["Market data"],
    summary="Page immutable one-minute summaries",
)
def depth_summary(
    date: str,
    after_minute_ts: int = 0,
    after_segment: str = "",
    after_symbol: str = "",
    limit: int = Query(5000, ge=1, le=MAX_LIMIT),
    symbol: str | None = None,
):
    """Return only closed-minute rows using the composite `(minute_ts, segment, symbol)` cursor."""
    conn = connect(db_path(date), readonly=True)
    try:
        # Only minutes below the writer's committed watermark are published.
        # The writer closes every symbol for a minute in the same transaction
        # that advances the watermark, so a consumed key never appears late.
        closed_before = summary_closed_before(conn)
        if closed_before == 0 and scalar(conn, "SELECT COALESCE(MAX(finalized),0) FROM session_meta"):
            # A finalized session without a watermark row: every stored row is final.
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
    """Report EOD recency and whether every stored session has matching verification metadata and counts."""
    if not EOD_DB_PATH.exists():
        return {"source": SOURCE, "status": "empty", "path": str(EOD_DB_PATH)}
    conn = connect(EOD_DB_PATH, readonly=True)
    try:
        try:
            count, sessions, first, last = conn.execute(
                "SELECT COUNT(*),COUNT(DISTINCT trade_date),MIN(trade_date),MAX(trade_date) FROM eod_bhavcopy"
            ).fetchone()
        except sqlite3.Error as exc:
            # A file without the table (created but never loaded) or an unreadable file: report, not 500.
            missing = "no such table" in str(exc).lower()
            return {
                "source": SOURCE,
                "status": "empty" if missing else "incomplete",
                "path": str(EOD_DB_PATH),
                "error": None if missing else f"unreadable EOD database: {type(exc).__name__}",
            }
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
            # Rows without loader verification metadata are not safe for
            # primary/failover decisions, even when their dates look fresh.
            incomplete = max(1, sessions)
        age = (
            (
                dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
                - dt.date.fromisoformat(last)
            ).days
            if last
            else None
        )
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
    """Raise 409 unless every EOD session has complete loader metadata and a matching row count."""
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
    """Return verified NSE EQ rows by the `(trade_date, symbol)` cursor; fail closed on unverified data."""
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
    """Download the finalized gzip when available, otherwise the verified standalone SQLite file."""
    p, gz = session_paths(day)
    if not p.exists() and not gz.exists():
        raise HTTPException(404, "session not found")
    sidecar = p.with_suffix(".manifest.json")
    if not sidecar.exists():
        raise HTTPException(
            409, "session has not been atomically published; use incremental endpoints or snapshot"
        )
    m = json.loads(sidecar.read_text())
    if not m.get("finalized"):
        raise HTTPException(409, "session is not finalized")
    if p.exists():
        conn = connect(p, readonly=True)
        try:
            db_finalized = scalar(conn, "SELECT COALESCE(MAX(finalized),0) FROM session_meta")
        finally:
            conn.close()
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
    """Download one checksum-verified Parquet artifact listed in the finalized manifest.

    `kind` is ticks, depth, summary_1m, feed_events, session_meta or price_bands.
    """
    if kind not in PARQUET_KINDS:
        raise HTTPException(400, "kind must be one of " + ", ".join(PARQUET_KINDS))
    p, _ = session_paths(day)
    sidecar = p.with_suffix(".manifest.json")
    if not sidecar.exists():
        raise HTTPException(404, "finalized manifest not found")
    meta = json.loads(sidecar.read_text()).get("parquet", {}).get(kind)
    if not meta:
        raise HTTPException(404, "Parquet artifact not available")
    artifact = RECORDINGS_DIR / Path(meta["file"]).name
    return verified_download(artifact, meta.get("sha256"), meta.get("size_bytes"))


@app.post(
    "/v1/sessions/{day}/snapshot",
    dependencies=[Depends(auth)],
    tags=["Sessions"],
    summary="Create a consistent live SQLite snapshot",
)
def create_snapshot(day: str):
    """Create an integrity-checked SQLite backup without copying live WAL/SHM files."""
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
                    raise RuntimeError(f"snapshot integrity failed: {status}")
            finally:
                target.close()
                source.close()
            # The file must be on disk before its name points at it, or a power cut can publish an empty file.
            fsync_file(tmp)
            os.replace(tmp, dst)
            fsync_directory(dst.parent)
            h = hashlib.sha256()
            with dst.open("rb") as f:
                for block in iter(lambda: f.read(8 * 1024 * 1024), b""):
                    h.update(block)
            result = {
                "source": SOURCE,
                "date": day,
                "file": dst.name,
                "size_bytes": dst.stat().st_size,
                "sha256": h.hexdigest(),
            }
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
    """Download the most recently created managed snapshot for the session."""
    if not DATE_RE.fullmatch(day):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    p = SNAPSHOT_DIR / f"{FILE_PREFIX}{day}.snapshot.db"
    if not p.exists() and not p.is_symlink():
        raise HTTPException(404, "create the snapshot first with POST")
    # Same rules as other artifacts: O_NOFOLLOW relative to the directory, regular file only,
    # size limit and download slots. The consumer checks the SHA-256 from the POST response.
    try:
        dir_fd = os.open(SNAPSHOT_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError:
        raise HTTPException(409, "snapshot directory is missing or unsafe")
    try:
        return _stream_regular_file(p.name, dir_fd, None)
    except HTTPException as exc:
        if exc.status_code == 409:
            raise HTTPException(409, "snapshot is not a regular managed file") from exc
        raise
    finally:
        os.close(dir_fd)


# --- Archive And CLI ---


def digest(path: Path) -> str:
    return sha256(path)


def managed_file(root: Path, path: Path) -> bool:
    """Accept only an existing, non-symlink regular file directly under root."""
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
    # immutable=1: read the verified finalized file without creating -wal/-shm.
    conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        return (
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            is not None
        )
    finally:
        conn.close()


def _verified_archive(recordings: Path, db: Path) -> dict | None:
    """Return the manifest when the DB and every Parquet artifact match its size and SHA-256, else None.

    Any error counts as unverified, so archive keeps the SQLite file.
    """
    required = ["ticks", "depth", "summary_1m", "feed_events", "session_meta"]
    manifest_path = db.with_suffix(".manifest.json")
    if not managed_file(recordings, db) or not managed_file(recordings, manifest_path):
        return None
    try:
        manifest = json.loads(manifest_path.read_text())
        if not manifest.get("finalized") or manifest.get("file") != db.name:
            return None
        if int(manifest.get("size_bytes", -1)) != db.stat().st_size:
            return None
        if not hmac.compare_digest(str(manifest.get("sha256", "")), digest(db)):
            return None
        # A session finalized without a price_bands table has five artifacts;
        # any DB that has the table must also have its Parquet copy.
        if _db_has_table(db, "price_bands"):
            required.append("price_bands")
        parquet = manifest.get("parquet") or {}
        if set(required) - set(parquet):
            return None
        for kind in required:
            meta = parquet[kind]
            name = meta.get("file")
            if not isinstance(name, str) or Path(name).name != name:
                return None
            artifact = recordings / name
            if not managed_file(recordings, artifact):
                return None
            if int(meta.get("size_bytes", -1)) != artifact.stat().st_size:
                return None
            if not hmac.compare_digest(str(meta.get("sha256", "")), digest(artifact)):
                return None
        return manifest
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError, sqlite3.Error):
        return None


def prune_snapshots(snapshots: Path, cutoff: dt.date):
    """Delete managed live snapshots older than the retention cutoff."""
    if not snapshots.is_dir():
        return
    for snap in sorted(snapshots.glob("*_full_????-??-??.snapshot.db")):
        try:
            day = dt.date.fromisoformat(snap.name[-22:-12])
        except ValueError:
            continue
        if day < cutoff and managed_file(snapshots, snap):
            snap.unlink()
            print("PRUNED snapshot", snap.name)


def archive_old(recordings: Path, keep_days: int = 5):
    """Delete SQLite sessions older than `keep_days` whose finalized artifacts verify; keep all others.

    Only the .db and its -wal/-shm files are removed; the manifest and Parquet files stay.
    """
    recordings = recordings.resolve()
    # Session files are named by IST trade date; the server clock may run in UTC.
    cutoff = dt.datetime.now(IST).date() - dt.timedelta(days=keep_days)
    snapshots = Path(os.environ["SNAPSHOT_DIR"]) if os.environ.get("SNAPSHOT_DIR") else recordings / "snapshots"
    prune_snapshots(snapshots, cutoff)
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
            # Revalidate while holding the recorder/finalizer lock to close the
            # check/use race. Any uncertainty leaves the SQLite source intact.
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
    """Finalize every session without a manifest, skipping sessions a recorder still holds.

    Raises RuntimeError when any session failed, so the scheduled job reports the failure.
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
    """Script entry point: `finalize DB`, `finalize-today RECORDINGS --prefix P`, `archive RECORDINGS`."""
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

#!/usr/bin/env python3
"""Offline tests for the Data-Recorder platform.

Covers FullDepthWriter storage and malformed input, one-minute depth summaries, crash recovery,
last traded quantity and circuit limits, Parquet export and finalize, archiving, the HTTP API and
snapshots, the Kotak, Angel and OpenAlgo recorders, the NSE EOD loader, the historical downloader
(history_common with its Upstox and Angel One modules) and Telegram updates. Run with
`pytest -q test_platform.py`. No network access or broker login is needed: broker feeds and HTTP
calls are faked, and files are written under pytest's tmp_path.
"""

import argparse
import bisect
import dataclasses
import datetime as dt
import gc
import gzip
import hashlib
import importlib
import io
import json
import logging
import math
import os
import pwd
import queue
import sqlite3
import ssl
import sys
import threading
import time
import urllib.error as _urlerr
import urllib.parse as _urlparse
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

import angelone_history as ah
import data_server
import eod_loader
import history_common as hc
import recorder_common
import upstox_history as uh
from data_server import (
    SUMMARY_FIELDS,
    SUMMARY_IDLE_GRACE_SEC,
    FullDepthWriter,
    MinuteAggregator,
    _verified_archive,
    archive_old,
    book_metrics,
    digest,
    export_table,
    finalize,
    finalize_pending,
    is_listed_holiday,
    make_depth,
    normalize_levels,
    require_verified_eod,
    sha256,
    summary_closed_before,
    validate_book,
)

# The recorder modules (kotak_recorder, angel_recorder, openalgo) are imported inside the tests
# that use them: they load broker SDKs and run setup code (dotenv, SDK log silencing) on import.
# Tests that need data_server to re-read environment settings import it as `api` and reload it.

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


# --- Helpers ---


def event(ts, cum, ask=100.1, valid=True):
    """Build a CASH tick for symbol X with a one-level book; valid=False marks the book invalid."""
    d = make_depth(
        receive_ts=ts,
        exchange_ts=ts,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=int(ts * 10),
        bids=[{"price": 100, "quantity": 100, "orders": 2}],
        asks=[{"price": ask, "quantity": 100, "orders": 2}],
    )
    if not valid:
        d["book_valid"] = 0
    return {
        "type": "TICK",
        "ts": ts,
        "segment": "CASH",
        "symbol": "X",
        "ltp": 100.1,
        "cum_vol": cum,
        "atp": 100,
        "best_bid": 100,
        "best_ask": ask,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 98,
        "_depth": d,
    }


def _sym_event(ts, symbol, cum, ask=100.05):
    """Build a CASH tick with a one-level book for the given symbol."""
    d = make_depth(
        receive_ts=ts,
        exchange_ts=ts,
        segment="CASH",
        symbol=symbol,
        token=symbol,
        sequence_number=int(ts * 10),
        bids=[{"price": 100, "quantity": 10, "orders": 1}],
        asks=[{"price": ask, "quantity": 10, "orders": 1}],
    )
    return {
        "type": "TICK",
        "ts": ts,
        "segment": "CASH",
        "symbol": symbol,
        "ltp": 100,
        "cum_vol": cum,
        "atp": 100,
        "best_bid": 100,
        "best_ask": ask,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 99,
        "_depth": d,
    }


def _band_tick(ts, symbol="SBIN", segment="CASH", upper=None, lower=None, ltq=None, ltp=100.0):
    """Build a tick without depth; circuit limits and last traded quantity are set only when given."""
    ev = {
        "type": "TICK",
        "ts": ts,
        "segment": segment,
        "symbol": symbol,
        "ltp": ltp,
        "cum_vol": int(ts),
        "atp": ltp,
        "best_bid": ltp - 0.05,
        "best_ask": ltp + 0.05,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 98,
    }
    if upper is not None or lower is not None:
        ev["upper_circuit"], ev["lower_circuit"] = upper, lower
    if ltq is not None:
        ev["last_traded_qty"] = ltq
    return ev


def _make_schema1_db(p):
    """Build a schema-version-1 session: no last_traded_qty column and no price_bands table."""
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_band_tick(1))
    w.close(publish_open=False)
    conn = sqlite3.connect(p)
    conn.execute("DROP TABLE price_bands")
    conn.execute("ALTER TABLE ticks DROP COLUMN last_traded_qty")
    conn.execute("UPDATE session_meta SET schema_version=1")
    conn.execute("DELETE FROM feed_events WHERE event_type='SCHEMA_MIGRATED'")
    conn.commit()
    conn.close()


# --- Depth And Writer Storage ---


def test_depth_normalization_dict_and_object():
    bids = [SimpleNamespace(price=100 - i * 0.05, quantity=10 + i, orders=2 + i) for i in range(5)]
    asks = [{"price": 100.05 + i * 0.05, "quantity": 20 + i, "no of orders": 3 + i} for i in range(5)]
    b = normalize_levels(bids)
    a = normalize_levels(asks)
    assert len(b) == len(a) == 5
    assert b[0] == {"price": 100.0, "qty": 10, "orders": 2}
    assert a[4]["orders"] == 7
    assert validate_book(b, a)
    assert not validate_book(list(reversed(b)), a)
    bad = [dict(b[0], qty=-1)] + b[1:]
    assert not validate_book(bad, a)
    bad_price = [dict(b[0], price=-1)] + b[1:]
    assert not validate_book(bad_price, a)
    d = make_depth(
        receive_ts=1,
        exchange_ts=None,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=1,
        bids=b,
        asks=a,
        total_buy_qty=-1,
        total_sell_qty=10,
    )
    assert d["book_valid"] == 0


def test_tick_and_depth_share_event_id(tmp_path):
    path = tmp_path / "angel_full_2026-12-25.db"
    w = FullDepthWriter(path, "ANGEL", flush_size=2)
    d = make_depth(
        receive_ts=1000.0,
        exchange_ts=999.5,
        segment="CASH",
        symbol="SBIN",
        token="3045",
        sequence_number=77,
        bids=[{"price": 1092 - i * 0.05, "quantity": 100 + i, "no of orders": i + 1} for i in range(5)],
        asks=[{"price": 1092.05 + i * 0.05, "quantity": 200 + i, "no of orders": i + 2} for i in range(5)],
        total_buy_qty=10000,
        total_sell_qty=12000,
    )
    eid = w.add(
        {
            "type": "TICK",
            "ts": 1000,
            "segment": "CASH",
            "symbol": "SBIN",
            "ltp": 1092,
            "cum_vol": 50,
            "atp": 1090,
            "best_bid": 1092,
            "best_ask": 1092.05,
            "oi": 0,
            "prev_close": 1080,
            "day_high": 1100,
            "day_low": 1070,
            "_depth": d,
        }
    )
    w.add({"type": "DISCONNECT", "ts": 1001, "gap_sec": 16.2})
    w.close()
    c = sqlite3.connect(path)
    assert c.execute("select count(*) from ticks").fetchone()[0] == 1
    row = c.execute(
        "select event_id,bid_price_1,bid_qty_1,bid_orders_1,ask_price_5,book_valid from depth5"
    ).fetchone()
    assert row == (eid, 1092.0, 100, 1, 1092.25, 1)
    assert c.execute("select count(*) from depth_summary_1m").fetchone()[0] == 1
    summary = c.execute(
        "select packet_count,depth_packet_count,open,close,bid_value_top5_time_avg from depth_summary_1m"
    ).fetchone()
    assert summary[0:4] == (1, 1, 1092.0, 1092.0)
    assert summary[4] > 0
    assert c.execute("select event_type from feed_events").fetchone()[0] == "DISCONNECT"
    meta = c.execute("select source,tick_count,depth_count from session_meta").fetchone()
    assert meta == ("ANGEL", 1, 1)


def test_invalid_crossed_book_is_stored_but_not_reused_for_metrics(tmp_path):
    p = tmp_path / "crossed.db"
    writer = FullDepthWriter(p, "TEST", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    crossed = event(70, 110, ask=99.90)
    assert crossed["_depth"]["book_valid"] == 0
    writer.add(crossed)
    writer.add(event(80, 120, ask=100.20))
    writer.close()

    conn = sqlite3.connect(p)
    raw = conn.execute("SELECT bid_price_1,ask_price_1,book_valid FROM depth5 WHERE event_id=2").fetchone()
    summary = conn.execute(
        "SELECT invalid_book_count,ask_update_count,ask_refill_candidate_count,"
        "estimated_buy_aggressor_volume,estimated_sell_aggressor_volume "
        "FROM depth_summary_1m"
    ).fetchone()
    conn.close()
    assert raw == (100.0, 99.9, 0)
    assert summary == (1, 0, 0, 10, 0)  # event 3 is not classified against the crossed quote


# --- Malformed Input ---


def _level(price, qty=10, orders=1):
    return {"price": price, "qty": qty, "orders": orders}


def test_validate_book_rejects_non_finite_gaps_and_sized_empty_levels():
    ok_bids = [_level(100.0), _level(99.95), _level(0, 0, 0), _level(0, 0, 0), _level(0, 0, 0)]
    ok_asks = [_level(100.05), _level(100.1), _level(0, 0, 0), _level(0, 0, 0), _level(0, 0, 0)]
    assert validate_book(ok_bids, ok_asks)
    assert not validate_book([_level(100.0), _level(float("nan"))], ok_asks)
    assert not validate_book(ok_bids, [_level(100.05), _level(float("inf"))])
    assert not validate_book([_level(0, 500, 3), _level(100.0)], ok_asks)  # size on an empty level
    assert not validate_book([_level(0, 0, 0), _level(99.0)], ok_asks)  # empty level above a filled one


def test_writer_rejects_unstorable_numbers_without_blocking_later_flushes(tmp_path):
    p = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    assert w.add(_band_tick(1, ltp=float("nan"))) is None
    bad_volume = _band_tick(2)
    bad_volume["cum_vol"] = 2**70
    assert w.add(bad_volume) is None
    with_bad_depth = _band_tick(3)
    with_bad_depth["_depth"] = make_depth(
        receive_ts=3,
        exchange_ts=None,
        segment="CASH",
        symbol="SBIN",
        token="1",
        sequence_number=1,
        bids=[{"price": 100, "quantity": 2**70, "orders": 1}],
        asks=[{"price": 100.1, "quantity": 1, "orders": 1}],
    )
    eid = w.add(with_bad_depth)
    good = w.add(_band_tick(4))
    w.close()
    conn = sqlite3.connect(p)
    assert [r[0] for r in conn.execute("SELECT id FROM ticks ORDER BY id")] == [eid, good] == [1, 2]
    assert conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0] == 0
    warnings = [r[0] for r in conn.execute("SELECT message FROM feed_events WHERE event_type='FEED_WARNING'")]
    conn.close()
    assert len(warnings) == 3 and "tick stored without depth" in warnings[2]


def test_writer_refuses_non_positive_ltp_and_negative_volume_or_oi(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    negative_volume, negative_oi = _band_tick(2), _band_tick(3)
    negative_volume["cum_vol"], negative_oi["oi"] = -10, -5
    for bad in (_band_tick(1, ltp=-5.0), _band_tick(1.5, ltp=0.0), negative_volume, negative_oi):
        assert w.add(bad) is None
    good = w.add(_band_tick(4))
    w.close()
    conn = sqlite3.connect(p)
    assert [r[0] for r in conn.execute("SELECT id FROM ticks")] == [good]
    assert conn.execute("SELECT COUNT(*) FROM feed_events WHERE event_type='FEED_WARNING'").fetchone()[0] == 4
    conn.close()


def test_writer_keeps_tick_with_unusable_optional_price_and_counts_all_rejections(tmp_path):
    p = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    odd = _band_tick(1)
    odd["atp"], odd["day_high"] = float("nan"), float("inf")
    kept = w.add(odd)
    bad = _band_tick(2)
    bad["cum_vol"] = float("inf")
    assert w.add(bad) is None  # no exception: the packet is skipped
    for n in range(25):
        w.add(_band_tick(3 + n, ltp=float("nan")))
    w.close()
    conn = sqlite3.connect(p)
    assert conn.execute("SELECT id,atp,day_high,ltp FROM ticks").fetchall() == [(kept, 0.0, 0.0, 100.0)]
    messages = [r[0] for r in conn.execute("SELECT message FROM feed_events WHERE event_type='FEED_WARNING'")]
    conn.close()
    assert "atp, day_high not a storable number; stored as 0" in messages[0]
    assert len(messages) == 21 and messages[-1].startswith("27 malformed packets in this run (26 not stored)")


def test_receive_time_and_depth_metadata_must_be_storable(tmp_path):
    p = tmp_path / "x.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    assert w.add(_band_tick(1e300)) is None  # would overflow the minute arithmetic
    d = make_depth(
        receive_ts=5,
        exchange_ts="not-a-time",
        segment="CASH",
        symbol="SBIN",
        token="1",
        sequence_number="x",
        bids=[{"price": 100, "quantity": 1, "orders": 1}],
        asks=[{"price": 100.1, "quantity": 1, "orders": 1}],
        total_buy_qty=float("nan"),
    )
    assert (d["exchange_ts"], d["sequence_number"], d["total_buy_qty"]) == (None, None, None)
    tick = _band_tick(5)
    tick["_depth"] = d
    assert w.add(tick) == 1
    w.close()
    assert sqlite3.connect(p).execute("SELECT COUNT(*) FROM depth5").fetchone()[0] == 1


def test_lock_words_need_the_account_and_bad_depth_levels_do_not_drop_ticks(tmp_path):
    import kotak_recorder

    assert not recorder_common.credential_error("Your request is blocked temporarily by firewall")
    assert recorder_common.credential_error("User account blocked after 3 attempts")
    levels = normalize_levels([{"price": 100, "quantity": "12.5x", "orders": 1}])
    assert levels[0]["price"] != levels[0]["price"]  # NaN marks the unusable level
    d = make_depth(
        receive_ts=1,
        exchange_ts=None,
        segment="CASH",
        symbol="SBIN",
        token="1",
        sequence_number=1,
        bids=[{"price": 100, "quantity": "bad", "orders": 1}],
        asks=[{"price": 100.1, "quantity": 1, "orders": 1}],
    )
    assert d["book_valid"] == 0
    w = FullDepthWriter(tmp_path / "x.db", "KOTAK", flush_size=1)
    tick = _band_tick(5)
    tick["_depth"] = d
    assert w.add(tick) == 1
    w.close()
    conn = sqlite3.connect(tmp_path / "x.db")
    assert conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0] == 0
    conn.close()


# --- One-Minute Summaries ---


def ev(ts, ltp, cum, ask):
    """Build a CASH tick for symbol X with the given last price; bid is fixed at 100."""
    d = make_depth(
        receive_ts=ts,
        exchange_ts=ts,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=int(ts),
        bids=[{"price": 100, "quantity": 100, "orders": 2}],
        asks=[{"price": ask, "quantity": 100, "orders": 2}],
    )
    return {
        "type": "TICK",
        "ts": ts,
        "segment": "CASH",
        "symbol": "X",
        "ltp": ltp,
        "cum_vol": cum,
        "atp": 100,
        "best_bid": 100,
        "best_ask": ask,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 98,
        "_depth": d,
    }


def test_time_weighted_spread_and_estimated_aggressor():
    a = MinuteAggregator()
    assert a.add(1, ev(60, 100, 100, 100.1)) == []
    assert a.add(2, ev(70, 100.1, 110, 100.2)) == []
    rows = a.add(3, ev(120, 100.2, 120, 100.3))
    assert len(rows) == 1
    x = dict(zip(SUMMARY_FIELDS, rows[0]))
    s1 = book_metrics(ev(60, 100, 100, 100.1)["_depth"])["spread"]
    s2 = book_metrics(ev(70, 100.1, 110, 100.2)["_depth"])["spread"]
    assert x["observed_seconds"] == 60
    assert x["spread_bps_time_avg"] == pytest.approx((s1 * 10 + s2 * 50) / 60)
    assert x["estimated_buy_aggressor_volume"] == 10
    assert x["packet_count"] == x["depth_packet_count"] == 2
    assert x["missing_data_flag"] == 0


def test_invalid_depth_not_in_time_weighted_book(tmp_path):
    p = tmp_path / "y.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=99)
    w.add(event(61, 100))
    w.add(event(70, 110, valid=False))
    w.add(event(120, 120))
    w.close()
    c = sqlite3.connect(p)
    observed, invalid = c.execute(
        "select observed_seconds,invalid_book_count from depth_summary_1m order by minute_ts limit 1"
    ).fetchone()
    assert observed == 9 and invalid == 1  # valid quote only from second 61 through second 70
    c.close()


def test_depthless_ticks_cannot_reactivate_crossed_quote(tmp_path):
    p = tmp_path / "invalid-reactivation.db"
    writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    writer.add(event(70, 110, ask=99.90))  # crossed; its volume is classified against the last valid quote
    for ts, volume in ((75, 120), (80, 130)):
        partial = event(ts, volume, ask=99.90)
        partial.pop("_depth")
        writer.add(partial)
    writer.close()
    conn = sqlite3.connect(p)
    row = conn.execute(
        "SELECT estimated_buy_aggressor_volume,estimated_sell_aggressor_volume " "FROM depth_summary_1m"
    ).fetchone()
    conn.close()
    assert row == (10, 0)


def test_one_sided_depth_cannot_reactivate_invalid_quote(tmp_path):
    p = tmp_path / "one-sided.db"
    writer = FullDepthWriter(p, "ANGEL", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    writer.add(event(70, 110, ask=99.90))
    one_sided = event(75, 120, ask=99.90)
    one_sided["_depth"] = make_depth(
        receive_ts=75,
        exchange_ts=75,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=75,
        bids=[{"price": 100, "quantity": 100, "orders": 2}],
        asks=[],
    )
    assert one_sided["_depth"]["book_valid"] == 0
    writer.add(one_sided)
    depthless = event(80, 130, ask=99.90)
    depthless.pop("_depth")
    writer.add(depthless)
    writer.close()
    conn = sqlite3.connect(p)
    row = conn.execute(
        "SELECT estimated_buy_aggressor_volume,estimated_sell_aggressor_volume " "FROM depth_summary_1m"
    ).fetchone()
    conn.close()
    assert row == (10, 0)


def test_disconnect_after_minute_boundary_clears_old_book_baseline():
    aggregator = MinuteAggregator()
    aggregator.add(1, event(50, 100, ask=100.10))
    closed = aggregator.pause(121)
    assert len(closed) == 1
    aggregator.add(2, event(130, 120, ask=100.20))
    row = dict(zip(SUMMARY_FIELDS, aggregator.flush(180)[0]))
    assert row["ask_update_count"] == 0
    assert row["ask_refill_candidate_count"] == 0
    assert row["estimated_buy_aggressor_volume"] == 0
    assert row["estimated_sell_aggressor_volume"] == 0


def test_index_minutes_are_not_flagged_missing_for_lack_of_depth():
    a = MinuteAggregator()
    for ts in (61, 80, 100):
        a.add(
            int(ts),
            {
                "type": "TICK",
                "ts": ts,
                "segment": "INDEX",
                "symbol": "NIFTY 50",
                "ltp": 25000,
                "cum_vol": 0,
                "atp": 0,
                "best_bid": 0,
                "best_ask": 0,
                "oi": 0,
                "prev_close": 1,
                "day_high": 1,
                "day_low": 1,
            },
        )
    row = dict(zip(SUMMARY_FIELDS, a.flush(120)[0]))
    assert row["missing_data_flag"] == 0


def test_merge_summary_keeps_null_low_when_both_parts_have_none():
    from data_server import merge_summary

    base = {name: 0 for name in SUMMARY_FIELDS}
    base.update(
        minute_ts=60,
        segment="CASH",
        symbol="X",
        first_event_id=1,
        last_event_id=1,
        observed_seconds=1.0,
        high=None,
        low=None,
    )
    row = tuple(base[name] for name in SUMMARY_FIELDS)
    merged = dict(zip(SUMMARY_FIELDS, merge_summary(row, row)))
    assert merged["low"] is None and merged["high"] is None and merged["missing_data_flag"] == 1


def test_minute_publishes_every_symbol_together_below_watermark(tmp_path):
    p = tmp_path / "wm.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "AAA", 1))
    w.add(_sym_event(62, "ZZZ", 1))
    w.add(_sym_event(121, "ZZZ", 2))  # first minute-120 packet closes minute 60 for all symbols
    c = sqlite3.connect(p)
    assert summary_closed_before(c) == 120
    assert c.execute("select symbol from depth_summary_1m where minute_ts=60 order by 1").fetchall() == [
        ("AAA",),
        ("ZZZ",),
    ]
    w.add(_sym_event(125, "AAA", 2))
    assert c.execute("select count(*) from depth_summary_1m where minute_ts=60").fetchone()[0] == 2
    c.close()
    w.close()


def test_minute_closed_by_a_disconnect_is_published(tmp_path):
    p = tmp_path / "gap.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=100)
    w.add(_sym_event(61, "AAA", 1))
    w.add({"type": "DISCONNECT", "ts": 130.0, "message": "socket closed"})  # closes minute 60
    w.close()  # end of day with no packet after the gap
    c = sqlite3.connect(p)
    assert summary_closed_before(c) >= 120
    assert c.execute("select count(*) from depth_summary_1m where minute_ts=60").fetchone()[0] == 1
    c.close()


def test_pause_before_the_last_packet_never_counts_seconds_twice():
    agg = MinuteAggregator()
    agg.add(1, _sym_event(960, "X", 10))
    agg.add(2, _sym_event(1000, "X", 10))
    agg.pause(970.0)  # a gap stamped before the last packet (receive clock stepped back)
    agg.add(3, _sym_event(975, "X", 10))
    row = dict(zip(SUMMARY_FIELDS, agg.flush(1020.0)[0]))
    assert row["observed_seconds"] <= 60  # a minute never has more than 60 observed seconds


def test_idle_flush_publishes_ended_minute_without_new_packets(tmp_path):
    p = tmp_path / "idle.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=100)
    w.add(_sym_event(61, "AAA", 1))
    w.idle(now=150)  # inside the 40 s grace window: minute 60 still open
    assert summary_closed_before(w.conn) == 60  # only minutes before 60 are closed
    assert w.conn.execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    w.idle(now=161)
    assert summary_closed_before(w.conn) == 120
    assert w.conn.execute("select count(*) from depth_summary_1m where minute_ts=60").fetchone()[0] == 1
    w.close()


def test_late_packet_cannot_reopen_published_minute(tmp_path):
    p = tmp_path / "late.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "AAA", 1))
    w.add(_sym_event(121, "AAA", 2))
    before = tuple(w.conn.execute("select packet_count from depth_summary_1m where minute_ts=60").fetchone())
    w.add(_sym_event(119, "BBB", 1))  # clock stepped back after minute 60 was published
    w.close()
    c = sqlite3.connect(p)
    assert c.execute("select packet_count from depth_summary_1m where minute_ts=60").fetchone() == before
    # the raw timestamp is kept
    assert c.execute("select ts from ticks where symbol='BBB'").fetchone()[0] == 119
    assert (
        c.execute("select count(*) from depth_summary_1m where minute_ts=60 and symbol='BBB'").fetchone()[0]
        == 0
    )
    c.close()


def test_outage_minute_is_not_published_before_disconnect_is_detected(tmp_path):
    p = tmp_path / "outage.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=100)
    for ts in (61, 70, 80):
        w.add(_sym_event(ts, "AAA", int(ts)))
    w.idle(now=122)  # feed silent; detector has not fired yet
    w.add({"type": "DISCONNECT", "ts": 80})  # detector fires ~20 s after the last tick
    w.add({"type": "RECONNECT", "ts": 140, "gap_sec": 60})
    w.add(_sym_event(141, "AAA", 200))
    w.close()
    c = sqlite3.connect(p)
    observed, missing = c.execute(
        "select observed_seconds,missing_data_flag from depth_summary_1m where minute_ts=60"
    ).fetchone()
    c.close()
    assert missing == 1 and observed == 19  # 61..80 only, not the dead seconds


def test_clamped_packet_cannot_double_count_observed_seconds(tmp_path):
    p = tmp_path / "clamp.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "X", 1))
    w.add(_sym_event(121, "X", 2))
    w.add(_sym_event(170, "X", 3))
    w.add(_sym_event(119, "X", 4))  # backward clock step
    w.add(_sym_event(175, "X", 5))
    w.close()
    c = sqlite3.connect(p)
    observed = [r[0] for r in c.execute("select observed_seconds from depth_summary_1m")]
    c.close()
    assert max(observed) <= 60


# --- Crash Recovery And Restart Gaps ---


def test_disconnect_and_restart_merge_same_minute_and_keep_volume_baseline(tmp_path):
    p = tmp_path / "x.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(61, 100))
    w.add({"type": "DISCONNECT", "ts": 65})
    w.add(event(70, 120))
    w.flush()
    # Simulate SIGKILL or power loss: raw rows are committed, the open minute summary is not.
    w.conn.close()
    w.lock.close()
    assert sqlite3.connect(p).execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    # On restart the writer rebuilds the last two minutes from ticks, depth5 and feed_events,
    # then keeps adding to the same minute.
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(75, 130))
    w.close()
    c = sqlite3.connect(p)
    row = c.execute(
        "select first_event_id,last_event_id,packet_count,volume_delta,spread_bps_packet_p90,missing_data_flag from depth_summary_1m"
    ).fetchone()
    assert row[0:4] == (1, 3, 3, 30)
    assert row[4] == pytest.approx(9.995002498750056)
    assert row[5] == 1  # explicit disconnect marks the minute incomplete
    c.close()


def test_restart_uses_latest_prior_depth_even_if_latest_tick_has_no_depth(tmp_path):
    p = tmp_path / "r.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(50, 100, ask=100.1))
    no_depth = event(55, 105, ask=100.1)
    no_depth.pop("_depth")
    w.add(no_depth)
    w.add(event(130, 120, ask=100.2))
    w.flush()
    w.conn.close()
    w.lock.close()  # hard crash before summary close
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.close()
    c = sqlite3.connect(p)
    row = c.execute(
        "select ask_update_count,ask_refill_candidate_count from depth_summary_1m where minute_ts=120"
    ).fetchone()
    assert row == (1, 0)
    c.close()


def test_disconnect_before_recovery_window_invalidates_prior_depth(tmp_path):
    p = tmp_path / "d.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(50, 100, ask=100.1))
    w.add({"type": "DISCONNECT", "ts": 58})
    w.add(event(130, 120, ask=100.2))
    w.flush()
    w.conn.close()
    w.lock.close()
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.close()
    c = sqlite3.connect(p)
    assert c.execute("select ask_update_count from depth_summary_1m where minute_ts=120").fetchone()[0] == 0
    c.close()


def test_restart_gap_invalidates_precrash_quote_and_marks_summary(tmp_path):
    p = tmp_path / "restart.db"
    writer = FullDepthWriter(p, "ANGEL", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    writer.flush()
    writer.conn.close()
    writer.lock.close()  # simulate power loss: no graceful close

    writer = FullDepthWriter(p, "ANGEL", flush_size=1)
    depthless = event(70, 120, ask=100.10)
    depthless.pop("_depth")
    writer.add(depthless)
    writer.close()

    conn = sqlite3.connect(p)
    summary = conn.execute(
        "SELECT estimated_buy_aggressor_volume,estimated_sell_aggressor_volume,missing_data_flag "
        "FROM depth_summary_1m"
    ).fetchone()
    restart = conn.execute(
        "SELECT gap_sec FROM feed_events WHERE event_type='RESTART_GAP' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    conn.close()
    assert summary == (0, 0, 1)
    assert restart is not None and restart[0] >= 0


def test_cross_minute_restart_gap_marks_first_new_minute_missing(tmp_path):
    p = tmp_path / "restart-boundary.db"
    writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    writer.add(event(119, 100, ask=100.10))
    writer.flush()
    writer.conn.close()
    writer.lock.close()

    writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    writer.add(event(125, 120, ask=100.20))
    writer.close()
    conn = sqlite3.connect(p)
    row = conn.execute(
        "SELECT observed_seconds,missing_data_flag FROM depth_summary_1m WHERE minute_ts=120"
    ).fetchone()
    conn.close()
    assert row[0] == 55
    assert row[1] == 1


def test_restart_never_rewrites_published_minutes_and_recovers_quiet_symbols(tmp_path):
    p = tmp_path / "restart-immutable.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "QUIET", 1))  # quiet symbol: no packets after minute 60
    w.add(_sym_event(62, "BUSY", 1))
    w.add(_sym_event(125, "BUSY", 2))  # publishes minute 60
    for ts in (185, 245, 305):
        w.add(_sym_event(ts, "BUSY", int(ts)))  # minutes 180..300 for BUSY only
    w.flush()
    published = w.conn.execute("select * from depth_summary_1m where minute_ts=60 order by symbol").fetchall()
    w.conn.close()
    w.lock.close()  # hard crash

    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    assert (
        w.conn.execute("select * from depth_summary_1m where minute_ts=60 order by symbol").fetchall()
        == published
    )
    w.close()
    c = sqlite3.connect(p)
    assert (
        c.execute("select count(*) from depth_summary_1m where symbol='BUSY' and minute_ts=300").fetchone()[0]
        == 1
    )
    c.close()


def test_second_restart_does_not_count_outage_as_observed(tmp_path):
    p = tmp_path / "double-restart.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_sym_event(61, "X", 1))
    w.add(_sym_event(70, "X", 2))
    w.flush()
    w.conn.close()
    w.lock.close()  # crash after the 70 s packet
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    gap = w.conn.execute("select ts from feed_events where event_type='RESTART_GAP'").fetchone()[0]
    assert gap == 70  # gap is stamped at its start
    w.conn.close()
    w.lock.close()  # crash again before any new packet
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.close()
    c = sqlite3.connect(p)
    observed, missing = c.execute(
        "select observed_seconds,missing_data_flag from depth_summary_1m where minute_ts=60"
    ).fetchone()
    c.close()
    assert observed == 9 and missing == 1  # only 61..70 observed, not the outage


def test_same_minute_restart_keeps_packets_in_their_minute(tmp_path):
    p = tmp_path / "same-minute.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_sym_event(61, "X", 10))
    w.add(_sym_event(70, "X", 20))
    w.close(publish_open=False)  # fatal mid-session exit
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_sym_event(100, "X", 30))  # systemd restart, same minute
    w.close()
    c = sqlite3.connect(p)
    rows = c.execute(
        "select minute_ts,open,volume_start,volume_end,packet_count from depth_summary_1m order by 1"
    ).fetchall()
    c.close()
    assert rows == [(60, 100.0, 10, 30, 3)]


def test_restart_replays_clamped_packet_received_after_idle_publication(tmp_path):
    p = tmp_path / "angel_full_2026-01-05.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(61, 100))
    w.idle(now=180 + SUMMARY_IDLE_GRACE_SEC + 1)  # publishes minutes 60 and 120
    assert w.closed_before == 180
    late = w.add(event(100, 110))  # receive clock stepped back: clamped into open minute 180
    w.flush()
    w.conn.close()
    w.lock.close()  # crash before minute 180 is published
    FullDepthWriter(p, "ANGEL").close()
    row = (
        sqlite3.connect(p)
        .execute("SELECT first_event_id,last_event_id,packet_count FROM depth_summary_1m WHERE minute_ts=180")
        .fetchone()
    )
    assert row == (late, late, 1)


# --- Last Traded Quantity And Circuit Limits ---


def test_ltq_is_stored_per_packet_and_null_when_absent_or_malformed(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    for ts, ltq in (
        (1, 25),
        (2, None),
        (3, 0),
        (4, "abc"),
        (5, 7.0),
        (6, -1),
        (7, 2.5),
        (8, "40"),
        (9, True),
    ):
        w.add(_band_tick(ts, ltq=ltq))
    w.close()
    conn = sqlite3.connect(p)
    rows = [r[0] for r in conn.execute("SELECT last_traded_qty FROM ticks ORDER BY id")]
    decl = {r[1]: (r[2], r[3]) for r in conn.execute("PRAGMA table_info(ticks)")}
    conn.close()
    # 0 is what the broker sent; absent/bad values stay NULL and never repeat the previous packet.
    assert rows == [25, None, 0, None, 7, None, None, 40, None]
    assert decl["last_traded_qty"] == ("INTEGER", 0)


def test_price_bands_store_first_value_and_real_changes_only(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    ids = [
        w.add(_band_tick(1)),  # no band in packet
        w.add(_band_tick(2, upper=0, lower=0)),  # 0 = not sent
        w.add(_band_tick(3, upper=110.0, lower=90.0)),  # session_start
        w.add(_band_tick(4, upper=110.0000001, lower=89.9999999)),  # float noise
        w.add(_band_tick(5, upper=110.0, lower=None)),  # half missing
        w.add(_band_tick(6, upper=121.0, lower=0)),  # half zero
        w.add(_band_tick(7, upper=90.0, lower=110.0)),  # inverted, rejected
        w.add(_band_tick(8, upper=float("nan"), lower=90.0)),  # non-finite
        w.add(_band_tick(9, upper=121.0, lower=99.0)),  # changed
        w.add(_band_tick(10, upper=121.0, lower=99.0)),  # same
        w.add(_band_tick(11, symbol="NIFTY 50", segment="INDEX", upper=1, lower=0.5)),
        w.add(_band_tick(12, segment="FUT", upper=125.0, lower=95.0)),  # own key per segment
        w.add(_band_tick(13, upper=110.0, lower=90.0)),  # changed back
    ]
    w.close()
    conn = sqlite3.connect(p)
    rows = conn.execute(
        "SELECT event_id,ts,segment,symbol,upper_circuit,lower_circuit,reason FROM price_bands ORDER BY id"
    ).fetchall()
    conn.close()
    assert rows == [
        (ids[2], 3.0, "CASH", "SBIN", 110.0, 90.0, "session_start"),
        (ids[8], 9.0, "CASH", "SBIN", 121.0, 99.0, "changed"),
        (ids[11], 12.0, "FUT", "SBIN", 125.0, 95.0, "session_start"),
        (ids[12], 13.0, "CASH", "SBIN", 110.0, 90.0, "changed"),
    ]
    assert w.bands_written == 4


def test_price_bands_restart_does_not_repeat_unchanged_band(tmp_path):
    p = tmp_path / "angel_full_2026-01-05.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_band_tick(1, upper=110.0, lower=90.0))
    w.close(publish_open=False)
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_band_tick(2, upper=110.0, lower=90.0))
    w.add(_band_tick(3, upper=115.5, lower=94.5))
    w.close()
    conn = sqlite3.connect(p)
    reasons = conn.execute("SELECT ts,reason FROM price_bands ORDER BY id").fetchall()
    conn.close()
    assert reasons == [(1.0, "session_start"), (3.0, "changed")]


def test_band_buffer_commits_with_its_tick(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1000, flush_sec=3600)
    eid = w.add(_band_tick(1, upper=110.0, lower=90.0, ltq=5))
    reader = sqlite3.connect(p)
    assert reader.execute("SELECT COUNT(*) FROM price_bands").fetchone()[0] == 0
    w.flush()
    assert reader.execute("SELECT event_id FROM price_bands").fetchall() == [(eid,)]
    assert reader.execute("SELECT last_traded_qty FROM ticks WHERE id=?", (eid,)).fetchone()[0] == 5
    reader.close()
    w.close()


def test_schema1_session_migrates_without_touching_old_rows(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    _make_schema1_db(p)
    before = sqlite3.connect(p).execute("SELECT id,ts,ltp,cum_vol FROM ticks").fetchall()
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_band_tick(70, upper=110.0, lower=90.0, ltq=3))
    w.close()
    conn = sqlite3.connect(p)
    rows = conn.execute("SELECT id,ts,ltp,cum_vol,last_traded_qty FROM ticks ORDER BY id").fetchall()
    bands = conn.execute("SELECT reason FROM price_bands").fetchall()
    conn.close()
    assert [r[:4] for r in rows[:1]] == before
    assert rows[0][4] is None and rows[1][4] == 3
    assert bands == [("session_start",)]
    conn = sqlite3.connect(p)
    assert conn.execute("SELECT schema_version FROM session_meta").fetchone()[0] == 2
    marks = conn.execute("SELECT message FROM feed_events WHERE event_type='SCHEMA_MIGRATED'").fetchall()
    conn.close()
    assert len(marks) == 1 and "recorded only from here" in marks[0][0]
    FullDepthWriter(p, "KOTAK").close()  # already migrated: no second marker
    assert (
        sqlite3.connect(p)
        .execute("SELECT COUNT(*) FROM feed_events WHERE event_type='SCHEMA_MIGRATED'")
        .fetchone()[0]
        == 1
    )


def test_oversized_ltq_or_band_cannot_block_the_writer(tmp_path):
    p = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    w.add(_band_tick(1, ltq=2**64, upper="1e307", lower=90.0))
    w.add(_band_tick(2, ltq=1e300, upper=float("inf"), lower=1.0))
    w.add(_band_tick(3, ltq=2**63 - 1, upper=110.0, lower=90.0))
    w.close()
    conn = sqlite3.connect(p)
    assert [r[0] for r in conn.execute("SELECT last_traded_qty FROM ticks ORDER BY id")] == [
        None,
        None,
        2**63 - 1,
    ]
    assert conn.execute("SELECT ts FROM price_bands").fetchall() == [(3.0,)]
    conn.close()


# --- Parquet And Finalize ---


def test_parquet_preserves_float_precision_and_nullable_chunks(tmp_path):
    db = tmp_path / "x.db"
    out = tmp_path / "x.parquet"
    c = sqlite3.connect(db)
    c.execute("create table x(id INTEGER PRIMARY KEY, ts REAL NOT NULL, price REAL, note TEXT)")
    c.executemany(
        "insert into x values(?,?,?,?)", [(1, 1.0004, 100.009, None), (2, 1.0005, 100.011, "now set")]
    )
    c.commit()
    meta = export_table(c, "x", out, row_group=1)
    c.close()
    t = pq.read_table(out).to_pydict()
    assert t["ts"] == [1.0004, 1.0005]
    assert t["price"] == [100.009, 100.011]
    assert t["note"] == [None, "now set"]
    assert meta["lossless_sqlite_values"] is True and meta["rows"] == 2


def test_parquet_round_trip_of_ltq_and_bands_is_exact(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=7)
    for n in range(1, 400):
        upper = 110.05 + (n // 100) * 5.35
        w.add(
            _band_tick(
                n + 0.123456789,
                symbol=f"S{n % 3}",
                upper=upper,
                lower=upper - 20.15,
                ltq=(None if n % 5 == 0 else n * 3),
            )
        )
    w.close()
    m = finalize(p, export_parquet=True)
    conn = sqlite3.connect(p)
    for kind, table in (("ticks", "ticks"), ("price_bands", "price_bands")):
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
        expected = conn.execute(f"SELECT {','.join(cols)} FROM {table} ORDER BY 1").fetchall()
        got = pq.read_table(tmp_path / m["parquet"][kind]["file"]).to_pylist()
        assert [tuple(r[c] for c in cols) for r in got] == expected
    # 3 symbols x 4 band levels
    assert conn.execute("SELECT COUNT(*) FROM price_bands").fetchone()[0] == 3 * 4
    conn.close()
    schema = pq.read_schema(tmp_path / m["parquet"]["price_bands"]["file"])
    assert str(schema.field("upper_circuit").type) == "double" and not schema.field("reason").nullable
    ltq = pq.read_schema(tmp_path / m["parquet"]["ticks"]["file"]).field("last_traded_qty")
    assert str(ltq.type) == "int64" and ltq.nullable


def test_finalize_manifest_and_gzip(tmp_path):
    p = tmp_path / "kotak_full_2026-12-25.db"
    w = FullDepthWriter(p, "KOTAK")
    w.add(
        {
            "type": "TICK",
            "ts": 1,
            "segment": "INDEX",
            "symbol": "NIFTY 50",
            "ltp": 25000,
            "cum_vol": 0,
            "atp": 0,
            "best_bid": 0,
            "best_ask": 0,
            "oi": 0,
            "prev_close": 24900,
            "day_high": 25100,
            "day_low": 24800,
        }
    )
    with pytest.raises(BlockingIOError):
        finalize(p, compress=True)  # active recorder owns the cross-process lock
    w.close()
    reader = sqlite3.connect(p)
    # an open read transaction must not break publishing
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM ticks").fetchone()
    m = finalize(p, compress=True, export_parquet=True)
    reader.close()
    assert m["integrity"] == "ok" and m["tick_count"] == 1
    assert len(m["sha256"]) == len(m["gzip_sha256"]) == 64
    assert set(m["parquet"]) == {"ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands"}
    assert m["parquet"]["ticks"]["rows"] == 1
    assert m["parquet"]["summary_1m"]["rows"] == 1
    for meta in m["parquet"].values():
        assert (tmp_path / meta["file"]).exists() and len(meta["sha256"]) == 64
    gz = p.with_name(p.name + ".gz")
    assert digest(gz) == m["gzip_sha256"]
    restored = tmp_path / "restored.db"
    with gzip.open(gz, "rb") as src, restored.open("wb") as dst:
        dst.write(src.read())
    assert sqlite3.connect(restored).execute("select count(*) from ticks").fetchone()[0] == 1
    assert json.loads(p.with_suffix(".manifest.json").read_text())["finalized"] is True
    w2 = FullDepthWriter(p, "KOTAK")
    # reopening the session for writing withdraws the published manifest and gzip
    assert not p.with_suffix(".manifest.json").exists()
    w2.close()


def test_finalized_session_is_self_contained_rollback_journal_file(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_band_tick(1, upper=110.0, lower=90.0))
    w.close()
    m = finalize(p, export_parquet=True)
    header = p.read_bytes()[:20]
    assert (header[18], header[19]) == (1, 1)  # rollback journal, not WAL
    assert not (tmp_path / (p.name + "-wal")).exists() and not (tmp_path / (p.name + "-shm")).exists()
    assert sqlite3.connect(p).execute("pragma journal_mode").fetchone()[0] == "delete"
    assert digest(p) == m["sha256"]  # the mode switch happens before the checksum


def test_finalize_pending_continues_after_corrupt_database(tmp_path):
    corrupt = tmp_path / "kotak_full_2000-01-01.db"
    corrupt.write_text("not sqlite")
    good = tmp_path / "kotak_full_2000-01-02.db"
    writer = FullDepthWriter(good, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    with pytest.raises(RuntimeError, match="failed finalization"):
        finalize_pending(tmp_path, "kotak_full_")
    assert good.with_suffix(".manifest.json").exists()


def test_finalize_after_unclean_shutdown_publishes_open_minutes(tmp_path):
    p = tmp_path / "kotak_full_2026-12-24.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date="2026-12-24")
    w.add(_sym_event(61, "AAA", 1))
    w.add(_sym_event(70, "BBB", 1))
    w.flush()
    w.conn.close()
    w.lock.close()  # crash: no summary rows yet
    assert sqlite3.connect(p).execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    m = finalize(p, export_parquet=True)
    assert m["summary_count"] == 2
    c = sqlite3.connect(p)
    # finalize adds no session_meta row for another date
    assert c.execute("select count(*) from session_meta").fetchone()[0] == 1
    c.close()


def test_finalize_recovery_keeps_real_recording_end(tmp_path):
    p = tmp_path / "kotak_full_2026-12-22.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date="2026-12-22")
    w.add(_sym_event(61, "A", 1))
    w.add(_sym_event(70, "A", 2))
    w.flush()
    w.conn.close()
    w.lock.close()
    finalize(p, export_parquet=True)
    ended = sqlite3.connect(p).execute("select ended_ts from session_meta").fetchone()[0]
    assert ended == 70


def test_finalize_schema1_session_publishes_six_artifacts(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    _make_schema1_db(p)
    # Clean shutdown watermark is absent (publish_open=False), so finalize also recovers.
    m = finalize(p, export_parquet=True)
    assert set(m["parquet"]) == {"ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands"}
    assert (
        m["schema_version"] == 2 and m["price_band_count"] == 0 and m["parquet"]["price_bands"]["rows"] == 0
    )
    assert "last_traded_qty" in pq.read_schema(tmp_path / m["parquet"]["ticks"]["file"]).names


# --- Archive And Retention ---


def test_archive_removes_only_verified_old_sqlite(tmp_path):
    db = tmp_path / "kotak_full_2000-01-03.db"
    writer = FullDepthWriter(db, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    manifest = finalize(db, export_parquet=True)
    archive_old(tmp_path, keep_days=5)
    assert not db.exists()
    assert db.with_suffix(".manifest.json").exists()
    for artifact in manifest["parquet"].values():
        assert (tmp_path / artifact["file"]).exists()


def test_archive_fails_closed_for_corrupt_or_symlinked_artifact(tmp_path):
    db = tmp_path / "angel_full_2000-01-03.db"
    writer = FullDepthWriter(db, "ANGEL")
    writer.add(event(61, 100))
    writer.close()
    manifest = finalize(db, export_parquet=True)
    artifact = tmp_path / manifest["parquet"]["ticks"]["file"]
    artifact.write_bytes(b"corrupt")
    archive_old(tmp_path, keep_days=5)
    assert db.exists()

    outside = tmp_path.parent / "outside-ticks.parquet"
    outside.write_bytes(b"corrupt")
    artifact.unlink()
    artifact.symlink_to(outside)
    archive_old(tmp_path, keep_days=5)
    assert db.exists()


def test_archive_skips_a_non_object_manifest_and_archives_the_other_sessions(tmp_path):
    good = tmp_path / "kotak_full_2000-01-04.db"
    writer = FullDepthWriter(good, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    finalize(good, export_parquet=True)
    bad = tmp_path / "kotak_full_2000-01-03.db"  # sorted first, so it is checked before `good`
    FullDepthWriter(bad, "KOTAK").close()
    manifest = json.loads(good.with_suffix(".manifest.json").read_text())
    entries = [
        "[]",
        "null",
        "123",
        json.dumps({**manifest, "file": bad.name, "parquet": "bad"}),
        json.dumps({**manifest, "file": bad.name, "parquet": {k: "bad" for k in manifest["parquet"]}}),
    ]
    for content in entries:
        bad.with_suffix(".manifest.json").write_text(content)
        assert _verified_archive(tmp_path, bad) is None, content
    archive_old(tmp_path, keep_days=5)
    assert bad.exists() and not good.exists()


def test_archive_refuses_a_size_that_is_not_a_byte_count(tmp_path):
    db = tmp_path / "kotak_full_2000-01-04.db"
    writer = FullDepthWriter(db, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    finalize(db, export_parquet=True)
    sidecar = db.with_suffix(".manifest.json")
    good = json.loads(sidecar.read_text())
    assert _verified_archive(tmp_path, db) is not None
    kind = next(iter(good["parquet"]))
    for changed in (
        {**good, "size_bytes": float(good["size_bytes"])},
        {**good, "parquet": {**good["parquet"], kind: {**good["parquet"][kind], "size_bytes": "12"}}},
    ):
        sidecar.write_text(json.dumps(changed))
        assert _verified_archive(tmp_path, db) is None


def test_archive_requires_price_bands_artifact_but_accepts_legacy_sessions(tmp_path):
    db = tmp_path / "kotak_full_2000-01-03.db"
    w = FullDepthWriter(db, "KOTAK", trade_date="2000-01-03", flush_size=1)
    w.add(_band_tick(61, upper=110.0, lower=90.0))
    w.close()
    m = finalize(db, export_parquet=True)
    mp = db.with_suffix(".manifest.json")
    broken = dict(m)
    broken["parquet"] = {k: v for k, v in m["parquet"].items() if k != "price_bands"}
    mp.write_text(json.dumps(broken))
    archive_old(tmp_path, keep_days=5)
    assert db.exists()  # DB has price_bands rows; a manifest without their Parquet copy is not enough
    mp.write_text(json.dumps(m))
    (tmp_path / m["parquet"]["price_bands"]["file"]).write_bytes(b"corrupt")
    archive_old(tmp_path, keep_days=5)
    assert db.exists()

    legacy = tmp_path / "kotak_full_2000-01-04.db"
    w = FullDepthWriter(legacy, "KOTAK", trade_date="2000-01-04", flush_size=1)
    w.add(_band_tick(61))
    w.close()
    lm = finalize(legacy, export_parquet=True)
    conn = sqlite3.connect(legacy)
    conn.execute("DROP TABLE price_bands")
    conn.commit()
    conn.close()
    lm["parquet"].pop("price_bands")
    lm.update(size_bytes=legacy.stat().st_size, sha256=sha256(legacy), schema_version=1)
    legacy.with_suffix(".manifest.json").write_text(json.dumps(lm))
    archive_old(tmp_path, keep_days=5)
    assert not legacy.exists()  # five artifacts are complete for a session without price_bands
    assert db.exists()


def test_archive_table_probe_creates_no_sqlite_side_files(tmp_path):
    db = tmp_path / "kotak_full_2000-01-03.db"
    w = FullDepthWriter(db, "KOTAK", trade_date="2000-01-03", flush_size=1)
    w.add(_band_tick(61, upper=110.0, lower=90.0))
    w.close()
    finalize(db, export_parquet=True)
    for side in ("-wal", "-shm"):
        (tmp_path / (db.name + side)).unlink(missing_ok=True)
    assert _verified_archive(tmp_path, db) is not None
    assert not (tmp_path / (db.name + "-wal")).exists() and not (tmp_path / (db.name + "-shm")).exists()


def test_archived_session_returns_410_and_snapshots_are_pruned(tmp_path, monkeypatch):
    db = tmp_path / "kotak_full_2000-01-03.db"
    w = FullDepthWriter(db, "KOTAK", trade_date="2000-01-03")
    w.add(_sym_event(61, "A", 1))
    w.close()
    finalize(db, export_parquet=True)
    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    old_snap = snaps / "kotak_full_2000-01-03.snapshot.db"
    old_snap.write_bytes(b"s")
    archive_old(tmp_path, keep_days=5)
    assert not db.exists() and not old_snap.exists()
    monkeypatch.setattr(data_server, "RECORDINGS_DIR", tmp_path)
    monkeypatch.setattr(data_server, "FILE_PREFIX", "kotak_full_")
    with pytest.raises(data_server.HTTPException) as exc:
        data_server.db_path("2000-01-03")
    assert exc.value.status_code == 410


# --- API ---


def test_api_auth_paging_and_snapshot(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=10)
    for n in range(3):
        d = make_depth(
            receive_ts=1000 + n,
            exchange_ts=None,
            segment="CASH",
            symbol="SBIN",
            token="3045",
            sequence_number=n,
            bids=[{"price": 100, "quantity": 10, "orders": 1}],
            asks=[{"price": 100.05, "quantity": 20, "orders": 2}],
        )
        w.add(
            {
                "type": "TICK",
                "ts": 1000 + n,
                "segment": "CASH",
                "symbol": "SBIN",
                "ltp": 100 + n,
                "cum_vol": n,
                "atp": 100,
                "best_bid": 100,
                "best_ask": 100.05,
                "oi": 0,
                "prev_close": 99,
                "day_high": 102,
                "day_low": 98,
                "_depth": d,
            }
        )
    d = make_depth(
        receive_ts=1001,
        exchange_ts=1001,
        segment="FUT",
        symbol="SBIN",
        token="F1",
        sequence_number=99,
        bids=[{"price": 101, "quantity": 5, "orders": 1}],
        asks=[{"price": 101.05, "quantity": 8, "orders": 1}],
    )
    w.add(
        {
            "type": "TICK",
            "ts": 1001,
            "segment": "FUT",
            "symbol": "SBIN",
            "ltp": 101,
            "cum_vol": 1,
            "atp": 101,
            "best_bid": 101,
            "best_ask": 101.05,
            "oi": 1000,
            "prev_close": 100,
            "day_high": 102,
            "day_low": 100,
            "_depth": d,
        }
    )
    w.add({"type": "DISCONNECT", "ts": 1002.5, "gap_sec": 3.5, "message": "test gap"})
    w.close()
    token = "x" * 64
    eod_db = tmp_path / "eod.db"
    ec = sqlite3.connect(eod_db)
    ec.execute(
        "create table eod_bhavcopy(symbol text,trade_date text,open real,high real,low real,close real,tot_vol integer,deliv_qty integer,deliv_pct real,primary key(symbol,trade_date))"
    )
    ec.execute(
        "create table eod_sessions(trade_date text primary key,row_count integer,downloaded_ts real,complete integer)"
    )
    ec.execute("insert into eod_bhavcopy values('SBIN','2026-12-24',100,110,99,108,1000,500,50)")
    ec.execute("insert into eod_sessions values('2026-12-24',1,1,1)")
    ec.commit()
    ec.close()
    monkeypatch.setenv("DATA_SOURCE", "kotak")
    monkeypatch.setenv("RECORDINGS_DIR", str(tmp_path))
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    monkeypatch.setenv("FILE_PREFIX", "kotak_full_")
    monkeypatch.setenv("DATA_API_TOKEN", token)
    monkeypatch.setenv("EOD_DB_PATH", str(eod_db))
    monkeypatch.setenv("EOD_MIN_EQ_ROWS", "1")
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    assert c.get("/v1/health").status_code == 401
    h = {"Authorization": f"Bearer {token}"}
    assert c.get("/v1/help").status_code == 401
    help_payload = c.get("/v1/help", headers=h).json()
    assert help_payload["version"] == "1.2.0" and help_payload["source"] == "kotak"
    assert help_payload["cursors"]["depth_summary"] == ["after_minute_ts", "after_segment", "after_symbol"]
    schema = c.get("/openapi.json").json()
    assert "BearerAuth" in schema["components"]["securitySchemes"]
    assert schema["paths"]["/v1/depth"]["get"]["tags"] == ["Market data"]
    assert c.get("/v1/health", headers=h).json()["tick_count"] == 4
    eod_status = c.get("/v1/eod/health", headers=h).json()
    assert eod_status["rows"] == 1 and eod_status["status"] == "ok"
    assert eod_status["verified_sessions"] == 1
    er = c.get("/v1/eod?start=2026-12-01&limit=1", headers=h).json()
    assert er["count"] == 1 and er["rows"][0]["symbol"] == "SBIN"
    assert c.get("/v1/eod?start=not-a-date", headers=h).status_code == 400
    assert c.get("/v1/eod?start=2026-12-31&end=2026-01-01", headers=h).status_code == 400
    # not finalized: no manifest is published
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409
    p.with_suffix(".manifest.json").write_text('{"finalized": true, "trade_date": "' + day + '"}')
    # a manifest file alone cannot override finalized=0 in the DB
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409
    p.with_suffix(".manifest.json").unlink()
    x = c.get(f"/v1/ticks?date={day}&limit=2", headers=h).json()
    assert x["count"] == 2 and x["next_after"] == 2
    y = c.get(f"/v1/depth?date={day}&after_event_id=2", headers=h).json()
    assert y["count"] == 2 and y["rows"][0]["sequence_number"] == 2
    gaps = c.get(f"/v1/feed-events?date={day}&after_id=0&limit=10", headers=h).json()
    assert gaps["count"] == 1 and gaps["rows"][0]["event_type"] == "DISCONNECT"
    assert gaps["next_after"] == gaps["rows"][0]["id"]
    sm = c.get(f"/v1/depth-summary?date={day}&limit=1", headers=h).json()
    assert sm["count"] == 1 and "segment" in sm["next_after"]
    cur = sm["next_after"]
    sm2 = c.get(
        f"/v1/depth-summary?date={day}&after_minute_ts={cur['minute_ts']}&after_segment={cur['segment']}&after_symbol={cur['symbol']}&limit=1",
        headers=h,
    ).json()
    assert sm2["count"] == 1 and sm2["rows"][0]["segment"] != sm["rows"][0]["segment"]
    current_writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    current_writer.add(
        {
            "type": "TICK",
            "ts": time.time(),
            "segment": "CASH",
            "symbol": "CURRENT",
            "ltp": 1,
            "cum_vol": 1,
            "atp": 1,
            "best_bid": 0.9,
            "best_ask": 1.1,
            "oi": 0,
            "prev_close": 1,
            "day_high": 1,
            "day_low": 1,
        }
    )
    current_writer.flush()
    active = c.get(f"/v1/depth-summary?date={day}&symbol=CURRENT", headers=h).json()
    assert active["count"] == 0  # open minute stays above the watermark while recording
    current_writer.close()
    closed = c.get(f"/v1/depth-summary?date={day}&symbol=CURRENT", headers=h).json()
    assert closed["count"] == 1  # graceful close publishes the final minute
    z = c.post(f"/v1/sessions/{day}/snapshot", headers=h)
    assert z.status_code == 200 and len(z.json()["sha256"]) == 64
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 200
    finalize(p, export_parquet=True)
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/ticks", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/depth", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/summary_1m", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/feed_events", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/session_meta", headers=h).status_code == 200
    manifest = json.loads(p.with_suffix(".manifest.json").read_text())
    ticks_file = tmp_path / manifest["parquet"]["ticks"]["file"]
    ticks_file.write_bytes(b"corrupt")
    assert c.get(f"/v1/sessions/{day}/parquet/ticks", headers=h).status_code == 409
    depth_file = tmp_path / manifest["parquet"]["depth"]["file"]
    outside = tmp_path.parent / "outside.parquet"
    outside.write_bytes(depth_file.read_bytes())
    depth_file.unlink()
    depth_file.symlink_to(outside)
    assert c.get(f"/v1/sessions/{day}/parquet/depth", headers=h).status_code == 409


def test_api_serves_price_bands_and_ltq(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_band_tick(1000, upper=110.0, lower=90.0, ltq=11))
    w.add(_band_tick(1001, symbol="INFY", upper=1600.0, lower=1300.0))
    w.add(_band_tick(1002, upper=121.0, lower=99.0, ltq=None))
    w.close()
    legacy_day = "2026-01-02"
    legacy = tmp_path / f"kotak_full_{legacy_day}.db"
    _make_schema1_db(legacy)
    token = "y" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "snapshots"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    assert c.get(f"/v1/price-bands?date={day}").status_code == 401
    help_payload = c.get("/v1/help", headers=h).json()
    assert "GET /v1/price-bands" in help_payload["endpoints"]
    assert (
        help_payload["cursors"]["price_bands"] == ["after_id"]
        and "price_bands" in help_payload["parquet_kinds"]
    )
    assert "/v1/price-bands" in c.get("/openapi.json").json()["paths"]
    first = c.get(f"/v1/price-bands?date={day}&limit=2", headers=h).json()
    assert [(r["symbol"], r["reason"]) for r in first["rows"]] == [
        ("SBIN", "session_start"),
        ("INFY", "session_start"),
    ]
    rest = c.get(f"/v1/price-bands?date={day}&after_id={first['next_after']}", headers=h).json()
    assert (
        rest["count"] == 1
        and rest["rows"][0]["upper_circuit"] == 121.0
        and rest["rows"][0]["reason"] == "changed"
    )
    sbin = c.get(f"/v1/price-bands?date={day}&symbol=sbin", headers=h).json()
    assert [r["lower_circuit"] for r in sbin["rows"]] == [90.0, 99.0]
    assert c.get(f"/v1/price-bands?date={day}&limit=0", headers=h).status_code == 422
    assert c.get("/v1/price-bands?date=bad", headers=h).status_code == 400
    old = c.get(f"/v1/price-bands?date={legacy_day}", headers=h).json()
    assert old["count"] == 0 and old["next_after"] == 0  # a schema-1 session has no price_bands table
    ticks = c.get(f"/v1/ticks?date={day}", headers=h).json()["rows"]
    assert [r["last_traded_qty"] for r in ticks] == [11, None, None]
    legacy_ticks = c.get(f"/v1/ticks?date={legacy_day}", headers=h).json()["rows"]
    assert (
        legacy_ticks and set(legacy_ticks[0]) == set(ticks[0]) and legacy_ticks[0]["last_traded_qty"] is None
    )
    finalize(p, export_parquet=True)
    r = c.get(f"/v1/sessions/{day}/parquet/price_bands", headers=h)
    assert r.status_code == 200
    got = pq.read_table(__import__("io").BytesIO(r.content)).to_pylist()
    assert [x["upper_circuit"] for x in got] == [110.0, 1600.0, 121.0]
    assert c.get(f"/v1/sessions/{day}/parquet/raw", headers=h).status_code == 400


def test_api_tolerates_corrupt_session_empty_eod_db_and_holidays(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    good = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(good, "KOTAK", flush_size=1)
    w.add(_band_tick(1000))
    w.add(_band_tick(1001, segment="INDEX", symbol="NIFTY 50"))
    w.close(publish_open=False)
    (tmp_path / "kotak_full_2026-01-02.db").write_bytes(b"not a database" * 100)
    eod = tmp_path / "eod.db"
    sqlite3.connect(eod).close()  # exists, but has no tables yet
    holidays = tmp_path / "data"
    holidays.mkdir()
    (holidays / "nse_holidays.txt").write_text(f"{day}  # test holiday\n")
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "s"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(eod),
        "HOLIDAY_DIR": str(holidays),
        "FULL_DEPTH_MARKET_OPEN": "00:00",
        "FULL_DEPTH_MARKET_CLOSE": "23:59",
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    listed = c.get("/v1/sessions", headers=h)
    assert listed.status_code == 200
    broken = [s for s in listed.json()["sessions"] if s["trade_date"] == "2026-01-02"][0]
    assert broken["error"].startswith("unreadable")
    assert c.get("/v1/eod/health", headers=h).json()["status"] == "empty"
    health = c.get("/v1/health", headers=h).json()
    assert health["holiday"] is True and health["status"] == "closed"
    assert health["depth_coverage_pct"] == 0  # live value: one CASH tick, no depth yet


def test_api_corrupt_or_empty_session_db_is_409_and_cursors_are_bounded(tmp_path, monkeypatch):
    zero, corrupt = "2026-01-05", "2026-01-06"
    (tmp_path / f"kotak_full_{zero}.db").write_bytes(b"")  # 0-byte file
    (tmp_path / f"kotak_full_{corrupt}.db").write_bytes(b"not a database" * 100)  # newest session
    (tmp_path / "kotak_full_2026-01-02.manifest.json").write_text("{broken")
    (tmp_path / "kotak_full_2026-01-01.manifest.json").write_text(json.dumps({"trade_date": None}))
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "s"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app, raise_server_exceptions=False)
    h = {"Authorization": f"Bearer {token}"}
    assert c.get("/v1/health", headers=h).status_code == 409
    for day in (zero, corrupt):
        for path in (
            f"/v1/sessions/{day}/manifest",
            f"/v1/ticks?date={day}",
            f"/v1/feed-events?date={day}",
            f"/v1/depth-summary?date={day}",
        ):
            assert c.get(path, headers=h).status_code == 409, path
    assert c.post(f"/v1/sessions/{corrupt}/snapshot", headers=h).status_code == 409
    listed = c.get("/v1/sessions", headers=h)
    assert listed.status_code == 200
    listing = listed.json()["sessions"]
    assert len(listing) == 4  # a null trade_date sorts by its file name's date; nothing is dropped
    by_day = {x["trade_date"]: x for x in listing}
    assert by_day["2026-01-02"]["error"] == "unreadable: ManifestError"
    assert listing[-1]["trade_date"] is None  # sorted by its file name's date, 2026-01-01
    for name in ("after_id", "after_minute_ts"):
        path = "/v1/feed-events" if name == "after_id" else "/v1/depth-summary"
        assert c.get(f"{path}?date={zero}&{name}={2**63}", headers=h).status_code == 422


def test_verified_download_requires_a_size(tmp_path):
    artifact = tmp_path / "a.bin"
    artifact.write_bytes(b"x")
    with pytest.raises(HTTPException) as err:
        data_server.verified_download(artifact, sha256(artifact), None, directory=tmp_path)
    assert err.value.status_code == 409


def test_writer_summary_accepts_numeric_strings_like_the_stored_row(tmp_path):
    w = FullDepthWriter(tmp_path / "s.db", "KOTAK", flush_size=1)
    e = _sym_event(61, "AAA", 1)
    w.add(dict(e, cum_vol="1200.0", oi="5", ltp=str(e["ltp"])))
    w.add(_sym_event(125, "AAA", 2))
    w.close()
    c = sqlite3.connect(tmp_path / "s.db")
    assert c.execute("select volume_start from depth_summary_1m where minute_ts=60").fetchone()[0] == 1200
    c.close()


def test_read_only_sqlite_opens_paths_with_uri_characters(tmp_path):
    import telegram_notify as tn

    folder = tmp_path / "a#1%20b?c"
    folder.mkdir()
    db = folder / "x#y.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t(a)")
    conn.execute("INSERT INTO t VALUES (1)")
    conn.commit()
    conn.close()
    for open_ro in (lambda p: data_server.connect(p, readonly=True), tn.open_ro):
        ro = open_ro(db)
        try:
            assert ro.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 1
            with pytest.raises(sqlite3.OperationalError):
                ro.execute("INSERT INTO t VALUES (2)")
        finally:
            ro.close()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a#1%20b?c"]  # no stray file from a cut URI


def test_api_corrupt_manifest_zero_tick_health_token_bands_and_empty_eod(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    db = tmp_path / f"kotak_full_{day}.db"
    FullDepthWriter(db, "KOTAK", flush_size=1).close(publish_open=False)  # a session without ticks
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    eod_loader.connect().close()  # schema only, no rows
    holidays = tmp_path / "data"
    holidays.mkdir()
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "s"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
        "HOLIDAY_DIR": str(holidays),
        "FULL_DEPTH_MARKET_OPEN": "00:00",
        "FULL_DEPTH_MARKET_CLOSE": "23:59",
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    health = c.get("/v1/health", headers=h).json()
    assert health["last_ts"] is None and health["last_tick_age_sec"] is None
    assert health["status"] == ("stale" if dt.datetime.now(IST).weekday() < 5 else "closed")
    assert c.get("/v1/eod/health", headers=h).json()["status"] == "empty"
    odd = c.get("/v1/health", headers={"Authorization": ("Bearer " + "\xe9" * 40).encode("latin-1")})
    assert odd.status_code == 401
    db.with_suffix(".manifest.json").write_text("{not json")
    for path in ("/v1/health", f"/v1/sessions/{day}/manifest", f"/v1/sessions/{day}/file",
                 f"/v1/sessions/{day}/parquet/ticks"):
        r = c.get(path, headers=h)
        assert r.status_code == 409 and "corrupt" in r.json()["detail"], path
    listed = c.get("/v1/sessions", headers=h)
    assert listed.status_code == 200 and listed.json()["sessions"][0]["error"].startswith("unreadable")
    db.with_suffix(".manifest.json").write_text("[]")  # valid JSON, but not a manifest object
    assert c.get(f"/v1/sessions/{day}/manifest", headers=h).status_code == 409
    assert api.band_paise(0.004) is None and api.band_paise(0.01) == 1
    assert api.same_text("\xe9", "\xe9") and not api.same_text("\xe9", "e")


def test_legacy_finalized_session_summaries_remain_visible(tmp_path, monkeypatch):
    day = "2026-12-23"
    db = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(db, "KOTAK", trade_date=day)
    w.add(_sym_event(61, "A", 1))
    w.close()
    c = sqlite3.connect(db)
    c.execute("drop table summary_publication")
    c.execute("update session_meta set finalized=1")
    c.commit()
    c.close()
    monkeypatch.setattr(data_server, "RECORDINGS_DIR", tmp_path)
    monkeypatch.setattr(data_server, "FILE_PREFIX", "kotak_full_")
    monkeypatch.setattr(data_server, "API_TOKEN", "t" * 64)
    r = TestClient(data_server.app).get(
        f"/v1/depth-summary?date={day}", headers={"Authorization": "Bearer " + "t" * 64}
    )
    assert r.status_code == 200 and r.json()["count"] == 1


def test_unverified_eod_rows_are_not_served(tmp_path):
    db = tmp_path / "unverified-eod.db"
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE eod_bhavcopy(symbol TEXT,trade_date TEXT,open REAL,high REAL,low REAL,"
        "close REAL,tot_vol INTEGER,deliv_qty INTEGER,deliv_pct REAL)"
    )
    conn.execute("INSERT INTO eod_bhavcopy VALUES('X','2026-01-01',1,1,1,1,1,1,100)")
    conn.commit()
    with pytest.raises(HTTPException) as exc:
        require_verified_eod(conn)
    conn.close()
    assert exc.value.status_code == 409


def test_download_slot_released_when_stream_never_starts(tmp_path, monkeypatch):
    monkeypatch.setattr(data_server, "_RECORDINGS_FD", os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY))
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", tmp_path / "snapshots")
    monkeypatch.setattr(data_server, "DOWNLOAD_SLOTS", __import__("threading").BoundedSemaphore(1))
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 1000)
    sha = hashlib.sha256(f.read_bytes()).hexdigest()
    for _ in range(3):
        response = data_server.verified_download(f, sha, 1000)
        del response
        gc.collect()  # client vanished before the body was iterated
    response = data_server.verified_download(f, sha, 1000)
    assert response.headers["content-length"] == "1000"
    del response
    gc.collect()
    os.close(data_server._RECORDINGS_FD)


def test_binary_artifacts_are_not_gzip_reencoded(tmp_path, monkeypatch):
    monkeypatch.setattr(data_server, "API_TOKEN", "t" * 64)
    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    snap = snaps / f"{data_server.FILE_PREFIX}2026-12-24.snapshot.db"
    snap.write_bytes(b"a" * 5000)
    record = {"file": snap.name, "size_bytes": 5000, "sha256": hashlib.sha256(b"a" * 5000).hexdigest()}
    data_server.snapshot_record(snap).write_text(json.dumps(record))
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", snaps)
    r = TestClient(data_server.app).get(
        "/v1/sessions/2026-12-24/snapshot",
        headers={"Authorization": "Bearer " + "t" * 64, "Accept-Encoding": "gzip"},
    )
    assert r.status_code == 200 and "content-encoding" not in r.headers
    assert r.headers["content-length"] == "5000"


# --- Snapshots ---


def test_snapshot_download_is_verified_against_its_record(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    w = FullDepthWriter(tmp_path / f"kotak_full_{day}.db", "KOTAK", flush_size=1)
    w.add(_band_tick(1000))
    w.close()
    token = "s" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "snaps"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 404
    made = c.post(f"/v1/sessions/{day}/snapshot", headers=h).json()
    snap = tmp_path / "snaps" / made["file"]
    assert snap.read_bytes()[18:20] == b"\x01\x01"  # rollback journal: opens without -wal/-shm
    got = c.get(f"/v1/sessions/{day}/snapshot", headers=h)
    assert got.status_code == 200 and hashlib.sha256(got.content).hexdigest() == made["sha256"]
    with api.SNAPSHOT_LOCK:  # a POST is replacing the file and its record
        busy = c.get(f"/v1/sessions/{day}/snapshot", headers=h)
    assert busy.status_code == 503 and busy.headers["retry-after"] == "5"
    snap.write_bytes(snap.read_bytes()[:-1] + b"\x00")
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 409


def test_snapshot_hash_runs_outside_the_snapshot_lock(tmp_path, monkeypatch):
    snaps = tmp_path / "snaps"
    snaps.mkdir()
    snap = snaps / f"{data_server.FILE_PREFIX}2026-12-24.snapshot.db"
    snap.write_bytes(b"b" * 100)
    data_server.snapshot_record(snap).write_text(
        json.dumps({"size_bytes": 100, "sha256": hashlib.sha256(b"b" * 100).hexdigest()})
    )
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", snaps)
    real = data_server.verified_download
    seen = []

    def spy(*args, **kwargs):
        seen.append(data_server.SNAPSHOT_LOCK.locked())
        return real(*args, **kwargs)

    monkeypatch.setattr(data_server, "verified_download", spy)
    response = data_server.get_snapshot("2026-12-24")
    assert seen == [False] and response.headers["content-length"] == "100"


def test_verified_download_closes_a_handed_in_descriptor_when_it_rejects(tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(b"x")
    fd = os.open(f, os.O_RDONLY)
    with pytest.raises(data_server.HTTPException) as exc:
        data_server.verified_download(f, None, 1, fd=fd)
    assert exc.value.status_code == 409
    with pytest.raises(OSError):
        os.fstat(fd)  # already closed


def test_verified_download_rejects_a_size_that_is_not_a_byte_count(tmp_path):
    artifact = tmp_path / "a.bin"
    artifact.write_bytes(b"x")
    for size in ("not-an-int", True, -1, 1.0):
        fd = os.open(artifact, os.O_RDONLY)
        with pytest.raises(HTTPException) as exc:
            data_server.verified_download(artifact, sha256(artifact), size, directory=tmp_path, fd=fd)
        assert exc.value.status_code == 409, size
        with pytest.raises(OSError):
            os.fstat(fd)  # the descriptor was closed, not leaked
    response = data_server.verified_download(artifact, sha256(artifact), 1, directory=tmp_path)
    response.background.func()  # releases the slot and the descriptor


def test_verified_download_closes_a_directory_descriptor(tmp_path):
    folder = tmp_path / "sub"
    folder.mkdir()
    fd = os.open(folder, os.O_RDONLY)
    with pytest.raises(HTTPException) as exc:
        data_server.verified_download(folder, "a" * 64, 0, directory=tmp_path, fd=fd)
    assert exc.value.status_code == 409
    with pytest.raises(OSError):
        os.fstat(fd)


def test_api_corrupt_session_db_and_snapshot_record_are_not_500(tmp_path, monkeypatch):
    day = "2026-01-05"
    db = tmp_path / f"kotak_full_{day}.db"
    db.write_bytes(b"not a database" * 100)
    db.with_suffix(".manifest.json").write_text(
        json.dumps({"finalized": True, "file": db.name, "sha256": "a" * 64, "size_bytes": 1400})
    )
    snaps = tmp_path / "s"
    snaps.mkdir()
    (snaps / f"kotak_full_{day}.snapshot.db").write_bytes(b"x")
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(snaps),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app, raise_server_exceptions=False)
    h = {"Authorization": f"Bearer {token}"}
    r = c.get(f"/v1/sessions/{day}/file", headers=h)
    assert r.status_code == 409 and "corrupt" in r.json()["detail"]
    for record in ("[]", "null", json.dumps({"sha256": "a" * 64, "size_bytes": "big"})):
        (snaps / f"kotak_full_{day}.snapshot.json").write_text(record)
        assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code in (404, 409), record


# --- Recorders: Login And Credentials ---


def test_recorders_load_dotenv_before_reading_settings():
    import angel_recorder
    import kotak_recorder

    source = open("recorder_common.py").read()
    assert source.index('load_dotenv(BASE / ".env")') < source.index("class Cfg")
    # Both brokers share the one settings object, so .env applies to them in the same way.
    assert kotak_recorder.config is angel_recorder.config is recorder_common.config


def test_kotak_login_refusal_is_distinguished_from_network_errors(monkeypatch):
    import kotak_recorder

    for key, value in {
        "KOTAK_CONSUMER_KEY": "k",
        "KOTAK_MOBILE_NUMBER": "+911",
        "KOTAK_UCC": "u",
        "KOTAK_MPIN": "1",
        "KOTAK_TOTP_SECRET": "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(kotak_recorder.time, "sleep", lambda _: None)

    class Refusing:
        def __init__(self, **_):
            pass

        def totp_login(self, **_):
            return {"error": "Invalid TOTP"}

    monkeypatch.setattr(kotak_recorder, "NeoAPI", Refusing)
    with pytest.raises(recorder_common.LoginRejected):
        kotak_recorder.get_authenticated_client()

    class Offline(Refusing):
        def totp_login(self, **_):
            raise ConnectionError("network down")

    monkeypatch.setattr(kotak_recorder, "NeoAPI", Offline)
    with pytest.raises(RuntimeError) as exc:
        kotak_recorder.get_authenticated_client()
    assert not isinstance(exc.value, recorder_common.LoginRejected)
    assert recorder_common.LOGIN_REJECTED_EXIT == 78


def test_a_refused_attempt_decides_the_outcome_even_if_the_next_times_out(monkeypatch):
    import kotak_recorder

    for key, value in {
        "KOTAK_CONSUMER_KEY": "k",
        "KOTAK_MOBILE_NUMBER": "+911",
        "KOTAK_UCC": "u",
        "KOTAK_MPIN": "1234",
        "KOTAK_TOTP_SECRET": "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(kotak_recorder.time, "sleep", lambda _: None)
    answers = iter([{"error": "Invalid MPIN 1234"}, ConnectionError("timed out")])

    class Client:
        def __init__(self, **_):
            pass

        def totp_login(self, **_):
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return answer

    monkeypatch.setattr(kotak_recorder, "NeoAPI", Client)
    with pytest.raises(recorder_common.LoginRejected) as exc:
        kotak_recorder.get_authenticated_client()
    assert "Invalid MPIN" in str(exc.value) and "1234" not in str(exc.value)
    assert os.environ.get("NEO_LOG_FILE_ENABLED") == "false"  # the Neo SDK writes no log file


def test_refused_login_during_reconnect_stops_instead_of_retrying(monkeypatch):
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._open = lambda on_ready: None

    def offline(_):
        raise ConnectionError("socket down")

    feed._run = offline
    calls = []

    def refuse():
        calls.append(1)
        raise recorder_common.LoginRejected("totp_validate failed: Invalid MPIN")

    monkeypatch.setattr(kotak_recorder, "get_authenticated_client", refuse)
    monkeypatch.setattr(recorder_common, "BACKOFF_SEC", (0, 0, 0, 0))
    assert feed._connect_with_backoff() is False
    assert calls == [1] and feed.login_refused and "Invalid MPIN" in feed.fatal_error


def test_only_credential_messages_count_as_refused_logins():
    import angel_recorder
    import kotak_recorder

    for module in (recorder_common,):
        assert module.credential_error("Invalid MPIN entered")
        assert module.credential_error(("Invalid totp", "AB1050"))
        assert not module.credential_error("Rate limit exceeded, invalid request count")
        assert not module.credential_error("Internal server error")
        assert not module.credential_error(None)


def test_credential_matching_uses_whole_words_and_ignores_temporary_errors():
    import angel_recorder
    import kotak_recorder

    temporary = [
        "gateway timeout mapping user session",
        "keeping connection alive failed",
        "dropping connection due to maintenance",
        "invalid response from upstream server",
        "Invalid API request",
    ]
    refused = [
        "Invalid MPIN",
        "Incorrect password",
        "OTP expired",
        "Account locked",
        "Unauthorized",
        "Invalid MPIN, please try again",
        "Account locked. Try again after 30 minutes",
        "Invalid UCC",
        "Invalid API Key",
        "Client Is Block For Trading",
    ]
    for module in (recorder_common,):
        assert not any(module.credential_error(m) for m in temporary)
        assert all(module.credential_error(m) for m in refused)
        assert (
            module.redact("bad key k1234 for user u-99", {"a": "k1234", "b": "u-99", "c": ""})
            == "bad key *** for user ***"
        )


# --- Recorders: Feeds (Kotak / Angel / OpenAlgo) ---


def test_broker_connect_attempts_are_bounded(monkeypatch):
    import angel_recorder
    import kotak_recorder

    for module, feed_class in (
        (kotak_recorder, kotak_recorder.FullDepthKotakFeed),
        (angel_recorder, angel_recorder.FullDepthAngelFeed),
    ):
        feed = feed_class.__new__(feed_class)
        feed._stop = threading.Event()
        feed._close_ws = lambda: None
        calls = {"count": 0}

        def fail(*_args, **_kwargs):
            calls["count"] += 1
            raise RuntimeError("offline")

        if module is kotak_recorder:
            feed._open = fail
            feed._run = lambda value, timeout=180: value
        else:
            feed._open = fail
        monkeypatch.setattr(module.config, "MAX_CONNECT_ATTEMPTS", 2)
        monkeypatch.setattr(recorder_common, "BACKOFF_SEC", (0,))
        assert feed._connect_with_backoff() is False
        assert calls["count"] == 2


def test_reconnect_exhaustion_sets_fatal_and_marks_gap_at_last_tick():
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed.last_tick_ts = 123.0
    feed.tick_queue = queue.Queue()
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._connect_with_backoff = lambda callback: False
    feed.reconnect()
    gap = feed.tick_queue.get_nowait()
    assert gap["type"] == "DISCONNECT" and gap["ts"] == 123.0
    assert feed._stop.is_set()
    assert "exhausted" in feed.fatal_error


def test_corrupt_nifty200_bytes_never_replace_the_cache(tmp_path, monkeypatch):
    good = "Company Name,Industry,Symbol,Series,ISIN Code\n" + "".join(f"C,I,S{i},EQ,X\n" for i in range(200))
    corrupt = SimpleNamespace(
        content=good.replace("S7,", "S\xe97,").encode("latin-1"), raise_for_status=lambda: None
    )
    monkeypatch.setattr(recorder_common.requests, "get", lambda *a, **k: corrupt)
    cache = tmp_path / "nifty200.csv"
    cache.write_text(good)
    os.utime(cache, (0, 0))  # stale: forces a refresh attempt
    assert "S7" in recorder_common.load_nifty200_symbols(cache) and cache.read_text() == good
    missing = tmp_path / "none.csv"
    symbols = recorder_common.load_nifty200_symbols(missing)  # no cache: used for this run only
    assert len(symbols) == 200 and not missing.exists()


def test_disconnect_after_silent_reconnect_is_stamped_at_the_reconnect():
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed.last_tick_ts, feed._connected_at = 100.0, 250.0
    feed.tick_queue = queue.Queue()
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._connect_with_backoff = lambda callback: False
    feed.reconnect()
    assert feed.tick_queue.get_nowait()["ts"] == 250.0


def test_disconnect_after_pre_open_connect_is_stamped_at_the_market_open():
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    # Connected at 08:58, no tick yet, socket found dead after the 09:15 open.
    feed.last_tick_ts, feed._connected_at, feed._open_ts = 0.0, 9000.0, 10000.0
    feed.tick_queue = queue.Queue()
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._connect_with_backoff = lambda callback: False
    feed.reconnect()
    assert feed.tick_queue.get_nowait()["ts"] == 10000.0


def test_broker_feed_non_finite_values_and_missing_volume_never_enter_carried_state():
    from kotak_recorder import FullDepthKotakFeed

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    info = {"segment": "CASH", "symbol": "SBIN"}
    keys = ("ltp", "cum_vol", "atp", "best_bid", "best_ask", "oi", "prev_close", "day_high", "day_low")
    fields = lambda **kw: {k: kw.get(k) for k in keys}
    nan, inf = float("nan"), float("inf")
    feed.emit_tick("k", info, 1.0, fields(ltp=nan, cum_vol=5))  # no traded price yet: skipped
    assert feed.tick_queue.empty() and "k" not in feed.last_state
    feed.emit_tick("k", info, 2.0, fields(ltp=100.0, cum_vol=10, atp=99.5, best_bid=99.9, best_ask=100.1))
    feed.emit_tick("k", info, 3.0, fields(ltp=inf, cum_vol=None, atp=nan, best_bid=nan, best_ask=100.2))
    feed.emit_tick("k", info, 4.0, fields(ltp=None, cum_vol=12, atp=None))
    first, carried, later = (feed.tick_queue.get_nowait() for _ in range(3))
    assert (carried["ltp"], carried["cum_vol"], carried["atp"], carried["best_bid"]) == (100.0, 10, 99.5, 99.9)
    assert carried["best_ask"] == 100.2
    assert (later["ltp"], later["cum_vol"], later["atp"]) == (100.0, 12, 99.5)
    assert all(not (isinstance(v, float) and not math.isfinite(v)) for v in feed.last_state["k"].values())


def test_recorder_queues_fail_loudly_when_capacity_is_exhausted():
    import kotak_recorder
    import openalgo

    broker = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    broker.tick_queue = queue.Queue(maxsize=1)
    broker.tick_queue.put_nowait({"type": "TICK"})
    broker._stop = threading.Event()
    broker.fatal_error = None
    with pytest.raises(RuntimeError, match="queue full"):
        broker._enqueue({"type": "TICK"})
    assert broker._stop.is_set() and broker.fatal_error

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = queue.Queue(maxsize=1)
    recorder.events.put_nowait({"type": "TICK"})
    recorder.stop = threading.Event()
    recorder.fatal_error = None
    with pytest.raises(RuntimeError, match="queue full"):
        recorder.emit({"type": "TICK"})
    assert recorder.stop.is_set() and recorder.fatal_error


def test_kotak_crossed_book_is_preserved_without_side_repair():
    from kotak_recorder import FullDepthKotakFeed

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    feed._resolve = lambda _: "nse_cm:1"
    feed.token_to_info = {"nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state = {}
    feed.last_tick_ts = 0
    feed.tick_queue = queue.Queue()
    message = SimpleNamespace(
        type="scrip",
        last_traded_price=100,
        volume_traded_today=10,
        average_trade_price=100,
        buy=[SimpleNamespace(price=101, quantity=5, orders=1)],
        sell=[SimpleNamespace(price=100, quantity=7, orders=2)],
        open_interest=0,
        close_price=99,
        high_price=102,
        low_price=98,
        last_update_time=1_700_000_000,
        total_buy_quantity=50,
        total_sell_quantity=70,
    )
    feed._on_message(message)
    recorded = feed.tick_queue.get_nowait()
    assert recorded["best_bid"] == 101
    assert recorded["best_ask"] == 100
    assert recorded["_depth"]["bids"][0]["price"] == 101
    assert recorded["_depth"]["asks"][0]["price"] == 100
    assert recorded["_depth"]["book_valid"] == 0


def test_kotak_feed_passes_ltq_and_bands_without_carry_forward():
    from kotak_recorder import FullDepthKotakFeed

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    feed._resolve = lambda m: m.key
    feed.token_to_info = {
        "nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"},
        "nse_cm:26000": {"segment": "INDEX", "symbol": "NIFTY 50", "token": "26000"},
    }
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    base = dict(
        type="scrip",
        key="nse_cm:1",
        last_traded_price=100,
        volume_traded_today=10,
        average_trade_price=100,
        buy=[SimpleNamespace(price=99.95, quantity=5, orders=1)],
        sell=[SimpleNamespace(price=100.05, quantity=7, orders=2)],
        open_interest=0,
        close_price=99,
        high_price=102,
        low_price=98,
        last_update_time=1,
        total_buy_quantity=5,
        total_sell_quantity=7,
    )
    feed._on_message(
        SimpleNamespace(**base, last_trade_qty=12, upper_circuit_limit=110.0, lower_circuit_limit=90.0)
    )
    feed._on_message(SimpleNamespace(**base))  # message without LTQ or band fields
    feed._on_message(
        SimpleNamespace(
            type="index",
            key="nse_cm:26000",
            last_traded_price=25000,
            close_price=1,
            high_price=1,
            low_price=1,
            upper_circuit_limit=1,
            lower_circuit_limit=1,
        )
    )
    a, b, idx = (feed.tick_queue.get_nowait() for _ in range(3))
    assert (a["last_traded_qty"], a["upper_circuit"], a["lower_circuit"]) == (12, 110.0, 90.0)
    assert (b["last_traded_qty"], b["upper_circuit"], b["lower_circuit"]) == (None, None, None)
    assert "upper_circuit" not in idx and "last_traded_qty" not in idx
    assert "last_traded_qty" not in feed.last_state["nse_cm:1"]  # not part of carried state


def test_kotak_subscribe_timeout_and_1980_epoch_expiry():
    import inspect

    import kotak_recorder

    assert inspect.signature(kotak_recorder.FullDepthKotakFeed._run).parameters["timeout"].default == 90
    expiry_2031 = dt.datetime(2031, 6, 26, 14, 30, tzinfo=IST).timestamp()
    row = {"lExpiryDate": str(int(expiry_2031 - kotak_recorder.FO_EPOCH_OFFSET))}
    assert kotak_recorder._expiry(row) == dt.date(2031, 6, 26)
    assert kotak_recorder._expiry({"lExpiryDate": str(int(expiry_2031))}) == dt.date(2031, 6, 26)


def test_kotak_malformed_expiry_skips_only_that_row():
    import kotak_recorder

    for value in (" ", "N/A", "1e400", str(10**20)):
        assert kotak_recorder._expiry({"lExpiryDate": value}) is None
    assert kotak_recorder._expiry({}) is None


def test_truncated_nifty200_download_never_replaces_the_cache(tmp_path, monkeypatch):
    import kotak_recorder

    cache = tmp_path / "nifty200.csv"
    good = "Company Name,Industry,Symbol,Series,ISIN Code\n" + "".join(f"C,I,S{i},EQ,X\n" for i in range(200))
    cache.write_text(good)
    os.utime(cache, (0, 0))  # stale: forces a refresh attempt
    short = SimpleNamespace(
        content=b"Company Name,Industry,Symbol,Series,ISIN Code\nC,I,ONLY,EQ,X\n",
        raise_for_status=lambda: None,
    )
    monkeypatch.setattr(kotak_recorder.requests, "get", lambda *a, **k: short)
    assert len(kotak_recorder.load_nifty200_symbols(str(cache))) == 200
    assert cache.read_text() == good


def test_angel_crossed_book_is_preserved_without_side_repair():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    exchange_type = next(iter(angel_recorder.EXCH_NAME))
    key = f"{angel_recorder.EXCH_NAME[exchange_type]}:1"
    feed.token_to_info = {key: {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state = {}
    feed.last_tick_ts = 0
    feed.tick_queue = queue.Queue()
    feed._on_message(
        {
            "exchange_type": exchange_type,
            "token": "1",
            "last_traded_price": 10000,
            "volume_trade_for_the_day": 10,
            "average_traded_price": 10000,
            "closed_price": 9900,
            "high_price_of_the_day": 10200,
            "low_price_of_the_day": 9800,
            "best_5_buy_data": [{"price": 10100, "quantity": 5, "orders": 1}],
            "best_5_sell_data": [{"price": 10000, "quantity": 7, "orders": 2}],
            "exchange_timestamp": 1_700_000_000_123,
            "sequence_number": 4,
            "total_buy_quantity": 50,
            "total_sell_quantity": 70,
        }
    )
    recorded = feed.tick_queue.get_nowait()
    assert recorded["best_bid"] == 101
    assert recorded["best_ask"] == 100
    assert recorded["_depth"]["bids"][0]["price"] == 101
    assert recorded["_depth"]["asks"][0]["price"] == 100
    assert recorded["_depth"]["book_valid"] == 0


def test_angel_feed_converts_band_paise_and_never_carries_ltq():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    exchange_type = next(iter(angel_recorder.EXCH_NAME))
    key = f"{angel_recorder.EXCH_NAME[exchange_type]}:1"
    feed.token_to_info = {key: {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    base = {
        "exchange_type": exchange_type,
        "token": "1",
        "last_traded_price": 10000,
        "volume_trade_for_the_day": 10,
        "average_traded_price": 10000,
        "closed_price": 9900,
        "high_price_of_the_day": 10200,
        "low_price_of_the_day": 9800,
        "best_5_buy_data": [{"price": 9995, "quantity": 5, "orders": 1}],
        "best_5_sell_data": [{"price": 10005, "quantity": 7, "orders": 2}],
    }
    feed._on_message(
        {**base, "last_traded_quantity": 15, "upper_circuit_limit": 11005, "lower_circuit_limit": 9005}
    )
    feed._on_message({**base})
    a, b = feed.tick_queue.get_nowait(), feed.tick_queue.get_nowait()
    assert (a["last_traded_qty"], a["upper_circuit"], a["lower_circuit"]) == (15, 110.05, 90.05)
    assert (b["last_traded_qty"], b["upper_circuit"], b["lower_circuit"]) == (None, None, None)


def test_angel_unreadable_band_keeps_the_tick_and_its_book():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    exchange_type = next(iter(angel_recorder.EXCH_NAME))
    key = f"{angel_recorder.EXCH_NAME[exchange_type]}:1"
    feed.token_to_info = {key: {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    feed._on_message(
        {
            "exchange_type": exchange_type,
            "token": "1",
            "last_traded_price": 10000,
            "volume_trade_for_the_day": 10,
            "best_5_buy_data": [{"price": 9995, "quantity": 5, "orders": 1}],
            "best_5_sell_data": [{"price": 10005, "quantity": 7, "orders": 2}],
            "upper_circuit_limit": "",
            "lower_circuit_limit": "N/A",
        }
    )
    tick = feed.tick_queue.get_nowait()
    assert (tick["ltp"], tick["upper_circuit"], tick["lower_circuit"]) == (100.0, None, None)
    assert tick["_depth"] is not None
    for upper, lower in ((True, False), ([], {})):
        feed._on_message(
            {
                "exchange_type": exchange_type,
                "token": "1",
                "last_traded_price": 10000,
                "volume_trade_for_the_day": 11,
                "upper_circuit_limit": upper,
                "lower_circuit_limit": lower,
            }
        )
        tick = feed.tick_queue.get_nowait()
        assert (tick["upper_circuit"], tick["lower_circuit"]) == (None, None)


def test_angel_compact_fallback_accepts_only_exact_index_frame():
    import angel_recorder

    class BrokenParser:
        def _parse_binary_data(self, data):
            raise __import__("struct").error("truncated")

    parser = BrokenParser()
    bad = bytearray(51)
    bad[1] = angel_recorder.SmartWebSocketV2.NSE_CM
    bad[2:3] = b"1"
    with pytest.raises(__import__("struct").error):
        angel_recorder._parse(parser, bytes(bad))

    good = bytearray(51)
    good[0] = 2
    good[1] = angel_recorder.SmartWebSocketV2.NSE_CM
    token = angel_recorder.INDEX_TOKEN.encode()
    good[2 : 2 + len(token)] = token
    __import__("struct").pack_into("<q", good, 43, 2500000)
    parsed = angel_recorder._parse(parser, bytes(good))
    assert parsed["token"] == angel_recorder.INDEX_TOKEN
    assert parsed["last_traded_price"] == 2500000


def test_angel_sdk_logs_never_reach_a_file(tmp_path, monkeypatch):
    import logzero
    import angel_recorder

    monkeypatch.chdir(tmp_path)
    logzero.logfile(str(tmp_path / "app.log"), loglevel=logging.ERROR)  # what the SDK constructor does
    angel_recorder.silence_sdk_logs()
    logzero.logger.error("Request: {'password': '1234', 'totp': '999999'}")
    assert not (tmp_path / "app.log").exists() or "1234" not in (tmp_path / "app.log").read_text()


def test_angel_feed_connection_verifies_tls(monkeypatch):
    import angel_recorder

    captured = {}

    class FakeApp:
        def __init__(self, url, **kwargs):
            captured["url"] = url

        def run_forever(self, sslopt=None, **kwargs):
            captured["sslopt"] = sslopt

    monkeypatch.setattr(angel_recorder.websocket, "WebSocketApp", FakeApp)
    ws = SimpleNamespace(
        auth_token="Bearer x",
        api_key="k",
        client_code="c",
        feed_token="f",
        ROOT_URI="wss://smartapisocket.angelone.in/smart-stream",
        HEART_BEAT_INTERVAL=10,
        _on_open=None,
        _on_error=None,
        _on_close=None,
        _on_data=None,
        _on_ping=None,
        _on_pong=None,
    )
    angel_recorder.FullDepthAngelFeed._run_ws(ws)
    assert captured["sslopt"]["cert_reqs"] == ssl.CERT_REQUIRED and captured["sslopt"]["check_hostname"]


def test_angel_ignores_late_open_of_a_replaced_socket():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._ws = object()
    feed._on_ready = lambda: (_ for _ in ()).throw(AssertionError("must not queue RECONNECT"))
    feed._opened = threading.Event()
    feed._handle_open(object())
    assert not feed._opened.is_set()


def test_openalgo_callback_queues_and_main_thread_writes(tmp_path, monkeypatch):
    import openalgo

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = __import__("queue").Queue()
    recorder.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    recorder.last_state = {}
    recorder.warned_missing_ltp = set()
    recorder.warned_unknown = set()
    recorder.last_market_ts = 0.0
    recorder.subscription_ready = True
    recorder.connection_had_data = False
    recorder.writer = FullDepthWriter(tmp_path / "openalgo_full_2026-01-01.db", "OPENALGO", flush_size=1)
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    payload = json.dumps(
        {
            "type": "market_data",
            "exchange": "NSE",
            "symbol": "SBIN",
            "data": {
                "ltp": 100.0,
                "volume": 10,
                "timestamp": 1_700_000_000_123,
                "total_buy_qty": 123,
                "total_sell_qty": 456,
                "depth": {
                    "buy": [{"price": 99.95, "quantity": 5, "orders": 1}],
                    "sell": [{"price": 100.05, "quantity": 7, "orders": 2}],
                },
            },
        }
    )
    errors = []

    def callback():
        try:
            recorder.on_message(None, payload)
        except Exception as exc:  # pragma: no cover - assertion reports the original error
            errors.append(exc)

    thread = threading.Thread(target=callback)
    thread.start()
    thread.join()
    assert errors == []
    assert recorder.events.qsize() == 1
    assert recorder.drain() == 1
    recorder.writer.close()

    conn = sqlite3.connect(recorder.writer.path)
    assert conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0] == 1
    depth = conn.execute(
        "SELECT exchange_ts,total_buy_qty,total_sell_qty,bid_price_1,ask_price_1 FROM depth5"
    ).fetchone()
    conn.close()
    assert depth == (1700000000.123, 123, 456, 99.95, 100.05)


def test_openalgo_event_reads_ltq_and_band_aliases(tmp_path, monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = __import__("queue").Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    a = rec._market_event(msg({"ltp": 100, "ltq": 9, "upper_circuit_limit": 110, "lower_circuit_limit": 90}))
    b = rec._market_event(msg({"ltp": 100.05, "last_traded_quantity": 4, "upper_band": 111, "lcl": 91}))
    c = rec._market_event(msg({"ltp": 100.1}))
    assert (a["last_traded_qty"], a["upper_circuit"], a["lower_circuit"]) == (9, 110, 90)
    assert (b["last_traded_qty"], b["upper_circuit"], b["lower_circuit"]) == (4, 111, 91)
    assert (c["last_traded_qty"], c["upper_circuit"], c["lower_circuit"]) == (None, None, None)
    rec.info[("NSE_INDEX", "NIFTY")] = {"exchange": "NSE_INDEX", "symbol": "NIFTY", "segment": "INDEX"}
    idx = rec._market_event(
        {"type": "market_data", "exchange": "NSE_INDEX", "symbol": "NIFTY", "data": {"ltp": 25000, "ltq": 75}}
    )
    assert idx["last_traded_qty"] is None


def test_openalgo_non_finite_values_never_enter_carried_state(monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    a = rec._market_event(msg({"ltp": 100, "atp": 99.5, "volume": 10}))
    b = rec._market_event(msg({"ltp": "NaN", "atp": float("inf"), "volume": 1e30, "oi": "nan"}))
    assert (b["ltp"], b["atp"], b["cum_vol"], b["oi"]) == (100.0, 99.5, 10, 0)
    assert all(not (isinstance(v, float) and v != v) for v in rec.last_state[("NSE", "SBIN")].values())
    assert a["ltp"] == 100.0


def test_negative_oi_is_never_carried_into_later_ticks(tmp_path, monkeypatch):
    import openalgo
    from kotak_recorder import FullDepthKotakFeed

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NFO", "SBINFUT"): {"exchange": "NFO", "symbol": "SBINFUT", "segment": "FUT"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NFO", "symbol": "SBINFUT", "data": data}
    rec._market_event(msg({"ltp": 800, "volume": 10, "oi": 500}))
    bad = rec._market_event(msg({"ltp": 801, "volume": -3, "oi": -5}))
    later = rec._market_event(msg({"ltp": 802, "volume": 12}))  # partial packet without OI
    assert (bad["oi"], bad["cum_vol"], later["oi"], later["cum_vol"]) == (500, 10, 500, 12)

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    info = {"segment": "FUT", "symbol": "SBIN"}
    keys = ("ltp", "cum_vol", "atp", "best_bid", "best_ask", "oi", "prev_close", "day_high", "day_low")
    fields = lambda **kw: {k: kw.get(k) for k in keys}
    feed.emit_tick("k", info, 1.0, fields(ltp=800.0, cum_vol=10, oi=500))
    feed.emit_tick("k", info, 2.0, fields(ltp=801.0, cum_vol=11, oi=-5))
    feed.emit_tick("k", info, 3.0, fields(ltp=802.0, cum_vol=12))
    ticks = [feed.tick_queue.get_nowait() for _ in range(3)]
    assert [t["oi"] for t in ticks] == [500, 500, 500]

    w = FullDepthWriter(tmp_path / "kotak_full_2026-01-05.db", "KOTAK", flush_size=1)
    assert all(w.add({**t, "ts": 1000.0 + n}) is not None for n, t in enumerate(ticks))
    w.close()


def test_openalgo_malformed_packets_become_warnings_and_stale_close_is_ignored(monkeypatch):
    import openalgo

    assert openalgo.epoch_seconds(float("inf")) is None and openalgo.epoch_seconds("nan") is None
    assert openalgo.levels([{"price": "100.5", "quantity": "12.0", "orders": 2}])[0]["quantity"] == 12
    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    bad = {
        "type": "market_data",
        "exchange": "NSE",
        "symbol": "SBIN",
        "data": {"ltp": 100, "depth": {"buy": [{"price": 99, "quantity": "abc"}]}},
    }
    rec.on_message(None, json.dumps(bad))
    warning = rec.events.get_nowait()
    assert warning["type"] == "FEED_WARNING" and "NSE:SBIN" in warning["message"]
    rec.ws, rec.stop, rec.stale_disconnect_queued = object(), threading.Event(), False
    rec.on_close(object(), None, None)  # close of an older socket
    assert rec.events.empty()


def test_openalgo_rejects_plaintext_remote_url_and_partial_subscription_ack():
    import openalgo

    assert openalgo.validate_ws_url("ws://127.0.0.1:8765")
    assert openalgo.validate_ws_url("wss://market.example.com/ws")
    with pytest.raises(ValueError, match="only on loopback"):
        openalgo.validate_ws_url("ws://10.20.0.4:8765")

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = queue.Queue()
    recorder.pending_subscriptions = {"depth-0": 2}
    recorder.subscription_ready = False
    recorder.failure_reason = None

    class Socket:
        closed = False

        def close(self):
            self.closed = True

    socket = Socket()
    recorder.on_message(
        socket,
        json.dumps(
            {
                "type": "subscribe",
                "status": "success",
                "request_id": "depth-0",
                "subscriptions": [{"symbol": "AAA", "status": "success"}],
            }
        ),
    )
    assert socket.closed
    assert not recorder.subscription_ready
    assert "subscription failed" in recorder.failure_reason
    assert recorder.events.get_nowait()["type"] == "SUBSCRIPTION_ERROR"


def test_openalgo_non_object_messages_and_malformed_acks_do_not_raise():
    import openalgo

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = queue.Queue()
    recorder.subscription_ready, recorder.failure_reason = False, None

    class Socket:
        closed = False

        def close(self):
            self.closed = True

    for raw in ("[]", "null", "123", '"hello"'):
        recorder.on_message(Socket(), raw)
        assert recorder.events.get_nowait()["type"] == "FEED_WARNING"
    for subscriptions in (["bad"], "bad", [None]):
        recorder.pending_subscriptions = {"depth-0": 1}
        socket = Socket()
        ack = {"type": "subscribe", "status": "success", "request_id": "depth-0", "subscriptions": subscriptions}
        recorder.on_message(socket, json.dumps(ack))
        assert socket.closed and not recorder.subscription_ready
        assert recorder.events.get_nowait()["type"] == "SUBSCRIPTION_ERROR"


def test_openalgo_typeless_error_frame_fails_fast():
    import openalgo

    r = openalgo.Recorder.__new__(openalgo.Recorder)
    r.events = queue.Queue()
    r.failure_reason = None

    class Socket:
        closed = False

        def close(self):
            self.closed = True

    s = Socket()
    r.on_message(s, json.dumps({"status": "error", "message": "Invalid API key"}))
    assert s.closed and "Invalid API key" in r.failure_reason
    assert r.events.get_nowait()["type"] == "FEED_ERROR"


def test_openalgo_nan_depth_price_is_an_empty_level_and_ack_timer_starts_after_last_batch(monkeypatch):
    import openalgo

    assert openalgo.levels([{"price": "NaN", "quantity": 5}])[0]["price"] == 0.0
    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.items = [{"exchange": "NSE", "symbol": f"S{i}"} for i in range(250)]
    sent = []
    rec.ws = SimpleNamespace(send=sent.append)
    monkeypatch.setattr(openalgo.time, "sleep", lambda _: None)
    before = time.time()
    rec.subscribe()
    assert len(sent) == 3 and rec.subscribed_at >= before


def test_login_retry_uses_a_fresh_totp_window(monkeypatch):
    clock = {"t": 30 * 1000 + 5.0}
    monkeypatch.setattr(recorder_common.time, "time", lambda: clock["t"])
    monkeypatch.setattr(recorder_common.time, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    windows = []

    def attempt():
        windows.append(int(clock["t"] // 30))
        if len(windows) < 3:
            raise RuntimeError("timeout")  # the broker may already have used this code
        return "client"

    assert recorder_common.login("X", {}, attempt, attempts=3) == "client"
    assert len(set(windows)) == 3  # no TOTP code is sent twice


def test_watchdog_reopens_a_dead_socket_before_the_open_but_ignores_pre_open_silence():
    calls = []

    class Stop:
        def __init__(self):
            self.n = 0

        def wait(self, _):
            self.n += 1
            return self.n > 1  # one watchdog round

    for dead, expected in ((True, 1), (False, 0)):
        feed = recorder_common.BrokerFeed.__new__(recorder_common.BrokerFeed)
        now_ts = time.time()
        feed._stop, feed._open_ts, feed._close_ts = Stop(), now_ts + 3600, now_ts + 7200  # 1 h before open
        feed.last_tick_ts, feed._connected_at = 0.0, now_ts - 3600  # silent for an hour: normal pre-open
        feed._heartbeat = lambda current: None
        feed._is_dead = lambda dead=dead: dead
        calls.clear()
        feed.reconnect = lambda: calls.append(1)
        feed._watch()
        assert len(calls) == expected


def test_failed_subscribe_does_not_count_the_outage_twice(monkeypatch):
    import angel_recorder

    clock = {"t": 1000.0}
    monkeypatch.setattr(angel_recorder.time, "time", lambda: clock["t"])
    monkeypatch.setattr(angel_recorder.time, "sleep", lambda s: None)
    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed.tick_queue, feed._stop, feed.fatal_error = queue.Queue(), threading.Event(), None
    feed.last_tick_ts, feed._connected_at, feed._open_ts = 1000.0, 0.0, 0.0
    feed._opened = threading.Event()
    feed.token_to_info = {"nse_cm:1": {"segment": "CASH", "exch_seg": "nse_cm", "token": "1"}}
    feed._close_ws = lambda: None

    def broken_subscribe(*_):
        raise RuntimeError("subscribe refused")

    def connect(on_ready):
        feed._on_ready = on_ready
        for subscribe, at in ((broken_subscribe, 1010.0), (lambda *_: None, 1030.0)):
            clock["t"] = at
            feed._ws = SimpleNamespace(subscribe=subscribe)
            feed._handle_open(feed._ws)
        return True

    feed._connect_with_backoff = connect
    feed.reconnect()
    events = [feed.tick_queue.get_nowait() for _ in range(feed.tick_queue.qsize())]
    assert [e["type"] for e in events] == ["DISCONNECT", "RECONNECT", "DISCONNECT", "RECONNECT"]
    assert sum(e["gap_sec"] for e in events if e["type"] == "RECONNECT") == 30.0  # 1000 -> 1030


def test_book_with_one_empty_side_has_no_best_price_on_that_side(monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    level = lambda price: [{"price": price, "quantity": 5, "orders": 1}]
    rec._market_event(msg({"ltp": 100, "depth": {"buy": level(99.9), "sell": level(100.1)}}))
    upper = rec._market_event(msg({"ltp": 101, "depth": {"buy": level(101), "sell": []}}))  # no sellers
    assert (upper["best_bid"], upper["best_ask"]) == (101.0, 0.0)
    no_book = rec._market_event(msg({"ltp": 101}))  # a packet without a book keeps the last quote
    assert (no_book["best_bid"], no_book["best_ask"]) == (101.0, 0.0)

    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed.token_to_info = {
        "nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1", "exch_seg": "nse_cm"}
    }
    feed._alias, feed.last_state = {}, {}
    feed.in_market = lambda ts: True
    seen = []
    feed.emit_tick = lambda key, info, ts, new, extras=None, depth=None: seen.append(new)
    lvl = SimpleNamespace(price=99.5, quantity=5, orders=1)
    m = SimpleNamespace(
        type="scrip",
        exchange_segment="nse_cm",
        instrument_token="1",
        buy=[lvl],
        sell=[],
        last_traded_price=99.5,
        volume_traded_today=10,
        average_trade_price=99.5,
        open_interest=0,
        close_price=99,
        high_price=100,
        low_price=99,
    )
    feed._on_message(m)
    assert (seen[0]["best_bid"], seen[0]["best_ask"]) == (99.5, 0.0)


def test_openalgo_failed_reconnect_attempt_adds_no_second_disconnect():
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events, rec.stop, rec.stale_disconnect_queued = queue.Queue(), threading.Event(), False
    rec.ws = object()
    rec.authenticated, rec.disconnect_since = True, None
    rec.on_close(rec.ws)  # the live connection drops
    first = rec.disconnect_since
    assert rec.events.get_nowait()["type"] == "DISCONNECT"
    rec.ws = object()  # a reconnect attempt that never authenticates
    rec.on_close(rec.ws)
    assert rec.events.empty() and rec.disconnect_since == first  # the gap still starts at the drop


def test_openalgo_callbacks_of_a_replaced_socket_change_nothing():
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.ws, old = object(), SimpleNamespace(close=lambda: (_ for _ in ()).throw(AssertionError("closed")))
    rec.stop, rec.stale_disconnect_queued = threading.Event(), False
    rec.authenticated, rec.socket_open_at, rec.failure_reason = True, 99.0, None
    emitted = []
    rec.emit = emitted.append
    rec.on_message(old, json.dumps({"type": "auth", "status": "error", "message": "old socket"}))
    rec.on_open(old)
    rec.on_error(old, "old socket error")
    rec.on_close(old)
    assert emitted == [] and rec.failure_reason is None and rec.socket_open_at == 99.0 and rec.authenticated
    with pytest.raises(ValueError):
        openalgo.whole(True)  # a boolean is not a quantity


def test_angel_non_finite_circuit_limit_is_absent(monkeypatch):
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed.token_to_info = {
        "nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1", "exch_seg": "nse_cm"}
    }
    feed.in_market = lambda ts: True
    seen = []
    feed.emit_tick = lambda key, info, ts, new, extras=None, depth=None: seen.append(extras)
    packet = {
        "exchange_type": angel_recorder.EXCH_TYPE["nse_cm"],
        "token": "1",
        "last_traded_price": 10000,
        "upper_circuit_limit": "inf",
        "lower_circuit_limit": "nan",
    }
    feed._on_message(packet)
    assert seen[0]["upper_circuit"] is None and seen[0]["lower_circuit"] is None


def test_boolean_timestamps_and_numbers_are_not_read_as_one():
    import kotak_recorder
    import openalgo

    assert openalgo.epoch_seconds(True) is None and openalgo.epoch_seconds(1735689600) == 1735689600
    assert kotak_recorder._expiry({"lExpiryDate": True}) is None
    assert eod_loader.number(True, int) is None and eod_loader.number("12", int) == 12


def test_market_times_without_a_leading_zero_are_understood(tmp_path, monkeypatch, capsys):
    import telegram_notify as tn

    monkeypatch.setenv("FULL_DEPTH_MARKET_OPEN", "9:15")
    monkeypatch.setenv("FULL_DEPTH_MARKET_CLOSE", "soon")
    settings = tn.Settings()
    assert (settings.market_open, settings.market_close) == ("09:15", "15:30")
    assert "FULL_DEPTH_MARKET_CLOSE='soon' is not HH:MM" in capsys.readouterr().out
    assert data_server.padded_hhmm("9:15", "09:15") == "09:15"
    assert data_server.padded_hhmm("bad", "15:30") == "15:30"


def test_openalgo_symbol_cache_rejects_bad_body_and_keeps_good_cache(tmp_path, monkeypatch):
    import openalgo

    monkeypatch.setattr(openalgo, "BASE", tmp_path)
    good = "Company Name,Industry,Symbol,Series,ISIN Code\n" + "\n".join(
        f"C{i},I,SYM{i},EQ,X{i}" for i in range(200)
    )
    cache = tmp_path / "data/nifty200.csv"
    cache.parent.mkdir()
    cache.write_text(good)
    os.utime(cache, (0, 0))  # stale: forces a refresh attempt

    class Html:
        content = b"<html>blocked</html>"

        def raise_for_status(self):
            return None

    monkeypatch.setattr(recorder_common.requests, "get", lambda *a, **k: Html())
    rows = openalgo.nifty200()
    assert len(rows) == 200 and cache.read_text() == good  # an HTML error page does not replace the cache


def test_openalgo_rejects_cross_exchange_key_collision(tmp_path, monkeypatch):
    import openalgo

    csv_file = tmp_path / "inst.csv"
    csv_file.write_text("exchange,symbol,segment\nNSE,SBIN,CASH\nBSE,SBIN,CASH\n")
    monkeypatch.setenv("OPENALGO_INSTRUMENTS_FILE", str(csv_file))
    with pytest.raises(ValueError, match="distinct segment"):
        openalgo.instruments()
    csv_file.write_text("exchange,symbol,segment\nNSE,SBIN,CASH\nBSE,SBIN,BSE_CASH\n")
    assert len(openalgo.instruments()) == 2


def test_openalgo_refuses_stale_timer_above_publication_grace(monkeypatch):
    import openalgo

    monkeypatch.setattr(openalgo, "API_KEY", "k" * 16)
    monkeypatch.setattr(openalgo, "STALE_SEC", 39.0)
    with pytest.raises(ValueError, match="SUMMARY_IDLE_GRACE_SEC"):
        openalgo.Recorder()


def test_openalgo_pre_open_connect_is_not_stale_at_market_open():
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    open_ts = openalgo.today_ts(openalgo.MARKET_OPEN)
    # Connected and subscribed at 08:58; no packet arrives before the open.
    rec.subscription_ready, rec.connected_at, rec.last_market_ts = True, open_ts - 17 * 60, 0.0
    assert rec.stale_gap_start(open_ts - 60) is None  # before the open
    assert rec.stale_gap_start(open_ts + 0.5) is None  # silence is counted from the open
    assert rec.stale_gap_start(open_ts + openalgo.STALE_SEC + 1) == open_ts
    rec.last_market_ts = open_ts + 10
    assert rec.stale_gap_start(open_ts + openalgo.STALE_SEC + 1) is None
    assert rec.stale_gap_start(open_ts + 11 + openalgo.STALE_SEC) == open_ts + 10
    rec.subscription_ready = False
    assert rec.stale_gap_start(open_ts + 3600) is None


def test_run_recorder_records_until_stop_and_exits_78_on_refusal(tmp_path, monkeypatch):
    monday_morning = dt.datetime(2026, 1, 5, 10, 0, tzinfo=recorder_common.IST)
    monkeypatch.setattr(recorder_common, "now", lambda: monday_morning)
    monkeypatch.setattr(recorder_common.config, "DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RECORDINGS_DIR", str(tmp_path / "rec"))
    monkeypatch.setattr(recorder_common.signal, "signal", lambda *args: None)  # keep pytest's handlers
    info = {"nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"}}

    class Feed(recorder_common.BrokerFeed):
        BROKER = "Fake"
        refuse = False

        def _connect(self, on_ready=None):
            for n in range(5):
                self.emit_tick(
                    "nse_cm:1",
                    info["nse_cm:1"],
                    1767587400 + n,
                    {
                        "ltp": 100 + n,
                        "cum_vol": n,
                        "atp": 100,
                        "best_bid": 99.95,
                        "best_ask": 100.05,
                        "oi": 0,
                        "prev_close": 99,
                        "day_high": 105,
                        "day_low": 98,
                    },
                )
            if self.refuse:
                self.login_refused, self.fatal_error = True, "Invalid MPIN"
            self._stop.set()  # the loop ends; the finally block still writes every queued tick

        def _close_ws(self):
            pass

        def _is_dead(self):
            return False

    recorder_common.run_recorder("Fake", "FAKE", lambda: object(), lambda client: (info, {}), Feed)
    db = tmp_path / "rec" / "fake_full_2026-01-05.db"
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0] == 5
    events = [r[0] for r in conn.execute("SELECT event_type FROM feed_events ORDER BY id")]
    conn.close()
    assert events[0] == "CONNECT" and events[-1] == "SESSION_END"

    Feed.refuse = True
    with pytest.raises(SystemExit) as exc:
        recorder_common.run_recorder("Fake", "FAKE", lambda: object(), lambda client: (info, {}), Feed)
    assert exc.value.code == recorder_common.LOGIN_REJECTED_EXIT

    def refused_login():
        raise recorder_common.LoginRejected("Invalid MPIN")

    with pytest.raises(SystemExit) as exc:
        recorder_common.run_recorder("Fake", "FAKE", refused_login, lambda client: (info, {}), Feed)
    assert exc.value.code == recorder_common.LOGIN_REJECTED_EXIT

    (tmp_path / "nse_holidays.txt").write_text("2026-01-05\n")
    recorder_common.run_recorder("Fake", "FAKE", refused_login, lambda client: (info, {}), Feed)  # no login


# --- EOD Loader And Holiday Lists ---


def test_eod_fetch_keeps_all_eq_and_rejects_partial(monkeypatch):
    csv_text = """SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER
AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,500,50
BBB,EQ,01-Jan-2026,20,21,19,20.5,2000,1000,50
INDEX,IN,01-Jan-2026,1,1,1,1,1,,
"""

    class Response:
        status_code = 200
        content = csv_text.encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader.requests, "get", lambda *args, **kwargs: Response())
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 2)
    rows = eod_loader.fetch(dt.date(2026, 1, 1))
    assert [row[0] for row in rows] == ["AAA", "BBB"]
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 3)
    with pytest.raises(ValueError, match="partial NSE EQ"):
        eod_loader.fetch(dt.date(2026, 1, 1))


def test_eod_fetch_rejects_high_below_low_and_delivery_above_traded(monkeypatch):
    header = (
        "SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER\n"
    )
    body = {"text": ""}

    class Response:
        status_code = 200

        @property
        def content(self):
            return (header + body["text"]).encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader.requests, "get", lambda *args, **kwargs: Response())
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    day = dt.date(2026, 1, 1)
    body["text"] = "AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,1000,100\n"  # delivery == traded is valid
    assert len(eod_loader.fetch(day)) == 1
    body["text"] = "AAA,EQ,01-Jan-2026,10,10.0000000001,10.0000000005,10,1000,500,50\n"  # rounding only
    assert len(eod_loader.fetch(day)) == 1
    body["text"] = "AAA,EQ,01-Jan-2026,10,9,11,10.5,1000,500,50\n"
    with pytest.raises(ValueError, match="high 9.0 below low 11.0"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,1001,100\n"
    with pytest.raises(ValueError, match="delivers 1001 of 1000 traded"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,12,11,9,10.5,1000,500,50\n"
    with pytest.raises(ValueError, match="open 12.0 outside low 9.0 - high 11.0"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,10,11,9,8.5,1000,500,50\n"
    with pytest.raises(ValueError, match="close 8.5 outside"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,11.0000000001,11,9,9,1000,500,50\n"  # rounding at the edge
    assert len(eod_loader.fetch(day)) == 1


def test_eod_fetch_rejects_malformed_date_and_delivery(monkeypatch):
    template = """SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER
AAA,EQ,{date},10,11,9,10.5,1000,{qty},{pct}
"""

    class Response:
        status_code = 200

        def __init__(self, text):
            self.content = text.encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response(template.format(date="bad-date", qty=500, pct=50)),
    )
    with pytest.raises(ValueError, match="incomplete required EOD row"):
        eod_loader.fetch(dt.date(2026, 1, 1))

    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response(template.format(date="01-Jan-2026", qty="", pct="")),
    )
    with pytest.raises(ValueError, match="invalid delivery EOD row"):
        eod_loader.fetch(dt.date(2026, 1, 1))


def test_eod_fetch_rejects_non_finite_numbers(monkeypatch):
    class Response:
        status_code = 200

        def __init__(self, row):
            header = (
                "SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,"
                "TTL_TRD_QNTY,DELIV_QTY,DELIV_PER\n"
            )
            self.content = (header + row + "\n").encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response("AAA,EQ,01-Jan-2026,nan,11,9,10,100,50,50"),
    )
    with pytest.raises(ValueError, match="non-finite"):
        eod_loader.fetch(dt.date(2026, 1, 1))

    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response("AAA,EQ,01-Jan-2026,10,11,9,10,100,50,inf"),
    )
    with pytest.raises(ValueError, match="invalid delivery"):
        eod_loader.fetch(dt.date(2026, 1, 1))


def test_eod_sync_fails_closed_on_unlisted_weekday_404(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 19, 0, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader, "fetch", lambda day, minimum_rows=None: [])
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="EOD verification failed"):
        eod_loader.sync(1)


@pytest.mark.parametrize("hour, fails", [(10, False), (18, False), (20, True)])
def test_eod_today_missing_is_a_failure_only_after_the_deadline(tmp_path, monkeypatch, hour, fails):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, hour, 30, 0)  # 10:30 is a catch-up run after a reboot
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)

    def fetch(day, minimum_rows=None):
        if day == dt.date(2026, 12, 24):
            return []  # NSE has not published today's file
        return [("TCS", day.isoformat(), 1, 2, 0.5, 1.5, 10, 5, 50.0)]

    monkeypatch.setattr(eod_loader, "fetch", fetch)
    if fails:
        with pytest.raises(RuntimeError, match="2026-12-24 bhavcopy missing"):
            eod_loader.sync(1)
    else:
        assert eod_loader.sync(1) == 1


def test_eod_deadline_is_compared_as_a_time_and_bad_settings_are_named(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 18, 45, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        eod_loader,
        "fetch",
        lambda day, minimum_rows=None: (
            [] if day == dt.date(2026, 12, 24) else [("TCS", day.isoformat(), 1, 2, 0.5, 1.5, 10, 5, 50.0)]
        ),
    )
    monkeypatch.setattr(eod_loader, "TODAY_DEADLINE", "8:00")  # 18:45 is after 08:00, not before
    with pytest.raises(RuntimeError, match="2026-12-24 bhavcopy missing"):
        eod_loader.sync(1)
    monkeypatch.setattr(eod_loader, "TODAY_DEADLINE", "eight")
    with pytest.raises(RuntimeError, match="EOD_TODAY_DEADLINE must be HH:MM"):
        eod_loader.sync(1)
    monkeypatch.setattr(eod_loader, "TODAY_DEADLINE", "20:00")
    monkeypatch.setenv("EOD_RETRY_SEC", "nan")
    with pytest.raises(RuntimeError, match="EOD_RETRY_SEC"):
        eod_loader.sync(1)


def test_eod_text_retry_setting_is_a_named_error(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setenv("EOD_RETRY_SEC", "abc")
    with pytest.raises(RuntimeError, match="EOD_RETRY_SEC must be 0 or more seconds; got 'abc'"):
        eod_loader.sync(1)


def test_eod_newest_session_is_compared_with_the_latest_earlier_one(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 19, 0, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    conn = eod_loader.connect()
    conn.execute(
        "INSERT INTO eod_sessions(trade_date,row_count,downloaded_ts,complete) VALUES('2026-12-23',2000,1,1)"
    )
    conn.commit()
    conn.close()
    seen = []
    monkeypatch.setattr(
        eod_loader, "fetch", lambda day, minimum_rows=None: seen.append((day, minimum_rows)) or []
    )
    with pytest.raises(RuntimeError):
        eod_loader.sync(1)
    assert seen[0] == (dt.date(2026, 12, 24), 1800)  # 90% of the earlier session


def test_eod_database_uses_rollback_journal(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    conn = eod_loader.connect()
    assert conn.execute("pragma journal_mode").fetchone()[0] == "delete"
    conn.close()
    assert sorted(x.name for x in tmp_path.iterdir()) == ["eod.db"]


def test_eod_holidays_accept_inline_comments(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    (tmp_path / "nse_holidays.txt").write_text("# list\n2026-10-02  # Gandhi Jayanti\n\n")
    assert eod_loader.holidays() == {"2026-10-02"}


def test_listed_holiday_detection(tmp_path):
    (tmp_path / "nse_holidays.txt").write_text("# header\n2026-10-02  # Gandhi Jayanti\n")
    assert is_listed_holiday(tmp_path, dt.date(2026, 10, 2))
    assert not is_listed_holiday(tmp_path, dt.date(2026, 10, 5))
    assert not is_listed_holiday(tmp_path / "missing", dt.date(2026, 10, 2))


# --- Historical Downloader: history_common, Upstox and Angel One (Offline, Mocked HTTP) ---

IST_TZ = dt.timezone(dt.timedelta(hours=5, minutes=30))


def _expiry_ms(day):
    """Return 15:30 IST on the given day in epoch milliseconds, the way Upstox sends expiries."""
    return int(dt.datetime.combine(day, dt.time(15, 30), IST_TZ).timestamp() * 1000)


def _uh_fixture(monkeypatch, tmp_path, fail_keys=(), rate_limited=None, extra=(), broken=None, holidays=()):
    """Patch history_common's HTTP with a fake Upstox; return (history_common, call log).

    The fake serves 160 equities, NIFTY and any extra instruments. fail_keys get HTTP 400;
    rate_limited and broken are {"left": n} counters for HTTP 429 replies and truncated bodies.
    Each candle request answers one candle on the last weekday of the requested range.
    """
    import gzip as _gzip

    hc.STOP.clear()
    monkeypatch.setattr(hc, "sleep", lambda seconds: None)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)  # pacing has its own test
    monkeypatch.setattr(hc, "start_watchdog", lambda: None)
    monkeypatch.setattr(hc, "read_holiday_file", lambda path=None: set())
    instruments = [
        {
            "instrument_key": f"NSE_EQ|K{i:03d}",
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "trading_symbol": f"S{i:03d}",
        }
        for i in range(160)
    ]
    instruments += [
        {"instrument_key": "NSE_INDEX|Nifty 50", "segment": "NSE_INDEX", "trading_symbol": "NIFTY"}
    ]
    instruments += list(extra)
    symbols = "Symbol\n" + "\n".join(f"S{i:03d}" for i in range(160))
    calls = {"n": 0, "urls": []}

    def fake_download(url, attempts=4):
        if url == uh.INSTRUMENTS_URL:
            return _gzip.compress(json.dumps(instruments).encode())
        return symbols.encode()

    def fake_http_get(url, timeout=30.0, headers=None):
        if url == uh.HOLIDAYS_URL:
            return json.dumps({"status": "success", "data": holidays}).encode()
        calls["n"] += 1
        calls["urls"].append(url)
        if rate_limited is not None and rate_limited["left"] > 0:
            rate_limited["left"] -= 1
            raise _urlerr.HTTPError(url, 429, "slow", {"Retry-After": "3"}, io.BytesIO(b""))
        if broken is not None and broken["left"] > 0:
            broken["left"] -= 1
            raise __import__("http.client").client.IncompleteRead(b"partial")
        for key in fail_keys:
            if _urlparse.quote(key, safe="") in url:
                raise _urlerr.HTTPError(url, 400, "bad", {}, io.BytesIO(b'{"err":"Invalid date range"}'))
        if "/intraday/" in url:
            day = dt.datetime.now(IST_TZ).date()
        else:
            day = dt.date.fromisoformat(url.rstrip("/").split("/")[-2])
            while day.weekday() >= 5:
                day -= dt.timedelta(days=1)
        stamp = (
            f"{day.isoformat()}T00:00:00+05:30" if "/days/" in url else f"{day.isoformat()}T15:29:00+05:30"
        )
        return json.dumps(
            {"status": "success", "data": {"candles": [[stamp, 1, 2, 0.5, 1.5, 100, 7]]}}
        ).encode()

    monkeypatch.setattr(hc, "download", fake_download)
    monkeypatch.setattr(hc, "http_get", fake_http_get)
    return hc, calls


def _uh_run(tmp_path, *args):
    return uh.main(["--data-dir", str(tmp_path), "run", "--min-free-gb", "0", *args])


def _uh_db(tmp_path):
    return sqlite3.connect(tmp_path / "upstox" / "upstox_history.db")


def test_history_chunks_are_fixed_windows_without_gaps():
    assert hc.chunk_of(dt.date(2022, 1, 15), ("months", 1)) == (dt.date(2022, 1, 1), dt.date(2022, 1, 31))
    assert hc.chunk_of(dt.date(1995, 6, 1), ("months", 120)) == (dt.date(1990, 1, 1), dt.date(1999, 12, 31))
    assert hc.chunk_of(dt.date(2026, 12, 25), ("months", 120)) == (dt.date(2020, 1, 1), dt.date(2029, 12, 31))
    start, end = hc.chunk_of(dt.date(2024, 5, 17), ("days", 30))
    assert (end - start).days == 29 and start <= dt.date(2024, 5, 17) <= end
    for spec in (("months", 1), ("months", 3), ("days", 30), ("days", 2000)):
        windows = list(hc.chunks_backwards(dt.date(2026, 12, 25), dt.date(2019, 2, 3), spec))
        assert all(a[0] == b[1] + dt.timedelta(days=1) for a, b in zip(windows, windows[1:]))
        assert windows[0][0] <= dt.date(2026, 12, 25) <= windows[0][1] and windows[-1][0] <= dt.date(
            2019, 2, 3
        )


def test_history_calendar_settled_day():
    cal = hc.Calendar({dt.date(2026, 12, 25)})  # Friday holiday
    at = lambda *a: dt.datetime(*a, tzinfo=IST_TZ)
    assert cal.settled(at(2026, 12, 24, 15, 0)) == dt.date(2026, 12, 23)  # before close: previous session
    assert cal.settled(at(2026, 12, 24, 16, 0)) == dt.date(2026, 12, 24)  # after close
    assert cal.settled(at(2026, 12, 27, 10, 0)) == dt.date(2026, 12, 24)  # Sunday after a Friday holiday
    assert cal.settled(at(2026, 12, 29, 19, 0), cap=dt.date(2026, 12, 22)) == dt.date(2026, 12, 22)


def test_history_holiday_file_accepts_bom_and_comments(tmp_path):
    path = tmp_path / "nse_holidays.txt"
    path.write_bytes(b"\xef\xbb\xbf2026-01-26  # Republic Day\nnot a date\n\n2026-03-03\n")
    assert hc.read_holiday_file(path) == {dt.date(2026, 1, 26), dt.date(2026, 3, 3)}


def test_history_reused_token_creates_a_separate_contract(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    old = hc.Instrument("NFO", "OLD", "FUT", "NSE_FO|777", expiry="2026-10-27")
    new = dataclasses.replace(old, symbol="NEW", expiry="2026-12-29")
    assert store.instrument_id(old) != store.instrument_id(new)
    assert store.instrument_id(old) == store.instrument_id(dataclasses.replace(old, symbol="RENAMED"))


def test_history_store_cleans_and_never_duplicates_candles(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "X", "EQ", "NSE_EQ|X"))
    day = dt.date(2026, 3, 2)
    ts = hc.ist_seconds(day) + 9 * 3600 + 15 * 60
    good = (ts, 10, 11, 9, 10.5, 5, 0)
    rows, rejected = store.save(
        iid,
        "1m",
        day,
        day,
        [
            good,
            good,  # the same minute twice: one row
            (ts + 60, 10, 9, 11, 10, 5, 0),  # high below low
            (ts - 86400, 10, 11, 9, 10, 5, 0),  # outside the window
            (None, 10, 11, 9, 10, 5, 0),  # unreadable time
            (ts + 120, 10, 11, 9, 10, -1, 0),  # negative volume
            (ts + 180, 10, 11, 9, 10, True, 0),  # boolean volume
            (ts + 240, float("nan"), 11, 9, 10, 5, 0),
        ],
        complete=True,
    )
    assert (rows, rejected) == (1, 6)
    store.save(iid, "1m", day, day, [(ts, 10, 12, 9, 11, 7, 3)], complete=True)  # a refetch replaces
    assert store.conn.execute("SELECT high, volume, oi FROM candles").fetchall() == [(12.0, 7, 3)]


def test_history_broker_databases_never_mix(tmp_path):
    path = tmp_path / "upstox" / "upstox_history.db"
    hc.Store(path, "upstox").close()
    for readonly in (False, True):
        with pytest.raises(SystemExit, match="belongs to broker 'upstox'"):
            hc.Store(path, "angelone", readonly=readonly)
    assert hc.broker_paths(tmp_path, "angelone")["db"] != hc.broker_paths(tmp_path, "upstox")["db"]


def test_history_gap_detection_reopens_missing_minutes(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "G", "EQ", "NSE_EQ|G"))
    first, second = dt.date(2023, 3, 1), dt.date(2023, 3, 2)
    store.save(
        iid,
        "1d",
        dt.date(2023, 3, 1),
        dt.date(2023, 3, 31),
        [(hc.ist_seconds(d), 1, 1, 1, 1, 10, 0) for d in (first, second)],
        True,
    )
    store.save(
        iid,
        "1m",
        dt.date(2023, 3, 1),
        dt.date(2023, 3, 31),
        [(hc.ist_seconds(first) + 33300, 1, 1, 1, 1, 5, 0)],
        True,
    )
    assert store.reopen_gaps("1m", dt.date(2022, 1, 1)) == 1
    assert store.progress(iid, "1m", dt.date(2023, 3, 1))[1:] == (0, 0)


def test_history_upstox_bad_instrument_is_skipped_and_rerun_is_free(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path, fail_keys=("NSE_EQ|K001",))
    assert _uh_run(tmp_path, "--groups", "equity", "index", "--limit", "3") == 0
    c = _uh_db(tmp_path)
    assert c.execute("select count(*) from instruments").fetchone()[0] == 4
    assert c.execute("select count(*) from errors").fetchone()[0] >= 1
    assert (
        c.execute("select count(distinct instrument_id) from candles where timeframe='1m'").fetchone()[0] == 3
    )
    assert c.execute("select distinct broker from instruments").fetchall() == [("upstox",)]
    first = calls["n"]
    assert _uh_run(tmp_path, "--groups", "equity", "index", "--limit", "3") == 0
    # Only the failed instrument is retried; finished and already-topped-up chunks cost nothing.
    retried = [u for u in calls["urls"][first:] if _urlparse.quote("NSE_EQ|K001", safe="") not in u]
    assert retried == []


def test_history_upstox_retries_rate_limit_and_broken_responses(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path, rate_limited={"left": 2}, broken={"left": 2})
    assert _uh_run(tmp_path, "--groups", "index") == 0
    c = _uh_db(tmp_path)
    assert c.execute("select count(*) from errors").fetchone()[0] == 0
    # one per 10-year request since 1990, and one per month since January 2022
    assert c.execute("select count(*) from candles where timeframe='1d'").fetchone()[0] == 4
    months = (dt.datetime.now(IST_TZ).date().year - 2022) * 12 + dt.datetime.now(IST_TZ).date().month
    assert c.execute("select count(*) from candles where timeframe='1m'").fetchone()[0] == months


def test_history_upstox_stop_request_exits_cleanly_and_keeps_data(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path)
    real = hc.http_get

    def stop_after_some(url, timeout=30.0, headers=None):
        if calls["n"] >= 5:
            hc.STOP.set()
        return real(url, timeout)

    monkeypatch.setattr(hc, "http_get", stop_after_some)
    assert _uh_run(tmp_path, "--groups", "equity", "--limit", "5") == 0
    c = _uh_db(tmp_path)
    assert c.execute("pragma integrity_check").fetchone()[0] == "ok"
    assert 0 < c.execute("select count(*) from progress").fetchone()[0] < 5 * 30
    assert c.execute("select status from downloads").fetchone()[0] == "stopped"


def test_history_upstox_skips_nights_without_a_new_session(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path)
    assert _uh_run(tmp_path, "--groups", "index") == 0
    made = calls["n"]
    assert _uh_run(tmp_path, "--groups", "index") == 0
    assert calls["n"] == made  # not even the instrument list


def test_history_upstox_stops_after_repeated_failures_and_on_low_disk(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path, fail_keys=tuple(f"NSE_EQ|K{i:03d}" for i in range(160)))
    assert _uh_run(tmp_path, "--groups", "equity") == hc.EXIT_FAILING
    made = calls["n"]
    code = uh.main(["--data-dir", str(tmp_path / "x"), "run", "--groups", "index", "--min-free-gb", "1e9"])
    assert code == hc.EXIT_LOW_DISK
    assert calls["n"] == made  # no network before the disk check


def test_history_upstox_derivatives_nearest_expiry_first_and_final_after_expiry(tmp_path, monkeypatch):
    today = dt.datetime.now(IST_TZ).date()
    past, soon, later = (
        today - dt.timedelta(days=40),
        today + dt.timedelta(days=3),
        today + dt.timedelta(days=60),
    )
    extra = [
        {
            "instrument_key": "NSE_FO|900",
            "segment": "NSE_FO",
            "instrument_type": "CE",
            "trading_symbol": "LATER",
            "underlying_symbol": "NIFTY",
            "expiry": _expiry_ms(later),
            "strike_price": 100,
        },
        {
            "instrument_key": "NSE_FO|901",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "trading_symbol": "SOON",
            "underlying_symbol": "SBIN",
            "expiry": _expiry_ms(soon),
        },
        {
            "instrument_key": "NSE_FO|902",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "trading_symbol": "EXPIRED",
            "underlying_symbol": "TCS",
            "expiry": _expiry_ms(past),
        },
    ]
    _, calls = _uh_fixture(monkeypatch, tmp_path, extra=extra)
    broker = uh.UpstoxHistory()
    master = broker.instrument_master()
    chosen, _ = hc.select_instruments(broker, master, ["idxopt", "futures"], [], [], "NSE", None)
    assert [i.symbol for i in chosen] == ["EXPIRED", "SOON", "LATER"]  # across groups
    assert [i.group for i in chosen] == ["futures", "futures", "idxopt"]
    assert _uh_run(tmp_path, "--groups", "futures") == 0
    c = _uh_db(tmp_path)
    exp_id = c.execute("select id from instruments where symbol='EXPIRED'").fetchone()[0]
    ends = [
        r[0]
        for r in c.execute(
            "select chunk_end from progress where instrument_id=? and timeframe='1m'", (exp_id,)
        )
    ]
    assert max(ends) == past.isoformat()  # never past expiry
    assert c.execute("select min(complete) from progress where instrument_id=?", (exp_id,)).fetchone()[0] == 1
    before = calls["n"]
    hc.STOP.clear()
    c.execute("delete from meta where key like 'synced:%'")
    c.commit()
    assert _uh_run(tmp_path, "--groups", "futures") == 0
    assert not any("/days/" in u for u in calls["urls"][before:])  # derivative daily fetched once


def _walk_ctx(now):
    return {"now": now, "today": now.date(), "final_after": hc.last_close_ts(now), "calendar": hc.Calendar()}


def _downloader(tmp_path, broker, timeframe="1m"):
    hc.STOP.clear()
    store = hc.Store(tmp_path / "h.db", broker.name)
    return hc.Downloader(broker, store, timeframe), store


def test_history_month_end_is_final_only_when_the_data_shows_it(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    rows = {"days": [dt.date(2026, 11, 27)]}  # last session missing from the response
    monkeypatch.setattr(
        broker,
        "fetch",
        lambda inst, tf, start, end: [(hc.ist_seconds(d) + 55740, 1, 1, 1, 1, 1, 0) for d in rows["days"]],
    )
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NSE", "M", "EQ", "NSE_EQ|M")
    iid = store.instrument_id(inst)
    ctx = _walk_ctx(dt.datetime(2026, 11, 30, 16, 0, tzinfo=IST_TZ))
    down.walk(inst, iid, "1m", dt.date(2026, 11, 1), ctx)
    assert store.progress(iid, "1m", dt.date(2026, 11, 1))[1] == 0  # not final by the clock alone
    store.conn.execute("update progress set fetched_at=0")
    store.conn.commit()
    rows["days"] = [dt.date(2026, 11, 27), dt.date(2026, 11, 30)]
    down.walk(inst, iid, "1m", dt.date(2026, 11, 1), ctx)
    assert store.progress(iid, "1m", dt.date(2026, 11, 1))[1] == 1  # final once the data shows it


def _expiry_broker(monkeypatch, intraday):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    monkeypatch.setattr(hc, "sleep", lambda s: None)
    broker = uh.UpstoxHistory()
    monkeypatch.setattr(
        broker,
        "fetch",
        lambda inst, tf, start, end: (
            [(hc.ist_seconds(dt.date(2026, 12, 28)) + 55740, 1, 1, 1, 1, 1, 9)]
            if tf == "1m"
            else [(hc.ist_seconds(dt.date(2026, 12, 1)), 1, 1, 1, 1, 1, 1)]
        ),
    )
    monkeypatch.setattr(broker, "fetch_today", intraday)
    return broker


def test_history_expiry_evening_uses_intraday(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(hc, "now_ist", lambda: dt.datetime(2026, 12, 29, 19, 30, tzinfo=IST_TZ))
    day = hc.ist_seconds(expiry) + 55740
    broker = _expiry_broker(
        monkeypatch, lambda inst, tf: [(day, 2, 2, 2, 2, 5, 9), (day - 60, 2, 2, 2, 2, 5, 9)]
    )
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "X", "CE", "NSE_FO|1", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    down.walk(
        inst, iid, "1m", dt.date(2026, 12, 1), _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    )
    assert store.conn.execute("select complete, rows from progress").fetchone() == (1, 3)


def test_history_intraday_failure_keeps_historical_rows(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(hc, "now_ist", lambda: dt.datetime(2026, 12, 29, 19, 30, tzinfo=IST_TZ))

    def down_intraday(inst, tf):
        raise hc.TemporaryError("intraday down")

    broker = _expiry_broker(monkeypatch, down_intraday)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "Y", "CE", "NSE_FO|2", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    down.walk(
        inst, iid, "1m", dt.date(2026, 12, 1), _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    )
    assert store.conn.execute("select count(*) from candles").fetchone()[0] == 1
    assert store.conn.execute("select complete from progress").fetchone()[0] == 0


def test_history_run_past_midnight_keeps_its_expiry_session(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)  # a Tuesday
    run_start = dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ)
    monkeypatch.setattr(
        hc, "now_ist", lambda: dt.datetime(2026, 12, 30, 0, 30, tzinfo=IST_TZ)
    )  # after midnight
    answer = {"rows": [(hc.ist_seconds(expiry) + 55740, 2, 2, 2, 2, 5, 9)]}
    broker = _expiry_broker(monkeypatch, lambda inst, tf: answer["rows"])
    daily = []
    real_walk = hc.Downloader.walk
    monkeypatch.setattr(
        hc.Downloader,
        "walk",
        lambda self, inst, iid, tf, lower, ctx: (
            daily.append(inst.symbol) if tf == "1d" else None,
            real_walk(self, inst, iid, tf, lower, ctx),
        )[1],
    )
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "Z", "CE", "NSE_FO|7", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    store.save(
        iid,
        "1d",
        dt.date(2026, 12, 1),
        dt.date(2026, 12, 1),
        [(hc.ist_seconds(dt.date(2026, 12, 1)), 1, 1, 1, 1, 1, 1)],
        False,
    )  # seen before
    down.download(inst, iid, _walk_ctx(run_start), None)
    assert daily == ["Z"]  # the expiry-evening daily refresh still runs after midnight
    newest = (
        "SELECT complete FROM progress WHERE instrument_id=? AND timeframe='1m' ORDER BY chunk_start DESC"
    )
    assert store.conn.execute(newest, (iid,)).fetchone()[0] == 1  # intraday candles settle the expiry day
    answer["rows"] = []  # after midnight an empty intraday answer proves nothing
    inst2 = dataclasses.replace(inst, token="NSE_FO|8", symbol="Z2")
    iid2 = store.instrument_id(inst2)
    down.download(inst2, iid2, _walk_ctx(run_start), None)
    assert store.conn.execute(newest, (iid2,)).fetchone()[0] == 0
    stock_option = dataclasses.replace(inst, underlying="SBIN")
    assert broker.refresh_daily(stock_option, True, True) is False  # rate limit: no expiry refresh


def test_history_upstox_import_legacy_database_carries_progress(tmp_path, monkeypatch):
    legacy = tmp_path / "market_history.db"
    c = sqlite3.connect(legacy)
    c.executescript("""
        CREATE TABLE instruments(id INTEGER PRIMARY KEY, uid TEXT UNIQUE, instrument_key TEXT, grp TEXT,
            segment TEXT, instrument_type TEXT, trading_symbol TEXT, name TEXT, isin TEXT, underlying TEXT,
            expiry TEXT, strike REAL, lot_size INTEGER);
        CREATE TABLE candles_1d(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE candles_1m(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE progress(instrument_id INTEGER, interval TEXT, chunk_start TEXT, chunk_end TEXT,
            rows INTEGER, complete INTEGER, fetched_at REAL,
            PRIMARY KEY(instrument_id, interval, chunk_start));
        INSERT INTO instruments VALUES(1,'NSE_EQ|K000|','NSE_EQ|K000','equity','NSE_EQ','EQ','S000','S',NULL,
            NULL,NULL,NULL,1);
        INSERT INTO instruments VALUES(2,'NSE_FO|5|2026-12-29','NSE_FO|5','futures','NSE_FO','FUT','SBIN FUT',
            'SBIN','','SBIN','2026-12-29',NULL,750);
    """)
    day = hc.ist_seconds(dt.date(2023, 3, 1))
    c.executemany(
        "INSERT INTO candles_1d VALUES(?,?,?,?,?,?,?,?)",
        [
            (1, day, 1, 2, 0.5, 1.5, 100, 0),
            (1, day + 86400, None, 2, 0.5, 1.5, 100, 0),  # no open
            (1, day + 2 * 86400, 9e999, 9e999, 9e999, 9e999, 100, 0),  # infinity
            (1, day + 3 * 86400, "abc", "abc", "abc", "abc", 100, 0),  # text
            (1, day + 4 * 86400, 1, 2, 0.5, 1.5, 1.5, 0),  # fractional volume
        ],
    )  # only the first is a valid candle
    c.executemany(
        "INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?,?)",
        [(1, day + 33300, 1, 2, 0.5, 1.5, 10, 0), (2, day + 33300, 5, 6, 4, 5, 3, 900)],
    )
    c.executemany(
        "INSERT INTO progress VALUES(?,?,?,?,?,?,?)",
        [(1, "1d", "2020-01-01", "2026-12-24", 2, 1, 1.0), (1, "1m", "2023-03-01", "2023-03-31", 1, 1, 2.0)],
    )
    c.commit()
    c.close()
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0  # idempotent
    n = _uh_db(tmp_path)
    assert n.execute("select timeframe, count(*) from candles group by 1 order by 1").fetchall() == [
        ("1d", 1),
        ("1m", 2),
    ]
    assert n.execute(
        "select kind, expiry, oi from candles c join instruments i on i.id=c.instrument_id "
        "where i.kind='FUT'"
    ).fetchall() == [("FUT", "2026-12-29", 900)]
    # The daily window held an impossible candle, so it is reopened instead of staying final.
    assert n.execute(
        "select timeframe, chunk_start, complete, rejected from progress order by 1"
    ).fetchall() == [
        ("1d", "2020-01-01", 0, 4),
        ("1m", "2023-03-01", 1, 0),
    ]
    # Imported candles keep their chunk's fetch time from the old database.
    assert n.execute(
        "select fetched_at from candles c join instruments i on i.id=c.instrument_id "
        "where i.kind='EQ' and timeframe='1m'"
    ).fetchall() == [(2,)]
    assert n.execute("select value from meta where key='chunks:1m'").fetchone() == ("months:1",)
    # After the new downloader has fetched the reopened window, a repeated import keeps its result.
    n.execute("update progress set complete=1, fetched_at=99, rejected=0 where timeframe='1d'")
    n.commit()
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    assert n.execute("select complete, fetched_at from progress where timeframe='1d'").fetchone() == (1, 99.0)
    with pytest.raises(SystemExit, match="earlier Upstox downloader"):
        uh.main(
            [
                "--data-dir",
                str(tmp_path / "x"),
                "import-legacy",
                "--from",
                str(tmp_path / "upstox" / "upstox_history.db"),
            ]
        )


def test_history_rate_limiter_caps_and_watchdog_budget(monkeypatch):
    assert hc.MAX_ATTEMPTS * hc.MAX_BACKOFF_SEC < hc.WATCHDOG_SEC  # retries alone can never trip the watchdog
    clock = {"t": 1000.0}
    monkeypatch.setattr(hc.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(hc, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter = hc.RateLimiter(uh.RATE_LIMIT)
    stamps = []
    for _ in range(2500):
        limiter.wait()
        stamps.append(clock["t"])
    for span, cap in ((1.0, 50), (60.0, 500), (1800.0, 2000)):  # the Upstox caps
        assert max(bisect.bisect_left(stamps, s + span) - i for i, s in enumerate(stamps)) <= cap
    assert max(b - a for a, b in zip(stamps, stamps[1:])) < 60  # no long pauses


def test_history_rate_limit_is_per_broker_and_set_from_env(monkeypatch):
    monkeypatch.setenv("ANGELONE_HISTORY_RATE_LIMIT", "1:1,60:30")
    monkeypatch.setenv("UPSTOX_HISTORY_MIN_GAP_SEC", "2.5")
    angel = ah.RATE_LIMIT.with_env("angelone")
    assert angel.windows == ((1.0, 1), (60.0, 30)) and angel.gap() == 2.0
    assert (
        uh.RATE_LIMIT.with_env("upstox").gap() == 2.5
        and uh.RATE_LIMIT.with_env("upstox").windows == uh.RATE_LIMIT.windows
    )
    assert ah.RATE_LIMIT.windows == ((1.0, 2), (60.0, 150), (3600.0, 4500))  # defaults untouched
    monkeypatch.setenv("ANGELONE_HISTORY_RATE_LIMIT", "fast")
    with pytest.raises(SystemExit, match="RATE_LIMIT"):
        ah.RATE_LIMIT.with_env("angelone")


def test_history_single_instance_lock(tmp_path):
    db = tmp_path / "h.db"
    held = hc.acquire_lock(db)
    with pytest.raises(SystemExit) as exc:
        hc.acquire_lock(db)
    assert exc.value.code == hc.EXIT_LOCKED
    held.close()
    hc.acquire_lock(db).close()


def test_history_launcher_finds_broker_modules():
    assert hc.load_broker("upstox") is uh.UpstoxHistory and hc.load_broker("angelone") is ah.AngelOneHistory
    with pytest.raises(SystemExit, match="no broker module"):
        hc.load_broker("nosuchbroker")
    for cls in (uh.UpstoxHistory, ah.AngelOneHistory):
        assert set(cls.chunks) <= set(hc.TIMEFRAMES) and cls.name and cls.rate_limit.windows


def test_history_install_refuses_symlink_ownership_change(tmp_path):
    target = tmp_path / "root-owned"
    target.write_text("x")
    link = tmp_path / "nifty200.csv"
    link.symlink_to(target)
    with pytest.raises(SystemExit, match="refusing"):
        hc.safe_chown(link, 65534, 65534)


def test_history_install_refuses_planted_db_symlink(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.os, "geteuid", lambda: 0)
    monkeypatch.setattr(hc, "SYSTEMD_DIR", tmp_path / "units")
    monkeypatch.setattr(
        hc.subprocess, "run", lambda *a, **k: __import__("subprocess").CompletedProcess(a, 0, "", "")
    )
    victim = tmp_path / "etc"
    victim.mkdir()
    (victim / "shadow").write_text("secret")
    hist = tmp_path / "history"
    (hist / "upstox").mkdir(parents=True)
    (hist / "upstox" / "upstox_history.db").symlink_to(victim / "shadow")
    user = pwd.getpwuid(65534).pw_name
    install = ["install", "--user", user, "--groups", "index", "--python", sys.executable]
    with pytest.raises(SystemExit, match="symlink"):
        uh.main(["--data-dir", str(hist), *install])
    linked = tmp_path / "linked"
    linked.mkdir()
    (linked / "upstox").symlink_to(victim)
    with pytest.raises(SystemExit, match="symlink"):
        uh.main(["--data-dir", str(linked), *install])
    assert victim.stat().st_uid == os.getuid() and (victim / "shadow").stat().st_uid == os.getuid()


def test_history_install_refuses_hardlinked_file(tmp_path):
    victim = tmp_path / "victim"
    victim.write_text("x")
    os.link(victim, tmp_path / "upstox_history.db")
    with pytest.raises(SystemExit, match="hard links"):
        hc.safe_chown(tmp_path / "upstox_history.db", 65534, 65534)


def test_history_install_writes_a_service_for_any_broker(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.os, "geteuid", lambda: 0)
    monkeypatch.setattr(hc, "SYSTEMD_DIR", tmp_path / "units")
    (tmp_path / "units").mkdir()
    ran, owned = [], []
    monkeypatch.setattr(
        hc.subprocess,
        "run",
        lambda cmd, **k: ran.append(cmd) or __import__("subprocess").CompletedProcess(cmd, 0, "", ""),
    )
    monkeypatch.setattr(hc.os, "lchown", lambda path, uid, gid: owned.append(str(path)))
    user = pwd.getpwuid(65534).pw_name
    data = tmp_path / "my data"
    assert (
        ah.main(
            [
                "--data-dir",
                str(data),
                "--env-prefix",
                "SQ4",
                "install",
                "--user",
                user,
                "--groups",
                "equity",
                "--index",
                "NIFTY 200",
                "--python",
                sys.executable,
                "--at",
                "20:30",
                "--start",
            ]
        )
        == 0
    )
    unit = (tmp_path / "units" / "angelone-history.service").read_text()
    assert '--env-prefix SQ4 run --timeframe 1m --exchange NSE --groups equity --index "NIFTY 200"' in unit
    assert f'ReadWritePaths="{data / "angelone"}"' in unit and "RestartPreventExitStatus=2 3 78" in unit
    assert f"WorkingDirectory={data / 'angelone'}\n" in unit  # systemd does not unquote this one
    assert (
        "OnCalendar=*-*-* 20:30:00 Asia/Kolkata"
        in (tmp_path / "units" / "angelone-history.timer").read_text()
    )
    assert ["systemctl", "start", "--no-block", "angelone-history.service"] in ran
    assert owned == [str(data / "angelone")]
    assert hc.systemd_quote("/data/my$dir", command=False) == "/data/my$dir"
    assert hc.systemd_quote("/data/my$dir") == "/data/my$$dir"


def test_history_run_downloads_the_instrument_list_every_time(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)
    fetched = []
    real = uh.UpstoxHistory.instrument_master
    monkeypatch.setattr(uh.UpstoxHistory, "instrument_master", lambda self: fetched.append(1) or real(self))
    assert _uh_run(tmp_path, "--symbols", "S001", "--timeframe", "1d") == 0
    assert _uh_run(tmp_path, "--symbols", "S002", "--timeframe", "1d") == 0
    assert len(fetched) == 2  # a contract listed today is never missed because of a cached list
    assert (
        uh.main(["--data-dir", str(tmp_path), "search", "S00"]) == 0 and len(fetched) == 2
    )  # search may reuse it


def test_history_settings_come_from_the_repository_env_file(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text("UPSTOX_HISTORY_MIN_GAP_SEC=4\n")
    monkeypatch.setattr(hc, "BASE", tmp_path)
    monkeypatch.delenv("UPSTOX_HISTORY_MIN_GAP_SEC", raising=False)
    with pytest.raises(SystemExit, match="does not exist yet"):
        uh.main(["--data-dir", str(tmp_path), "stats"])
    try:
        assert uh.RATE_LIMIT.with_env("upstox").gap() == 4.0  # read from .env, no shell variable needed
    finally:
        os.environ.pop("UPSTOX_HISTORY_MIN_GAP_SEC", None)


def test_history_stop_or_refusal_before_the_loop_have_their_exit_codes(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)

    def stopped(self):
        raise hc.StopRequested

    def refused(self):
        raise hc.LoginRefused("Invalid PIN")

    monkeypatch.setattr(uh.UpstoxHistory, "instrument_master", stopped)
    assert _uh_run(tmp_path, "--groups", "index") == 0
    monkeypatch.setattr(uh.UpstoxHistory, "instrument_master", refused)
    assert _uh_run(tmp_path, "--groups", "index") == hc.EXIT_LOGIN_REFUSED


def test_history_one_broken_instrument_does_not_end_the_run_and_crashes_are_recorded(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)
    real = hc.Downloader.download

    def broken_first(self, inst, iid, ctx, start):
        if inst.symbol == "S000":
            raise ValueError("unexpected")
        return real(self, inst, iid, ctx, start)

    monkeypatch.setattr(hc.Downloader, "download", broken_first)
    assert _uh_run(tmp_path, "--groups", "equity", "--limit", "2", "--timeframe", "1d") == 0
    c = _uh_db(tmp_path)
    assert c.execute("select count(*) from errors where message like 'ValueError%'").fetchone()[0] == 1
    assert c.execute("select count(distinct instrument_id) from candles").fetchone()[0] == 1
    monkeypatch.setattr(hc.Downloader, "download", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        _uh_run(tmp_path, "--groups", "equity", "--limit", "1", "--timeframe", "1d")
    assert c.execute("select status from downloads order by id desc").fetchone()[0] == "failed"


def test_history_empty_newest_window_does_not_end_the_walk(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    asked = []

    def fetch(inst, tf, start, end):
        asked.append(start)
        return [] if start.year == 2030 else [(hc.ist_seconds(end), 1, 1, 1, 1, 1, 0)]

    monkeypatch.setattr(broker, "fetch", fetch)
    down, store = _downloader(tmp_path, broker, "1d")
    inst = hc.Instrument("NSE", "W", "EQ", "NSE_EQ|W")
    iid = store.instrument_id(inst)
    ctx = _walk_ctx(dt.datetime(2030, 1, 2, 16, 0, tzinfo=IST_TZ))  # a 10-year window that just began
    down.walk(inst, iid, "1d", dt.date(1990, 1, 1), ctx)
    assert [d.year for d in asked] == [2030, 2020, 2010, 2000, 1990]


def test_history_daily_runs_follow_the_derivative_refresh_rule(tmp_path, monkeypatch):
    later = dt.datetime.now(IST_TZ).date() + dt.timedelta(days=60)
    extra = [
        {
            "instrument_key": "NSE_FO|950",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "trading_symbol": "FUTX",
            "underlying_symbol": "SBIN",
            "expiry": _expiry_ms(later),
        }
    ]
    _, calls = _uh_fixture(monkeypatch, tmp_path, extra=extra)
    assert _uh_run(tmp_path, "--groups", "futures", "--timeframe", "1d") == 0
    first = calls["n"]
    assert first == 1  # one window: no contract trades five years before its expiry
    c = _uh_db(tmp_path)
    c.execute("delete from meta where key like 'synced:%'")
    c.commit()
    assert _uh_run(tmp_path, "--groups", "futures", "--timeframe", "1d") == 0
    assert calls["n"] == first  # a seen derivative is not asked again before its expiry evening
    broker = ah.AngelOneHistory()
    option = hc.Instrument("NFO", "O", "CE", "1", expiry="2027-01-28", underlying="NIFTY")
    assert broker.earliest_for(option, "1d") > dt.date(2021, 1, 1)


def test_history_session_that_keeps_expiring_stops_the_run(angel_env):
    tmp_path, state = angel_env
    smart = importlib.import_module("SmartApi.smartExceptions")
    state["client"] = _FakeSmartApi(script=[smart.TokenException("Invalid Token")] * 40)
    assert _angel_run(tmp_path, timeframe="1d") == hc.EXIT_FAILING
    assert state["logins"] == hc.MAX_RELOGINS + 1  # the first login and ten re-logins, then the run stops


def test_history_install_needs_a_selection(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.os, "geteuid", lambda: 0)
    with pytest.raises(SystemExit, match="needs what to download"):
        uh.main(["--data-dir", str(tmp_path), "install", "--user", pwd.getpwuid(65534).pw_name])


def _compare_stores(tmp_path):
    a = hc.Store(hc.broker_paths(tmp_path, "angelone")["db"], "angelone")
    b = hc.Store(hc.broker_paths(tmp_path, "upstox")["db"], "upstox")
    base = hc.ist_seconds(dt.date(2026, 12, 1)) + 9 * 3600 + 15 * 60
    rows = [(base + 60 * k, 100.0, 101.0, 99.0, 100.5, 10, 0) for k in range(10)]
    for store, token, index_token, index_name in (
        (a, "11536", "99926033", "NIFTY 200"),
        (b, "NSE_EQ|INE467B01029", "NSE_INDEX|Nifty 200", "Nifty 200"),
    ):
        tcs = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", token))
        index = store.instrument_id(
            hc.Instrument("NSE", index_name.upper(), "INDEX", index_token, index_name)
        )
        fut = store.instrument_id(
            hc.Instrument(
                "NFO", f"TCS FUT {token}", "FUT", token + "F", expiry="2026-12-29", underlying="TCS"
            )
        )
        own = [list(r) for r in rows]
        if store is a:
            own[3][4] = 100.65  # close off by Rs 0.15
            own[5][5] = 20  # volume doubled
            del own[7]  # one minute only at upstox
            own.append([base - 120, 1, 1, 1, 1, 1, 0])  # before upstox's first candle: not judged
        store.save(tcs, "1m", dt.date(2026, 11, 30), dt.date(2026, 12, 1), own, True)
        store.save(index, "1m", dt.date(2026, 12, 1), dt.date(2026, 12, 1), rows, True)
        store.save(fut, "1m", dt.date(2026, 12, 1), dt.date(2026, 12, 1), rows, True)
        store.close()


def test_history_compare_two_brokers_finds_each_kind_of_difference(tmp_path, capsys):
    _compare_stores(tmp_path)
    csv_path = tmp_path / "diff.csv"
    code = hc.launch(
        [
            "compare",
            "angelone",
            "upstox",
            "--data-dir",
            str(tmp_path),
            "--symbols",
            "TCS",
            "INFY",
            "--index",
            "nifty 200",
            "--groups",
            "futures",
            "--csv",
            str(csv_path),
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    lines = {
        line[:20].strip(): line[20:].split() for line in out.splitlines() if line.startswith(("TCS", "NIFTY"))
    }
    assert lines["TCS"][:5] == ["9", "0", "1", "1", "1"]  # both, only A, only B, price, volume
    assert lines["NIFTY 200"][:5] == ["10", "0", "0", "0", "0"]  # index matched by name, not token
    assert lines["TCS FUT 11536"][:5] == ["10", "0", "0", "0", "0"]  # future matched by underlying + expiry
    assert "not in both databases: INFY" in out
    assert "total: 3 instruments, 30 candles judged, 27 identical (90.00%)" in out
    issues = sorted(row.split(",")[2] for row in csv_path.read_text().splitlines()[1:])
    assert issues == ["only_b", "price", "volume"]
    with pytest.raises(SystemExit, match="different brokers"):
        hc.launch(["compare", "upstox", "upstox", "--data-dir", str(tmp_path), "--symbols", "TCS"])
    with pytest.raises(SystemExit, match="download fyers"):
        hc.launch(["compare", "fyers", "upstox", "--data-dir", str(tmp_path), "--symbols", "TCS"])


def test_history_compare_tolerances(tmp_path, capsys):
    _compare_stores(tmp_path)
    assert (
        hc.launch(
            [
                "compare",
                "angelone",
                "upstox",
                "--data-dir",
                str(tmp_path),
                "--symbols",
                "TCS",
                "--price-tolerance",
                "0.2",
                "--volume-tolerance",
                "0.6",
            ]
        )
        == 0
    )
    tcs = next(line[20:].split() for line in capsys.readouterr().out.splitlines() if line.startswith("TCS "))
    assert tcs[3:5] == ["0", "0"]  # within the wider tolerances


def test_history_unreadable_env_file_is_not_fatal(tmp_path, monkeypatch, capsys):
    import telegram_notify

    def unreadable(path):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(telegram_notify, "load_dotenv_file", unreadable)
    with pytest.raises(SystemExit, match="does not exist yet"):  # got past .env to the command itself
        uh.main(["--data-dir", str(tmp_path), "stats"])
    assert "not read (PermissionError)" in capsys.readouterr().out


def test_history_bad_rate_limit_settings_are_refused(monkeypatch):
    for name, value in (
        ("RATE_LIMIT", "inf:5"),
        ("RATE_LIMIT", "60:0"),
        ("MIN_GAP_SEC", "abc"),
        ("MIN_GAP_SEC", "-5"),
        ("MIN_GAP_SEC", "nan"),
        ("MIN_GAP_SEC", "inf"),
    ):
        monkeypatch.setenv(f"UPSTOX_HISTORY_{name}", value)
        with pytest.raises(SystemExit, match=name):
            uh.RATE_LIMIT.with_env("upstox")
        monkeypatch.delenv(f"UPSTOX_HISTORY_{name}")
    monkeypatch.setenv("UPSTOX_HISTORY_MIN_GAP_SEC", "0")
    assert uh.RATE_LIMIT.with_env("upstox").gap() == 1.0  # 0 keeps the window-derived pace


def test_history_candle_check_refuses_booleans_and_fractional_times():
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    good = (start + 33300, 10, 11, 9, 10.5, 5, 0)
    assert hc.valid_candle(good, start, start + 86400)
    for bad in (
        (start + 33300.5, 10, 11, 9, 10.5, 5, 0),
        (True, 10, 11, 9, 10.5, 5, 0),
        (start + 33300, True, 2, 1, 1.5, 5, 0),
        (start + 33300, 10, 11, 9, 10.5, 5.5, 0),
    ):
        assert hc.valid_candle(bad, start, start + 86400) is None, bad


def test_history_no_sleep_after_the_last_attempt_and_zero_retry_after(tmp_path, monkeypatch):
    sleeps = []
    monkeypatch.setattr(hc, "sleep", sleeps.append)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    down, store = _downloader(tmp_path, uh.UpstoxHistory())

    def limited():
        raise hc.RateLimited("slow", 0.0)

    with pytest.raises(hc.TemporaryError, match="gave up"):
        down.call(limited)
    assert sleeps == [0.0] * (hc.MAX_ATTEMPTS - 1)  # Retry-After: 0 means now, and none after the last


def test_history_upstox_retry_after_must_be_ascii_digits(monkeypatch):
    def answer(header):
        def fake(url, timeout=30.0, headers=None):
            raise _urlerr.HTTPError(url, 429, "slow", {"Retry-After": header}, io.BytesIO(b""))

        monkeypatch.setattr(hc, "http_get", fake)
        with pytest.raises(hc.RateLimited) as exc:
            uh.get_candles("https://example.invalid/x")
        return exc.value.retry_after

    assert answer("7") == 7.0 and answer("\u00b2") is None and answer("soon") is None


def test_history_expiry_intraday_with_only_invalid_candles_stays_open(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(
        hc, "now_ist", lambda: dt.datetime(2026, 12, 30, 0, 30, tzinfo=IST_TZ)
    )  # after midnight
    broken = (hc.ist_seconds(expiry) + 55740, 0, 0, 0, 0, 5, 9)  # open 0: not a candle
    broker = _expiry_broker(monkeypatch, lambda inst, tf: [broken])
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "Q", "CE", "NSE_FO|3", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    down.walk(
        inst, iid, "1m", dt.date(2026, 12, 1), _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    )
    assert store.conn.execute("select complete from progress").fetchone()[0] == 0


def test_history_sync_marker_ignores_order_and_case_but_not_a_changed_symbols_file(tmp_path):
    def args(**kw):
        base = dict(
            timeframe="1m",
            exchange="NSE",
            groups=["equity", "index"],
            symbols=[],
            index=[],
            symbols_file=None,
            from_date=None,
        )
        return argparse.Namespace(**{**base, **kw})

    assert hc.sync_key(args()) == hc.sync_key(args(exchange="nse", groups=["index", "equity"]))
    assert hc.sync_key(args(symbols=["tcs", "INFY"])) == hc.sync_key(args(symbols=["INFY", "TCS"]))
    listing = tmp_path / "symbols.csv"
    listing.write_text("Symbol\nTCS\n")
    first = hc.sync_key(args(symbols_file=str(listing)))
    listing.write_text("Symbol\nTCS\nINFY\n")
    assert hc.sync_key(args(symbols_file=str(listing))) != first


def test_history_refetch_gaps_starts_at_the_first_intraday_candle(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "MIDCPNIFTY", "INDEX", "NSE_INDEX|Mid"))
    old, launch = dt.date(2022, 1, 3), dt.date(2022, 4, 4)
    store.save(iid, "1d", old, launch, [(hc.ist_seconds(d), 1, 1, 1, 1, 0, 0) for d in (old, launch)], True)
    store.save(iid, "1m", dt.date(2022, 1, 1), dt.date(2022, 1, 31), [], True)
    store.save(iid, "1m", launch, launch, [(hc.ist_seconds(launch) + 33300, 1, 1, 1, 1, 0, 0)], True)
    assert store.reopen_gaps("1m", dt.date(2022, 1, 1)) == 0  # 2022-01-03 is before minute data began


def test_history_export_never_overwrites_a_lookalike_name_and_survives_a_broken_manifest(tmp_path):
    store = hc.Store(tmp_path / "upstox" / "upstox_history.db", "upstox")
    day = dt.date(2026, 3, 2)
    candle = [(hc.ist_seconds(day) + 33300, 1, 2, 0.5, 1.5, 10, 0)]
    for symbol, token in (("NIFTY 50", "a"), ("NIFTY_50", "b")):
        iid = store.instrument_id(hc.Instrument("NSE", symbol, "EQ", token))
        store.save(iid, "1m", day, day, candle, True)
    folder = tmp_path / "out" / "1m"
    folder.mkdir(parents=True)
    (folder / "manifest.json").write_text("{broken")
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2
    manifest = json.loads((folder / "manifest.json").read_text())
    assert sorted(m["symbol"] for m in manifest.values()) == ["NIFTY 50", "NIFTY_50"] and len(manifest) == 2
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2  # a rerun keeps the same two names
    assert len(json.loads((folder / "manifest.json").read_text())) == 2


def test_history_unit_values_with_line_breaks_are_refused():
    with pytest.raises(SystemExit, match="line break"):
        hc.systemd_quote("/data/x\nExecStartPre=/bin/sh")


def test_history_angel_invalid_ip_is_permanent_and_prefix_and_numbers_are_cleaned():
    assert isinstance(ah.classify("Access denied: Invalid IP"), hc.PermanentError)
    assert isinstance(ah.classify("Access denied because of exceeding access rate"), hc.RateLimited)
    assert ah.number("nan") is None and ah.number("inf") is None and ah.number("750", int) == 750
    assert ah.AngelOneHistory(argparse.Namespace(env_prefix="  sq4_ ")).prefix == "SQ4"
    assert ah.AngelOneHistory(argparse.Namespace(env_prefix="   ")).prefix == "ANGEL"


def test_history_one_tick_rounding_is_kept_but_broken_bars_are_not():
    start = hc.ist_seconds(dt.date(2024, 6, 25))
    ts = start + 33300
    # ABCAPITAL 2024-06-25 09:15 at Upstox: low 238.52 above the open 238.50, a rounding quirk
    assert hc.valid_candle((ts, 238.5, 239.4, 238.52, 239.0, 1000, 0), start, start + 86400)
    assert hc.valid_candle((ts, 238.5, 239.4, 238.6, 239.0, 1000, 0), start, start + 86400) is None
    assert hc.valid_candle((ts, 10, 9, 11, 10, 5, 0), start, start + 86400) is None  # high far below low
    big = 2**53 + 1
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, big, 0), start, start + 86400)[5] == big  # exact count
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE c(open, high, low, close, volume, oi)")
    conn.executemany(
        "INSERT INTO c VALUES(?,?,?,?,?,?)",
        [(238.5, 239.4, 238.52, 239.0, 1000, 0), (238.5, 239.4, 238.6, 239.0, 1000, 0), (0.0, 1, 1, 1, 1, 0)],
    )
    assert [r[0] for r in conn.execute(f"SELECT {uh.VALID_SQL} FROM c")] == [
        1,
        0,
        0,
    ]  # import uses the same rule


def test_history_compare_edge_cases(tmp_path, capsys):
    a = hc.Store(hc.broker_paths(tmp_path, "angelone")["db"], "angelone")
    b = hc.Store(hc.broker_paths(tmp_path, "upstox")["db"], "upstox")
    early, late = dt.date(2022, 1, 10), dt.date(2026, 12, 24)
    for store, day, token in ((a, early, "1"), (b, late, "NSE_EQ|1")):
        tcs = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", token))
        store.save(tcs, "1m", day, day, [(hc.ist_seconds(day) + 33300, 1, 1, 1, 1, 5, 0)], True)
        index = store.instrument_id(hc.Instrument("NSE", "NIFTY 50", "INDEX", "i" + token, "Nifty 50"))
        store.save(
            index,
            "1m",
            late,
            late,
            [(hc.ist_seconds(late) + 33300, 1, 1, 1, 1, 5 if store is a else 0, 0)],
            True,
        )
        fut = store.instrument_id(
            hc.Instrument("BFO", "SENSEX FUT", "FUT", "f" + token, expiry="2026-12-29", underlying="SENSEX")
        )
        store.close()
    base = ["compare", "angelone", "upstox", "--data-dir", str(tmp_path)]
    assert hc.launch(base + ["--symbols", "TCS", "--index", "NIFTY 50", "--index", "nifty 50"]) == 0
    out = capsys.readouterr().out
    assert "TCS" in out and "no overlap" in out and "2026-12-24 .. 2022" not in out  # disjoint ranges
    assert sum(line.startswith("NIFTY 50") for line in out.splitlines()) == 1  # one index, two spellings
    assert "b=0" in out  # volume only at one broker
    for bad in (["--price-tolerance", "-1"], ["--volume-tolerance", "nan"]):
        with pytest.raises(SystemExit, match="must be 0 or more"):
            hc.launch(base + ["--symbols", "TCS", *bad])
    with pytest.raises(SystemExit, match="--index NAME"):
        hc.launch(base + ["--groups", "index"])
    assert hc.match_key("FUT", "NFO", "X", "2026-12-29", "SENSEX", None) != hc.match_key(
        "FUT", "BFO", "X", "2026-12-29", "SENSEX", None
    )


def test_history_export_tolerates_a_manifest_entry_that_is_not_an_object(tmp_path):
    store = hc.Store(tmp_path / "upstox" / "upstox_history.db", "upstox")
    day = dt.date(2026, 3, 2)
    iid = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", "a"))
    store.save(iid, "1m", day, day, [(hc.ist_seconds(day) + 33300, 1, 2, 0.5, 1.5, 10, 0)], True)
    folder = tmp_path / "out" / "1m"
    folder.mkdir(parents=True)
    (folder / "manifest.json").write_text(json.dumps({"NSE_TCS.parquet": "junk"}))
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 1
    assert json.loads((folder / "manifest.json").read_text())["NSE_TCS.parquet"]["rows"] == 1


def test_history_missing_symbols_file_is_a_clear_error(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)
    with pytest.raises(SystemExit, match="symbols-file .* not found"):
        _uh_run(tmp_path, "--groups", "equity", "--symbols-file", str(tmp_path / "none.csv"))


def test_history_rate_limiter_slows_down_after_throttling_and_recovers(tmp_path, monkeypatch, capsys):
    limiter = hc.RateLimiter(ah.RATE_LIMIT)
    assert limiter.gap == 0.8 and limiter.penalty == 0
    for expected in (1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0):
        limiter.slow_down()
        assert limiter.penalty == expected  # doubles, capped at MAX_PENALTY_SEC
    for _ in range(200):
        limiter.speed_up()
    assert limiter.penalty == 0.0  # back to the configured pace after enough good answers
    clock = {"t": 1000.0}
    monkeypatch.setattr(hc.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(hc, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter.slow_down()
    limiter.slow_down()  # 2 s extra
    limiter.wait()
    first = clock["t"]
    limiter.wait()
    assert clock["t"] - first >= 2.8  # 0.8 s pace plus the 2 s learned spacing

    down, store = _downloader(tmp_path, uh.UpstoxHistory())
    answers = iter([hc.RateLimited("slow"), hc.RateLimited("slow"), "ok"])

    def flaky():
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    assert down.call(flaky) == "ok"
    out = capsys.readouterr().out
    assert out.count("[retry] Upstox rate limited") == 2 and "(1/8)" in out and "(2/8)" in out


def test_history_killed_run_is_marked_interrupted_by_the_next_one(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    store.start_download("1m", 1, {})  # killed before finish_download
    store.start_download("1m", 1, {})
    assert [r[0] for r in store.conn.execute("SELECT status FROM downloads ORDER BY id")] == [
        "interrupted",
        "running",
    ]


def test_history_angel_master_leaves_out_exchange_test_contracts(angel_env, monkeypatch):
    scrips = [
        {
            "token": "1",
            "symbol": "11NSETEST-EQ",
            "name": "11NSETEST",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },
        {
            "token": "2",
            "symbol": "011NSETEST27NOV36FUT",
            "name": "011NSETEST",
            "instrumenttype": "FUTSTK",
            "exch_seg": "NFO",
            "expiry": "27NOV2036",
            "lotsize": "50",
        },
        {
            "token": "2885",
            "symbol": "RELIANCE-EQ",
            "name": "RELIANCE",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },
    ]
    monkeypatch.setattr(ah, "_fetch_scrips", lambda: scrips)
    assert [i.symbol for i in ah.AngelOneHistory().instrument_master()] == ["RELIANCE"]


def test_history_tick_slack_survives_binary_rounding():
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    bar = (start + 33300, 100.1, 100.3, 100.15, 100.2, 5, 0)  # low exactly one tick above the open
    assert 100.1 + 0.05 < 100.15  # the float trap
    assert hc.valid_candle(bar, start, start + 86400)
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE c(open, high, low, close, volume, oi)")
    conn.execute("INSERT INTO c VALUES(?,?,?,?,?,?)", bar[1:])
    assert conn.execute(f"SELECT {uh.VALID_SQL} FROM c").fetchone()[0] == 1


def test_history_upstox_32_bit_overflow_in_volume_and_oi_is_unwrapped(monkeypatch, tmp_path):
    day = "2024-04-18T00:00:00+05:30"
    body = {
        "status": "success",
        "data": {
            "candles": [
                [day, 13.2, 13.5, 12.9, 13.1, -81_000_000, -2_140_000_000],  # IDEA on a heavy day
                [day.replace("18", "19"), 13.1, 13.4, 12.8, 13.0, 650_000_000, 900],  # an ordinary day
                [day.replace("18", "22"), 13.0, 13.3, 12.7, 12.9, -(2**31) - 1, 0],  # beyond a 32-bit wrap
            ]
        },
    }
    monkeypatch.setattr(hc, "http_get", lambda url, timeout=30.0, headers=None: json.dumps(body).encode())
    candles = uh.get_candles("https://example.invalid/x")
    assert candles[0][5:] == (2**32 - 81_000_000, 2**32 - 2_140_000_000)
    assert candles[1][5:] == (650_000_000, 900)
    assert candles[2][5] == -(2**31) - 1  # not a wrap: left as sent, so the store refuses it
    assert (
        uh.unwrap_int32(-5.0) == 2**32 - 5 and uh.unwrap_int32(True) is True and uh.unwrap_int32(None) is None
    )
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "IDEA", "EQ", "NSE_EQ|IDEA"))
    assert store.save(iid, "1d", dt.date(2024, 4, 18), dt.date(2024, 4, 22), candles, True) == (2, 1)


def test_history_upstox_import_unwraps_32_bit_overflow(tmp_path):
    legacy = tmp_path / "market_history.db"
    c = sqlite3.connect(legacy)
    c.executescript("""
        CREATE TABLE instruments(id INTEGER PRIMARY KEY, uid TEXT UNIQUE, instrument_key TEXT, grp TEXT,
            segment TEXT, instrument_type TEXT, trading_symbol TEXT, name TEXT, isin TEXT, underlying TEXT,
            expiry TEXT, strike REAL, lot_size INTEGER);
        CREATE TABLE candles_1d(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE candles_1m(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE progress(instrument_id INTEGER, interval TEXT, chunk_start TEXT, chunk_end TEXT,
            rows INTEGER, complete INTEGER, fetched_at REAL,
            PRIMARY KEY(instrument_id, interval, chunk_start));
        INSERT INTO instruments VALUES(1,'NSE_EQ|IDEA|','NSE_EQ|IDEA','equity','NSE_EQ','EQ','IDEA',
            'Idea',NULL,NULL,NULL,NULL,1);
    """)
    day = hc.ist_seconds(dt.date(2024, 4, 18))
    c.executemany(
        "INSERT INTO candles_1d VALUES(?,?,?,?,?,?,?,?)",
        [
            (1, day, 13.2, 13.5, 12.9, 13.1, -81_000_000, 0),
            (1, day + 86400, 13.1, 13.4, 12.8, 13.0, -(2**31) - 1, 0),  # beyond a wrap: still refused
        ],
    )
    c.execute("INSERT INTO progress VALUES(1,'1d','2020-01-01','2024-12-31',2,1,5.0)")
    c.commit()
    c.close()
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    n = _uh_db(tmp_path)
    assert n.execute("select volume from candles").fetchall() == [(2**32 - 81_000_000,)]
    assert n.execute("select complete, rejected from progress").fetchone() == (0, 1)


def test_history_log_lines_stay_on_one_line(capsys):
    hc.log("[skip] X 1m 2026-01-01: HTTP 500 <html>\nbroken\r\npage")
    out = capsys.readouterr().out
    assert out.count("\n") == 1 and "HTTP 500 <html> broken page" in out


# IDEA FUT 29 DEC 26 at Upstox: daily OI exact, minute OI a wrapped 32-bit number (within -2**31..2**31).
_IDEA_DAYS = [
    # day, daily OI, raw minute OI as Upstox sends it
    (dt.date(2026, 11, 19), 3_150_000_000, 3_150_000_000 - 2**32),  # one wrap: negative
    (dt.date(2026, 11, 20), 4_720_000_000, 4_720_000_000 - 2**32),  # past 2**32: positive but 4.29B low
    (dt.date(2026, 12, 4), 6_410_000_000, 6_480_000_000 - 2 * 2**32),  # two wraps: -2.11B, negative again
    (dt.date(2026, 12, 7), 900_000, 905_000),  # small OI: untouched
]


def test_history_upstox_minute_oi_past_2_to_32_is_fixed_with_the_daily_oi():
    broker = uh.UpstoxHistory()
    candles, daily, expected = [], {}, []
    for day, day_oi, raw in _IDEA_DAYS:
        ts = hc.ist_seconds(day) + 55740
        candles.append((ts, 13.0, 13.2, 12.9, 13.1, 100, uh.unwrap_int32(raw)))  # what get_candles gives
        daily[day] = (5_000_000, day_oi)
        expected.append(raw % 2**32 + round((day_oi - raw % 2**32) / 2**32) * 2**32)
    fixed = broker.adjust_intraday(hc.Instrument("NFO", "IDEA FUT", "FUT", "k"), "1m", candles, daily)
    assert [c[6] for c in fixed] == [3_150_000_000, 4_720_000_000, 6_480_000_000, 905_000] == expected
    assert broker.adjust_intraday(None, "1m", [(None,) * 7, ("x",)], {}) == [(None,) * 7, ("x",)]


def test_history_downloader_passes_stored_daily_oi_to_the_broker(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    day, day_oi, raw = _IDEA_DAYS[2]

    def fetch(inst, tf, start, end):
        if tf == "1d":
            return [(hc.ist_seconds(day), 13.0, 13.2, 12.9, 13.1, 100, day_oi)]
        return [(hc.ist_seconds(day) + 55740, 13.0, 13.2, 12.9, 13.1, 100, uh.unwrap_int32(raw))]

    monkeypatch.setattr(broker, "fetch", fetch)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "IDEA FUT", "FUT", "NSE_FO|1", expiry="2026-12-29", underlying="IDEA")
    iid = store.instrument_id(inst)
    down.download(inst, iid, _walk_ctx(dt.datetime(2026, 12, 10, 19, 0, tzinfo=IST_TZ)), None)
    assert store.conn.execute("select oi from candles where timeframe='1m'").fetchall() == [(6_480_000_000,)]


def test_history_upstox_import_fixes_minute_oi_past_2_to_32(tmp_path):
    legacy = tmp_path / "market_history.db"
    c = sqlite3.connect(legacy)
    c.executescript("""
        CREATE TABLE instruments(id INTEGER PRIMARY KEY, uid TEXT UNIQUE, instrument_key TEXT, grp TEXT,
            segment TEXT, instrument_type TEXT, trading_symbol TEXT, name TEXT, isin TEXT, underlying TEXT,
            expiry TEXT, strike REAL, lot_size INTEGER);
        CREATE TABLE candles_1d(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE candles_1m(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE progress(instrument_id INTEGER, interval TEXT, chunk_start TEXT, chunk_end TEXT,
            rows INTEGER, complete INTEGER, fetched_at REAL,
            PRIMARY KEY(instrument_id, interval, chunk_start));
        INSERT INTO instruments VALUES(1,'NSE_FO|5|2026-12-29','NSE_FO|5','futures','NSE_FO','FUT',
            'IDEA FUT 29 DEC 26','IDEA',NULL,'IDEA','2026-12-29',NULL,71475);
    """)
    for n, (day, day_oi, raw) in enumerate(_IDEA_DAYS):
        c.execute("INSERT INTO candles_1d VALUES(1,?,13,13.2,12.9,13.1,100,?)", (hc.ist_seconds(day), day_oi))
        c.execute(
            "INSERT INTO candles_1m VALUES(1,?,13,13.2,12.9,13.1,100,?)", (hc.ist_seconds(day) + 55740, raw)
        )
    c.commit()
    c.close()
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    assert (
        uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    )  # no double fix
    n = _uh_db(tmp_path)
    got = [r[0] for r in n.execute("select oi from candles where timeframe='1m' order by ts")]
    assert got == [3_150_000_000, 4_720_000_000, 6_480_000_000, 905_000]


def test_history_high_oi_future_gets_fresh_daily_oi_each_night(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    seen, today = dt.date(2026, 10, 5), dt.date(2026, 12, 4)
    asked = []
    true_oi = 6_480_000_000  # minute OI that day, as at IDEA FUT 29 DEC 26

    def fetch(inst, tf, start, end):
        asked.append(tf)
        if tf == "1d":
            return [(hc.ist_seconds(today), 13.0, 13.2, 12.9, 13.1, 100, 6_410_000_000)]
        return [
            (hc.ist_seconds(today) + 55740, 13.0, 13.2, 12.9, 13.1, 100, uh.unwrap_int32(true_oi - 2 * 2**32))
        ]

    monkeypatch.setattr(broker, "fetch", fetch)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "IDEA FUT", "FUT", "NSE_FO|1", expiry="2026-12-29", underlying="IDEA")
    iid = store.instrument_id(inst)
    # First seen in October with a small OI; last night's minute OI was already 3.3 billion (one wrap undone).
    store.save(iid, "1d", seen, seen, [(hc.ist_seconds(seen), 13, 13.2, 12.9, 13.1, 100, 900_000_000)], False)
    store.save(
        iid,
        "1m",
        dt.date(2026, 12, 3),
        dt.date(2026, 12, 3),
        [(hc.ist_seconds(dt.date(2026, 12, 3)) + 55740, 13, 13.2, 12.9, 13.1, 100, 3_300_000_000)],
        True,
    )
    assert store.latest_oi(iid) == 3_300_000_000
    plan = " ".join(
        str(r)
        for r in store.conn.execute(
            "EXPLAIN QUERY PLAN SELECT oi FROM candles "
            "WHERE instrument_id=? AND timeframe=? ORDER BY ts DESC LIMIT 1",
            (iid, "1m"),
        )
    )
    assert "TEMP B-TREE" not in plan  # a primary-key seek, also with millions of candles
    down.download(inst, iid, _walk_ctx(dt.datetime(2026, 12, 4, 19, 0, tzinfo=IST_TZ)), None)
    assert asked[0] == "1d"  # daily OI fetched again although the contract was seen before
    minute = store.conn.execute(
        "select oi from candles where timeframe='1m' and ts=?", (hc.ist_seconds(today) + 55740,)
    ).fetchone()
    assert minute == (true_oi,)  # anchored on today's daily OI, not left 8.59 billion low
    small = hc.Instrument("NFO", "SBIN FUT", "FUT", "NSE_FO|2", expiry="2026-12-29", underlying="SBIN")
    assert (
        broker.refresh_daily(small, True, False, 40_000_000) is False
    )  # ordinary contracts: no extra request
    assert broker.refresh_daily(dataclasses.replace(small, underlying="X"), True, False, uh.HIGH_OI) is True


def test_history_latest_oi_takes_the_larger_of_daily_and_minute(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(
        hc.Instrument("NFO", "IDEA FUT", "FUT", "1", expiry="2026-12-29", underlying="IDEA")
    )
    day = hc.ist_seconds(dt.date(2026, 11, 20))
    store.save(
        iid,
        "1d",
        dt.date(2026, 11, 20),
        dt.date(2026, 11, 20),
        [(day, 12, 13, 11, 12, 100, 3_900_000_000)],
        True,
    )
    # The newest minute has crossed 2**32 and reads low after one unwrap.
    store.save(
        iid,
        "1m",
        dt.date(2026, 11, 20),
        dt.date(2026, 11, 20),
        [(day + 55800, 12, 13, 11, 12, 10, 420_000_000)],
        True,
    )
    assert store.latest_oi(iid) == 3_900_000_000
    assert (
        uh.UpstoxHistory().refresh_daily(
            hc.Instrument("NFO", "IDEA FUT", "FUT", "1", underlying="IDEA"), True, False, store.latest_oi(iid)
        )
        is True
    )
    assert store.latest_oi(store.instrument_id(hc.Instrument("NSE", "NEW", "EQ", "2"))) == 0


def test_history_upstox_import_reopens_each_window_with_its_own_invalid_count(tmp_path, capsys):
    legacy = tmp_path / "market_history.db"
    c = sqlite3.connect(legacy)
    c.executescript("""
        CREATE TABLE instruments(id INTEGER PRIMARY KEY, uid TEXT UNIQUE, instrument_key TEXT, grp TEXT,
            segment TEXT, instrument_type TEXT, trading_symbol TEXT, name TEXT, isin TEXT, underlying TEXT,
            expiry TEXT, strike REAL, lot_size INTEGER);
        CREATE TABLE candles_1d(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE candles_1m(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER, PRIMARY KEY(instrument_id, ts)) WITHOUT ROWID;
        CREATE TABLE progress(instrument_id INTEGER, interval TEXT, chunk_start TEXT, chunk_end TEXT,
            rows INTEGER, complete INTEGER, fetched_at REAL,
            PRIMARY KEY(instrument_id, interval, chunk_start));
        INSERT INTO instruments VALUES(1,'NSE_EQ|T|','NSE_EQ|T','equity','NSE_EQ','EQ','T','T',NULL,NULL,
            NULL,NULL,1);
    """)
    rows = []
    for day, bad in ((dt.date(2024, 6, 5), 3), (dt.date(2024, 7, 5), 0), (dt.date(2024, 8, 5), 1)):
        base = hc.ist_seconds(day) + 33300
        rows.append((1, base, 10, 12, 9, 11, 100, 0))
        rows += [(1, base + 60 * (k + 1), 0, 0, 0, 0, 10, 0) for k in range(bad)]  # zero prices
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?,?)", rows)
    c.executemany(
        "INSERT INTO progress VALUES(1,'1m',?,?,0,1,100.0)",
        [("2024-06-01", "2024-06-30"), ("2024-07-01", "2024-07-31"), ("2024-08-01", "2024-08-31")],
    )
    c.commit()
    c.close()
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    n = _uh_db(tmp_path)
    assert n.execute("select chunk_start, rejected, complete from progress order by 1").fetchall() == [
        ("2024-06-01", 3, 0),
        ("2024-07-01", 0, 1),
        ("2024-08-01", 1, 0),
    ]
    out = capsys.readouterr().out
    assert "[import] 1/1 T:" in out and "2 reopened" in out  # progress line and summary


def test_history_expiry_intraday_failure_is_retried_the_same_evening(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(hc, "now_ist", lambda: dt.datetime(2026, 12, 29, 19, 30, tzinfo=IST_TZ))
    day = hc.ist_seconds(expiry) + 55740
    answer = {"fail": True}

    def intraday(inst, tf):
        if answer["fail"]:
            raise hc.TemporaryError("intraday down")
        return [(day, 2, 2, 2, 2, 5, 9)]

    broker = _expiry_broker(monkeypatch, intraday)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "R", "CE", "NSE_FO|4", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    ctx = _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    down.walk(inst, iid, "1m", dt.date(2026, 12, 1), ctx)
    assert store.conn.execute("select complete, fetched_at from progress").fetchone() == (0, 0)
    answer["fail"] = False
    later = _walk_ctx(dt.datetime(2026, 12, 29, 20, 0, tzinfo=IST_TZ))  # a second run that evening
    down.walk(inst, iid, "1m", dt.date(2026, 12, 1), later)
    assert store.conn.execute("select complete, rows from progress").fetchone() == (1, 2)


def test_history_rate_limiter_keeps_spacing_longer_than_its_windows(monkeypatch):
    clock = {"t": 1000.0}
    monkeypatch.setattr(hc.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(hc, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter = hc.RateLimiter(hc.RateLimit(windows=((1.0, 3),), min_gap_sec=0.5))
    for _ in range(3):
        limiter.slow_down()  # penalty 1 -> 2 -> 4 seconds, longer than the 1-second window
    limiter.wait()
    first = clock["t"]
    limiter.wait()
    assert clock["t"] - first >= 4.5  # gap plus penalty, not forgotten after one second
    gap_only = hc.RateLimiter(hc.RateLimit(min_gap_sec=1.5))  # no windows at all
    gap_only.wait()
    first = clock["t"]
    gap_only.wait()
    assert clock["t"] - first >= 1.5


def test_history_counts_above_64_bits_are_rejected_not_crashing_sqlite(tmp_path):
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    ts = start + 33300
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, 2**63, 0), start, start + 86400) is None
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, 5, float(2**64)), start, start + 86400) is None
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, 2**63 - 1, 0), start, start + 86400)[5] == 2**63 - 1
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", "a"))
    day = dt.date(2026, 3, 2)
    assert store.save(iid, "1m", day, day, [(ts, 1, 2, 0.5, 1.5, 2**63, 0)], True) == (0, 1)


def test_history_broken_instrument_counts_as_a_failed_chunk(tmp_path, monkeypatch):
    broker = uh.UpstoxHistory()
    down, store = _downloader(tmp_path, broker)

    def broken(inst, iid, ctx, start):
        raise RuntimeError("unexpected answer")

    monkeypatch.setattr(down, "download", broken)
    now = dt.datetime(2026, 3, 2, 19, 0, tzinfo=IST_TZ)
    status = down.run([hc.Instrument("NSE", "TCS", "EQ", "a")], None, {"min_free_gb": 0}, now, hc.Calendar())
    assert status == "done" and down.counts["chunks_failed"] == 1  # so no sync marker is written


def test_history_export_keeps_two_tokens_with_the_same_symbol(tmp_path):
    store = hc.Store(tmp_path / "upstox" / "upstox_history.db", "upstox")
    day = dt.date(2026, 3, 2)
    for token, volume in (("old", 10), ("new", 20)):
        iid = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", token))
        store.save(iid, "1m", day, day, [(hc.ist_seconds(day) + 33300, 1, 2, 0.5, 1.5, volume, 0)], True)
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2
    manifest = json.loads((tmp_path / "out" / "1m" / "manifest.json").read_text())
    assert len(manifest) == 2 and len({m["instrument_id"] for m in manifest.values()}) == 2
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2  # a rerun keeps the same names
    assert len(json.loads((tmp_path / "out" / "1m" / "manifest.json").read_text())) == 2


def test_history_upstox_oi_fix_rounds_exactly_half_a_wrap_like_sqlite():
    day = dt.date(2025, 1, 1)
    ts = hc.ist_seconds(day) + 33300
    fixed = uh.UpstoxHistory().adjust_intraday(None, "1m", [(ts, 1, 1, 1, 1, 0, 0)], {day: (0, 2**31)})
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE candles(instrument_id, timeframe, ts, oi)")
    conn.executemany(
        "INSERT INTO candles VALUES(?,?,?,?)", [(1, "1d", hc.ist_seconds(day), 2**31), (1, "1m", ts, 0)]
    )
    conn.execute(uh.DAILY_OI_FIX, {"new": 1})
    sql = conn.execute("SELECT oi FROM candles WHERE timeframe='1m'").fetchone()[0]
    assert fixed[0][6] == sql == 2**32  # the import and the live download apply one rule


def test_history_upstox_import_legacy_skips_candles_without_a_timestamp(tmp_path):
    legacy = tmp_path / "market_history.db"
    c = sqlite3.connect(legacy)
    c.executescript("""
        CREATE TABLE instruments(id INTEGER PRIMARY KEY, uid TEXT UNIQUE, instrument_key TEXT, grp TEXT,
            segment TEXT, instrument_type TEXT, trading_symbol TEXT, name TEXT, isin TEXT, underlying TEXT,
            expiry TEXT, strike REAL, lot_size INTEGER);
        CREATE TABLE candles_1d(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER);
        CREATE TABLE candles_1m(instrument_id INTEGER, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
            volume INTEGER, oi INTEGER);
        CREATE TABLE progress(instrument_id INTEGER, interval TEXT, chunk_start TEXT, chunk_end TEXT,
            rows INTEGER, complete INTEGER, fetched_at REAL,
            PRIMARY KEY(instrument_id, interval, chunk_start));
        INSERT INTO instruments VALUES(1,'NSE_EQ|T|','NSE_EQ|T','equity','NSE_EQ','EQ','T','T',NULL,NULL,NULL,
            NULL,1);
        INSERT INTO candles_1d VALUES(1, NULL, 0, 0, 0, 0, 100, 0);
        INSERT INTO progress VALUES(1,'1d','2025-01-01','2025-01-31',1,1,1.0);
    """)
    c.execute(
        "INSERT INTO candles_1d VALUES(1,?,100,105,99,102,500,0)", (hc.ist_seconds(dt.date(2025, 1, 2)),)
    )
    c.commit()
    c.close()
    assert uh.main(["--data-dir", str(tmp_path), "import-legacy", "--from", str(legacy)]) == 0
    assert _uh_db(tmp_path).execute("select count(*) from candles").fetchone()[0] == 1


def test_history_valid_candle_price_range_matches_the_import_rule():
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    ts = start + 33300
    assert hc.valid_candle((ts, 1e15, 1e15, 1e15, 1e15, 0, 0), start, start + 86400) is None
    assert hc.valid_candle((ts, 1e14, 1e14, 1e14, 1e14, 0, 0), start, start + 86400)
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE c(open, high, low, close, volume, oi)")
    conn.executemany(
        "INSERT INTO c VALUES(?,?,?,?,?,?)", [(1e15, 1e15, 1e15, 1e15, 0, 0), (1e14, 1e14, 1e14, 1e14, 0, 0)]
    )
    assert [r[0] for r in conn.execute(f"SELECT {uh.VALID_SQL} FROM c")] == [0, 1]


# Angel One: the real AngelOneHistory with a fake SmartAPI client.

ANGEL_LISTED = dt.date(2023, 3, 1)  # the fake broker has no data before this day


def _angel_days(start, end):
    d = max(start, ANGEL_LISTED)
    while d <= min(end, dt.datetime.now(IST_TZ).date() - dt.timedelta(days=1)):
        if d.weekday() < 5:
            yield d
        d += dt.timedelta(days=1)


class _FakeSmartApi:
    def __init__(self, script=None):
        self.calls = []
        self.script = list(script or [])  # answers or exceptions for the first calls

    def getCandleData(self, params):
        self.calls.append(dict(params))
        if self.script:
            action = self.script.pop(0)
            if isinstance(action, Exception):
                raise action
            if action is not None:
                return action
        start, end = (dt.date.fromisoformat(params[k][:10]) for k in ("fromdate", "todate"))
        base = 20000.0 if params["symboltoken"] == "99926033" else 100.0
        rows = []
        for d in _angel_days(start, end):
            if params["interval"] == "ONE_DAY":
                rows.append([f"{d.isoformat()}T00:00:00+05:30", base, base + 1, base - 1, base + 0.5, 30])
            else:
                for minute in (15, 16, 17):
                    stamp = dt.datetime(d.year, d.month, d.day, 9, minute, tzinfo=IST_TZ).isoformat()
                    rows.append([stamp, base, base + 1, base - 1, base + 0.5, 10])
        return {"status": True, "message": "SUCCESS", "errorcode": "", "data": rows}


@pytest.fixture
def angel_env(tmp_path, monkeypatch):
    for k, v in {
        "SQ4_API_KEY": "k1",
        "SQ4_CLIENT_CODE": "c1",
        "SQ4_PIN": "1234",
        "SQ4_TOTP_SECRET": "S",
    }.items():
        monkeypatch.setenv(k, v)
    hc.STOP.clear()
    monkeypatch.setattr(hc, "sleep", lambda s: None)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    monkeypatch.setattr(hc, "start_watchdog", lambda: None)
    monkeypatch.setattr(hc, "read_holiday_file", lambda path=None: set())
    scrips = [
        {
            "token": "2885",
            "symbol": "RELIANCE-EQ",
            "name": "RELIANCE",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },
        {"token": "11536", "symbol": "TCS-EQ", "name": "TCS", "instrumenttype": "", "exch_seg": "NSE"},
        {
            "token": "99926033",
            "symbol": "Nifty 200",
            "name": "NIFTY 200",
            "instrumenttype": "AMXIDX",
            "exch_seg": "NSE",
        },
        {
            "token": "3045",
            "symbol": "SBIN-BE",
            "name": "SBIN",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },  # not EQ
        {
            "token": "500325",
            "symbol": "RELIANCE",
            "name": "RELIANCE",
            "instrumenttype": "",
            "exch_seg": "BSE",
        },
        {
            "token": "35000",
            "symbol": "BANKNIFTY29DEC2669400CE",
            "name": "BANKNIFTY",
            "instrumenttype": "OPTIDX",
            "exch_seg": "NFO",
            "expiry": "29DEC2026",
            "strike": "6940000.000000",
            "lotsize": "30",
        },
        {
            "token": "36687",
            "symbol": "SBIN29DEC26FUT",
            "name": "SBIN",
            "instrumenttype": "FUTSTK",
            "exch_seg": "NFO",
            "expiry": "29DEC2026",
            "strike": "-1.000000",
            "lotsize": "750",
        },
        {
            "token": "1",
            "symbol": "BAD",
            "name": "BAD",
            "instrumenttype": "FUTSTK",
            "exch_seg": "NFO",
            "expiry": "N/A",
        },
    ]
    monkeypatch.setattr(ah, "_fetch_scrips", lambda: scrips)
    state = {"client": _FakeSmartApi(), "logins": 0}

    def fake_login(creds):
        assert creds == {
            "ANGEL_API_KEY": "k1",
            "ANGEL_CLIENT_CODE": "c1",
            "ANGEL_PIN": "1234",
            "ANGEL_TOTP_SECRET": "S",
        }
        state["logins"] += 1
        return state["client"]

    monkeypatch.setattr(ah, "_login_once", fake_login)
    return tmp_path, state


def _angel_run(tmp_path, *extra, timeframe="1m"):
    return ah.main(
        [
            "--data-dir",
            str(tmp_path),
            "--env-prefix",
            "SQ4",
            "run",
            "--symbols",
            "RELIANCE",
            "tcs",
            "--index",
            "nifty 200",
            "--timeframe",
            timeframe,
            *extra,
        ]
    )


def _angel_db(tmp_path):
    return sqlite3.connect(tmp_path / "angelone" / "angelone_history.db")


def _angel_rows(per_day=3):
    return per_day * sum(1 for _ in _angel_days(ANGEL_LISTED, dt.datetime.now(IST_TZ).date()))


def test_history_angel_master_parses_equities_indices_and_derivatives(angel_env):
    master = {i.symbol: i for i in ah.AngelOneHistory().instrument_master()}
    assert master["RELIANCE"].exchange in ("NSE", "BSE") and "SBIN" not in master  # BE series left out
    assert master["NIFTY 200"].kind == "INDEX" and master["NIFTY 200"].token == "99926033"
    option = master["BANKNIFTY29DEC2669400CE"]
    assert (option.kind, option.expiry, option.strike, option.lot_size, option.group) == (
        "CE",
        "2026-12-29",
        69400.0,
        30,
        "idxopt",
    )
    assert master["SBIN29DEC26FUT"].group == "futures" and "BAD" not in master


def test_history_angel_full_run_rerun_and_broker_identity(angel_env):
    tmp_path, state = angel_env
    assert _angel_run(tmp_path) == 0
    c = _angel_db(tmp_path)
    per = dict(
        c.execute(
            "SELECT i.symbol, COUNT(*) FROM candles c JOIN instruments i ON i.id=c.instrument_id "
            "WHERE c.timeframe='1m' GROUP BY 1"
        )
    )
    assert per == {"RELIANCE": _angel_rows(), "TCS": _angel_rows(), "NIFTY 200": _angel_rows()}
    assert c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1d'").fetchone()[0] == 3 * _angel_rows(1)
    assert c.execute("SELECT DISTINCT broker FROM v_candles").fetchall() == [("angelone",)]
    assert (
        c.execute("SELECT MIN(ist) FROM v_candles WHERE symbol='TCS' AND timeframe='1m'")
        .fetchone()[0]
        .startswith("2023-03-01 09:15")
    )
    minute = [p for p in state["client"].calls if p["interval"] == "ONE_MINUTE"]
    spans = {
        (dt.date.fromisoformat(p["todate"][:10]) - dt.date.fromisoformat(p["fromdate"][:10])).days
        for p in minute
    }
    assert max(spans) <= 29  # a 30-day window, the SmartAPI 1-minute limit
    # The daily pass found the listing day, so no 1-minute window before it was asked for.
    assert min(dt.date.fromisoformat(p["fromdate"][:10]) for p in minute) >= ANGEL_LISTED
    calls = len(state["client"].calls)
    assert _angel_run(tmp_path) == 0
    assert len(state["client"].calls) == calls and state["logins"] == 1  # synced: no request, no login
    assert [r[0] for r in c.execute("SELECT status FROM downloads ORDER BY id")] == ["done"]


def test_history_angel_minute_walk_stops_after_a_year_without_candles(angel_env, monkeypatch):
    tmp_path, state = angel_env
    original = _FakeSmartApi.getCandleData

    def daily_since_2010(self, params):
        answer = original(self, params)
        if params["interval"] == "ONE_DAY":  # daily history reaches 2010, minute history only 2023-03
            start = max(dt.date.fromisoformat(params["fromdate"][:10]), dt.date(2010, 1, 4))
            end = min(dt.date.fromisoformat(params["todate"][:10]), ANGEL_LISTED - dt.timedelta(days=1))
            day = start
            while day <= end:
                if day.weekday() < 5:
                    answer["data"].append([f"{day.isoformat()}T00:00:00+05:30", 50, 51, 49, 50.5, 10])
                day += dt.timedelta(days=1)
        return answer

    monkeypatch.setattr(_FakeSmartApi, "getCandleData", daily_since_2010)
    assert ah.main(["--data-dir", str(tmp_path), "--env-prefix", "SQ4", "run", "--symbols", "TCS"]) == 0
    minute = [
        dt.date.fromisoformat(p["fromdate"][:10])
        for p in state["client"].calls
        if p["interval"] == "ONE_MINUTE"
    ]
    oldest = min(minute)
    assert dt.date(2021, 12, 1) < oldest < ANGEL_LISTED  # about 365 empty days past the listing, not to 2010
    assert sum(1 for d in minute if d < ANGEL_LISTED) == 13  # ceil(365 / 30) empty windows


def test_history_angel_interrupted_run_resumes_without_duplicates(angel_env, monkeypatch):
    tmp_path, state = angel_env
    original = _FakeSmartApi.getCandleData

    def stopping(self, params):
        if len(self.calls) == 20:
            hc.STOP.set()
        return original(self, params)

    monkeypatch.setattr(_FakeSmartApi, "getCandleData", stopping)
    assert _angel_run(tmp_path) == 0
    c = _angel_db(tmp_path)
    assert c.execute("SELECT status FROM downloads").fetchone()[0] == "stopped"
    partial = c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1m'").fetchone()[0]
    assert 0 < partial < 3 * _angel_rows()
    monkeypatch.setattr(_FakeSmartApi, "getCandleData", original)
    assert _angel_run(tmp_path) == 0
    assert c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1m'").fetchone()[0] == 3 * _angel_rows()


def test_history_angel_errors_retry_relogin_skip_and_fill_next_run(angel_env):
    tmp_path, state = angel_env
    smart = importlib.import_module("SmartApi.smartExceptions")
    state["client"] = _FakeSmartApi(
        script=[
            smart.DataException(
                "Couldn't parse the JSON response: b'Access denied because of exceeding access rate'"
            ),
            smart.TokenException("Invalid Token"),
            {
                "status": False,
                "message": "Something Went Wrong, Please Try After Sometime",
                "errorcode": "AB1004",
            },
            {
                "status": False,
                "message": "Invalid symboltoken",
                "errorcode": "AB9999",
            },  # permanent: chunk skipped
        ]
    )
    assert _angel_run(tmp_path, timeframe="1d") == 0
    assert state["logins"] == 2  # TokenException -> one re-login; "symboltoken" is no session error
    c = _angel_db(tmp_path)
    assert c.execute("SELECT COUNT(*) FROM errors WHERE message LIKE '%AB9999%'").fetchone()[0] == 1
    assert c.execute("SELECT COUNT(*) FROM candles").fetchone()[0] < 3 * _angel_rows(1)
    assert _angel_run(tmp_path, timeframe="1d") == 0  # the skipped chunk has no progress row: asked again
    assert c.execute("SELECT COUNT(*) FROM candles").fetchone()[0] == 3 * _angel_rows(1)


def test_history_angel_refused_or_missing_login_stops_with_78(angel_env, monkeypatch):
    tmp_path, state = angel_env
    attempts = []

    def refused(creds):
        attempts.append(1)
        raise recorder_common.refusal("generateSession failed", "Invalid PIN")

    monkeypatch.setattr(ah, "_login_once", refused)
    monkeypatch.setattr(recorder_common.time, "sleep", lambda s: None)
    assert _angel_run(tmp_path) == hc.EXIT_LOGIN_REFUSED
    assert len(attempts) == 2  # recorder_common.login: at most two attempts, never more
    assert _angel_db(tmp_path).execute("SELECT status FROM downloads").fetchone()[0] == "login_refused"
    monkeypatch.delenv("SQ4_PIN")
    monkeypatch.setattr(recorder_common, "load_dotenv", lambda *a, **k: None)
    assert _angel_run(tmp_path) == hc.EXIT_LOGIN_REFUSED
    assert len(attempts) == 2  # a missing key never reaches the broker


def test_history_angel_timeframes_stay_apart_and_export_parquet(angel_env, capsys):
    tmp_path, _ = angel_env
    assert _angel_run(tmp_path, timeframe="1d") == 0
    assert _angel_run(tmp_path, timeframe="1m") == 0
    c = _angel_db(tmp_path)
    assert dict(c.execute("SELECT timeframe, COUNT(*) FROM candles GROUP BY 1")) == {
        "1d": 3 * _angel_rows(1),
        "1m": 3 * _angel_rows(),
    }
    assert c.execute("SELECT value FROM meta WHERE key='chunks:1d'").fetchone() == ("days:2000",)
    assert ah.main(["--data-dir", str(tmp_path), "stats"]) == 0
    out = capsys.readouterr().out
    assert "broker: angelone" in out and "chunks still failing (retried next run): 0" in out
    assert "equity/index trading days without 1m data: 0" in out
    assert ah.main(["--data-dir", str(tmp_path), "export", "--timeframe", "1m"]) == 0
    folder = tmp_path / "angelone" / "parquet" / "1m"
    manifest = json.loads((folder / "manifest.json").read_text())
    assert set(manifest) == {"NSE_RELIANCE.parquet", "NSE_TCS.parquet", "NSE_NIFTY_200.parquet"}
    table = pq.read_table(folder / "NSE_TCS.parquet")
    assert table.num_rows == _angel_rows() == manifest["NSE_TCS.parquet"]["rows"]
    assert set(table.column("broker").to_pylist()) == {"angelone"}
    assert hc.sha256_file(folder / "NSE_TCS.parquet") == manifest["NSE_TCS.parquet"]["sha256"]


def test_history_angel_classifies_errors():
    assert isinstance(ah.classify("Access denied because of exceeding access rate"), hc.RateLimited)
    assert isinstance(ah.classify("Invalid Token", "AG8001"), hc.SessionExpired)
    assert isinstance(ah.classify("Token Expired"), hc.SessionExpired)
    assert isinstance(ah.classify("Something Went Wrong", "AB1004"), hc.TemporaryError)
    assert isinstance(ah.classify("Invalid symboltoken", "AB9999"), hc.PermanentError)
    assert set(ah.INTERVALS) == set(ah.CHUNKS)
    assert ah.candle_seconds("2024-01-01T09:15:00+05:30") == ah.candle_seconds("2024-01-01T09:15:00")
    assert ah.candle_seconds("garbage") is None and ah.scrip_expiry("N/A") == ""


# --- Telegram Updates (Offline, Mocked HTTP) ---


def _telegram(tmp_path, monkeypatch, configured=True):
    """Set up telegram_notify with test settings and a fake Bot API; return (module, settings, sent)."""
    import telegram_notify as tn

    env = {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "FILE_PREFIX": "kotak_full_",
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
        "TELEGRAM_BOT_TOKEN": "123456:SECRET-TOKEN-abcdefghijklmnop" if configured else "",
        "TELEGRAM_CHAT_ID": "42",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    settings = tn.Settings()
    settings.data_dir = tmp_path
    sent = []

    class Reply:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            return self.body

    def fake_urlopen(request, timeout):
        sent.append(json.loads(request.data)["text"])
        return Reply(b'{"ok": true}')

    monkeypatch.setattr(tn.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(tn.time, "sleep", lambda _: None)
    return tn, settings, sent


def test_telegram_is_silent_and_succeeds_without_configuration(tmp_path, monkeypatch, capsys):
    tn, settings, sent = _telegram(tmp_path, monkeypatch, configured=False)
    assert tn.cmd_test(settings) == 0 and sent == []
    assert "not set" in capsys.readouterr().out


def test_env_and_holiday_files_with_a_utf8_bom_are_read(tmp_path, monkeypatch):
    import telegram_notify as tn

    env = tmp_path / ".env"
    env.write_bytes(b"\xef\xbb\xbfDR_TEST_BOM_KEY=hello\n")
    monkeypatch.delenv("DR_TEST_BOM_KEY", raising=False)
    tn.load_dotenv_file(env)
    assert os.environ.pop("DR_TEST_BOM_KEY", None) == "hello"
    (tmp_path / "nse_holidays.txt").write_bytes(b"\xef\xbb\xbf2026-01-26  # Republic Day\n")
    assert is_listed_holiday(tmp_path, dt.date(2026, 1, 26))
    settings = SimpleNamespace(data_dir=tmp_path)
    assert tn.is_holiday(settings, dt.date(2026, 1, 26))
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    assert eod_loader.holidays() == {"2026-01-26"}


def test_telegram_env_parsing_token_check_and_manifest_based_status(tmp_path, monkeypatch, capsys):
    import telegram_notify as tn

    env_file = tmp_path / ".env"
    env_file.write_text("TG_A=abc # note\nTG_B='x # y'\nTG_C=\"q\"  # c\n")
    for key in ("TG_A", "TG_B", "TG_C"):
        monkeypatch.delenv(key, raising=False)
    tn.load_dotenv_file(env_file)
    assert (os.environ["TG_A"], os.environ["TG_B"], os.environ["TG_C"]) == ("abc", "x # y", "q")

    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    settings.token = "123:short # comment"
    assert tn.cmd_test(settings) == 1 and sent == []
    assert "123" not in capsys.readouterr().out

    settings.token = "123456:SECRET-TOKEN-abcdefghijklmnop"
    day = dt.date(2026, 1, 5)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(1767585600))
    w.close()
    conn = sqlite3.connect(p)
    conn.execute("UPDATE session_meta SET finalized=1")  # flag set, but no manifest was published
    conn.commit()
    conn.close()
    assert tn.cmd_report(settings, day, False) == 0
    assert sent[-1].startswith("❌") and "NOT finalized" in sent[-1]


def test_telegram_send_retries_and_never_prints_the_token(tmp_path, monkeypatch, capsys):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    calls = []

    def failing(request, timeout):
        calls.append(request.full_url)
        raise _urlerr.URLError(f"cannot reach {request.full_url}")

    monkeypatch.setattr(tn.urllib.request, "urlopen", failing)
    assert tn.cmd_test(settings) == 1
    assert len(calls) == 3
    assert "SECRET" not in capsys.readouterr().out


def test_telegram_rate_limit_does_not_sleep_after_the_last_attempt(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    sleeps = []
    monkeypatch.setattr(tn.time, "sleep", sleeps.append)

    def limited(request, timeout):
        raise _urlerr.HTTPError(
            request.full_url, 429, "Too Many Requests", {}, io.BytesIO(b'{"parameters": {"retry_after": 7}}')
        )

    monkeypatch.setattr(tn.urllib.request, "urlopen", limited)
    assert tn.cmd_test(settings) == 1
    assert sleeps == [7, 7]


def test_telegram_tolerates_null_retry_after_non_object_answers_and_state(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    sleeps = []
    monkeypatch.setattr(tn.time, "sleep", sleeps.append)
    for body in (b'{"parameters": {"retry_after": null}}', b"[]", b'{"parameters": []}'):

        def limited(request, timeout, body=body):
            raise _urlerr.HTTPError(request.full_url, 429, "Too Many Requests", {}, io.BytesIO(body))

        monkeypatch.setattr(tn.urllib.request, "urlopen", limited)
        sleeps.clear()
        assert tn.cmd_test(settings) == 1
        assert sleeps == [5, 5], body

    class Reply(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

    monkeypatch.setattr(tn.urllib.request, "urlopen", lambda request, timeout: Reply(b"[]"))
    assert tn.cmd_test(settings) == 1  # a non-object answer is a failed send, not a crash
    for content in ("[]", "null", "123"):
        (tmp_path / f"telegram_{settings.source}_state.json").write_text(content)
        assert tn._load_state(settings) == {}


def test_telegram_day_report_summarises_the_finalized_session(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(1767585600, upper=110.0, lower=90.0))
    w.add({"type": "DISCONNECT", "ts": 1767585601})
    w.add({"type": "RECONNECT", "ts": 1767585631, "gap_sec": 30.0})
    w.add(_band_tick(1767585632, upper=121.0, lower=99.0))
    w.close()
    finalize(p, export_parquet=True)
    assert tn.cmd_report(settings, day, False) == 0
    text = sent[0]
    assert text.startswith("⚠️ KOTAK") and "finalized" in text
    assert "Ticks: 2" in text and "Circuit bands: 2 rows (1 changes)" in text
    assert "1 disconnects (30 s gap)" in text and "6 Parquet files" in text
    assert "SECRET" not in text


def test_telegram_report_flags_a_missing_trading_day_but_not_a_holiday(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    assert tn.cmd_report(settings, dt.date(2026, 1, 5), False) == 0  # Monday, no file
    assert sent and sent[0].startswith("❌") and "no recording file" in sent[0]
    (tmp_path / "nse_holidays.txt").write_text("2026-01-06\n")
    assert tn.cmd_report(settings, dt.date(2026, 1, 6), False) == 0
    assert tn.cmd_report(settings, dt.date(2026, 1, 10), False) == 0  # Saturday
    assert len(sent) == 1


def test_telegram_watch_without_config_keeps_state_and_report_checks_parquet_files(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch, configured=False)
    assert tn.cmd_watch(settings, dt.datetime(2026, 1, 5, 10, 0, tzinfo=tn.IST)) == 0
    assert not tn._state_path(settings).exists()

    env_file = tmp_path / ".env"
    env_file.write_text("export TG_X=1\n")
    monkeypatch.delenv("TG_X", raising=False)
    tn.load_dotenv_file(env_file)
    assert os.environ["TG_X"] == "1"

    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(1767585600))
    w.close()
    m = finalize(p, export_parquet=True)
    (tmp_path / m["parquet"]["depth"]["file"]).unlink()
    assert tn.cmd_report(settings, day, False) == 0
    assert sent[-1].startswith("❌") and "PROBLEM: depth Parquet missing" in sent[-1]


def test_report_flags_a_manifest_without_parquet_and_unit_paths_keep_dollar(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    db = tmp_path / "kotak_full_2026-01-05.db"
    db.write_bytes(b"x")
    db.with_suffix(".manifest.json").write_text(
        json.dumps({"finalized": True, "file": db.name, "parquet": {}})
    )
    assert tn.manifest_status(db).startswith("PROBLEM")
    assert hc.systemd_quote("/data/my$dir", command=False) == "/data/my$dir"
    assert hc.systemd_quote("/data/my$dir") == "/data/my$$dir"


def test_report_for_archived_session_with_a_problem_is_not_marked_ok(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    manifest = tmp_path / f"kotak_full_{day}.manifest.json"
    entry = {"file": f"kotak_full_{day}.ticks.parquet", "size_bytes": 3}
    head = {"finalized": True, "file": f"kotak_full_{day}.db"}
    manifest.write_text(json.dumps({**head, "parquet": {"ticks": entry, "depth": "bad"}}))
    report = tn.build_report(settings, day)
    assert report.startswith("❌") and "PROBLEM" in report
    (tmp_path / entry["file"]).write_bytes(b"abc")
    manifest.write_text(json.dumps({**head, "parquet": {"ticks": entry}}))
    assert tn.build_report(settings, day).startswith("✅")
    for broken in ("{not json", "[]"):
        manifest.write_text(broken)
        assert tn.build_report(settings, day).startswith("❌")
    for parquet in ("bad", [1, 2]):  # non-empty, but not a mapping of artifacts
        manifest.write_text(json.dumps({**head, "parquet": parquet}))
        report = tn.build_report(settings, day)
        assert report.startswith("❌") and "malformed" in report


def test_telegram_morning_catch_up_reports_the_previous_trading_day(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    (tmp_path / "nse_holidays.txt").write_text("2026-01-02\n")  # Friday holiday
    monday_morning = dt.datetime(2026, 1, 5, 9, 0, tzinfo=tn.IST)
    assert tn.report_day(settings, monday_morning) == dt.date(2026, 1, 1)
    assert tn.report_day(settings, monday_morning.replace(hour=16)) == dt.date(2026, 1, 5)
    monkeypatch.setattr(tn, "unit_status", lambda unit: {"Result": "start-limit-hit", "ExecMainStatus": "1"})
    assert tn.cmd_failed(settings, "data-recorder-kotak-api.service") == 0
    assert "reset-failed data-recorder-kotak-api.service" in sent[-1]


def test_telegram_weekend_catch_up_reports_friday_once(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    clock = {"now": dt.datetime(2026, 1, 10, 17, 0, tzinfo=tn.IST)}  # Saturday evening, after a reboot
    monkeypatch.setattr(tn, "now_ist", lambda: clock["now"])
    assert tn.report_day(settings, clock["now"]) == dt.date(2026, 1, 9)  # the Friday that was missed
    assert tn.cmd_report(settings, None, False) == 0 and len(sent) == 1 and "2026-01-09" in sent[-1]
    assert tn.cmd_report(settings, None, False) == 0 and len(sent) == 1  # not sent twice
    (tmp_path / "nse_holidays.txt").write_text("2026-01-12\n")
    clock["now"] = dt.datetime(2026, 1, 12, 16, 0, tzinfo=tn.IST)  # Monday holiday: the timer still runs
    assert tn.cmd_report(settings, None, False) == 0 and len(sent) == 1
    assert tn.cmd_report(settings, dt.date(2026, 1, 9), False) == 0 and len(sent) == 2  # explicit date


def test_telegram_bad_stale_setting_falls_back_instead_of_crashing(tmp_path, monkeypatch, capsys):
    import telegram_notify as tn

    for raw in ("5m", "nan", "-3", "0"):
        monkeypatch.setenv("TELEGRAM_STALE_SEC", raw)
        assert tn.Settings().stale_sec == 300.0
    assert "not a positive number" in capsys.readouterr().out
    monkeypatch.setenv("TELEGRAM_STALE_SEC", "120")
    assert tn.Settings().stale_sec == 120.0


def test_telegram_manifest_entry_without_a_name_or_with_a_boolean_size_is_a_problem(tmp_path):
    import telegram_notify as tn

    db = tmp_path / "kotak_full_2026-01-05.db"
    db.write_bytes(b"x")
    (tmp_path / "t.parquet").write_bytes(b"a")
    manifest = db.with_suffix(".manifest.json")
    for entry in (
        {"file": "", "size_bytes": tmp_path.stat().st_size},  # would point at the directory
        {"file": "t.parquet", "size_bytes": True},  # True == 1 in Python
    ):
        manifest.write_text(json.dumps({"finalized": True, "file": db.name, "parquet": {"ticks": entry}}))
        assert tn.manifest_status(db).startswith("PROBLEM"), entry
    manifest.write_text(
        json.dumps(
            {"finalized": True, "file": db.name, "parquet": {"ticks": {"file": "t.parquet", "size_bytes": 1}}}
        )
    )
    assert not tn.manifest_status(db).startswith("PROBLEM")


def test_telegram_report_counts_auth_errors_as_warnings(tmp_path):
    import telegram_notify as tn

    db = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(db, "OPENALGO", flush_size=1)
    w.add_feed_event("AUTH_ERROR", 1000.0, None, "authentication failed")
    w.add_feed_event("FEED_WARNING", 1001.0, None, "x")
    w.close()
    assert tn.session_stats(db)["warnings"] == 2


def test_telegram_watch_alerts_once_and_reports_recovery(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    at = lambda hh, mm: dt.datetime(2026, 1, 5, hh, mm, tzinfo=tn.IST)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(at(10, 0).timestamp()))
    w.flush()
    assert tn.cmd_watch(settings, at(10, 3)) == 0 and sent == []  # 3 minutes: fine
    assert tn.cmd_watch(settings, at(10, 6)) == 0 and "silent" in sent[-1]
    assert tn.cmd_watch(settings, at(10, 11)) == 0 and len(sent) == 1  # no repeat
    w.add(_band_tick(at(10, 12).timestamp()))
    w.flush()
    assert tn.cmd_watch(settings, at(10, 13)) == 0 and "recording again" in sent[-1]
    assert tn.cmd_watch(settings, at(16, 0)) == 0 and len(sent) == 2  # after market hours
    w.close()


def test_telegram_failure_alert_explains_a_refused_login(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    monkeypatch.setattr(tn, "unit_status", lambda unit: {"Result": "exit-code", "ExecMainStatus": "78"})
    assert tn.cmd_failed(settings, "data-recorder-kotak-recorder.service") == 0
    assert (
        "refused the login" in sent[0]
        and "sudo systemctl start data-recorder-kotak-recorder.service" in sent[0]
    )


# --- Installer ---


def test_install_sh_never_lets_root_follow_a_planted_link(tmp_path):
    import subprocess

    install = os.path.join(os.path.dirname(os.path.abspath(__file__)), "install.sh")
    with open(install, encoding="utf-8") as handle:
        script = handle.read()
    body = script.split("# --- Directories, env file and API token ---", 1)[1].split(
        "# --- Systemd units ---"
    )[0]
    # Inside the directories the services can write, only the service account creates anything.
    assert (
        'as_service install -d -m 0750 "$RECORDINGS" "$RECORDINGS/snapshots" "$BASE/data" "$BASE/logs"'
        in body
    )
    assert 'install -d -m 0750 -o "$RUN_UID" -g "$RUN_GID" \\\n  "$RECORDINGS"' not in script
    assert '>"$BASE/data/nse_holidays.txt"' not in script
    # The env file is never readable by others, and close times are left to .env.
    assert '(umask 077 && cat >"$ENV_FILE.tmp")' in body and "FULL_DEPTH_SHUTDOWN_TIME" not in body
    # refuse_link stops on a symbolic link.
    helper = script.split("refuse_link() {", 1)[1].split("\n}\n", 1)[0]
    target = tmp_path / "shadow"
    target.write_text("x")
    link = tmp_path / ".env"
    link.symlink_to(target)
    run = lambda path: subprocess.run(
        ["bash", "-c", "refuse_link() {" + helper + '\n}\nrefuse_link "$1"', "_", str(path)],
        capture_output=True,
        text=True,
    )
    refused = run(link)
    assert refused.returncode == 1 and "symbolic link" in refused.stdout
    assert run(target).returncode == 0
    assert subprocess.run(["bash", "-n", str(install)]).returncode == 0

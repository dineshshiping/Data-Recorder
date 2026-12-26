#!/usr/bin/env python3
"""Offline tests for the Data-Recorder platform.

Covers FullDepthWriter storage, one-minute depth summaries, crash recovery and restart gaps,
Parquet export and finalize, archiving, the HTTP API, the Kotak, Angel and OpenAlgo recorders,
the NSE EOD loader, last traded quantity and circuit limits, and the Upstox history downloader.
Run with `pytest -q test_platform.py`. No network access or broker login is needed: broker
feeds and HTTP calls are faked, and test files are written under pytest's tmp_path.
"""

import bisect
import datetime as dt
import gc
import gzip
import hashlib
import importlib
import io
import json
import logging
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

import data_server
import eod_loader
import upstox_history as uh
from data_server import (
    SUMMARY_FIELDS,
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


# --- Last Traded Quantity And Circuit Limits ---


def test_restart_replays_clamped_packets_received_before_any_newer_packet(tmp_path):
    p = tmp_path / "clamp-restart.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(30, "X", 1))
    w.idle(now=200)  # minutes before 120 are published
    w.add(_sym_event(100, "X", 5))  # clock stepped back: clamped into the open minute 120
    w.flush()
    w.conn.close()
    w.lock.close()  # crash before any packet with ts >= 120 arrived
    FullDepthWriter(p, "KOTAK", flush_size=1).close()
    c = sqlite3.connect(p)
    row = c.execute("select packet_count, volume_delta from depth_summary_1m where minute_ts=120").fetchone()
    c.close()
    assert row == (1, 4)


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


def test_book_validation_rejects_gaps_non_finite_values_and_priceless_quantity():
    lvl = lambda price, qty=10, orders=1: {"price": price, "qty": qty, "orders": orders}
    empty = lvl(0.0, 0, 0)
    bids = [lvl(100.0), lvl(99.95)] + [empty] * 3
    asks = [lvl(100.05), lvl(100.1)] + [empty] * 3
    assert validate_book(bids, asks)  # trailing empty levels are normal
    assert not validate_book([lvl(100.0), lvl(float("nan"))] + [empty] * 3, asks)
    assert not validate_book(bids, [lvl(100.05), lvl(float("inf"))] + [empty] * 3)
    assert not validate_book([empty, lvl(99.95)] + [empty] * 3, asks)  # level 1 missing
    assert not validate_book([lvl(0.0, 500, 3), lvl(100.0)] + [empty] * 3, asks)
    assert not validate_book([lvl(100.0), lvl(0.0, 500, 3)] + [empty] * 3, asks)
    assert not validate_book([lvl(100.0, None)] + [empty] * 4, asks)


def test_malformed_depth_values_keep_the_tick_and_never_block_the_writer(tmp_path):
    d = make_depth(
        receive_ts=61,
        exchange_ts="25/12/2026 10:00:00",
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number="n/a",
        bids=[{"price": "100", "quantity": "12x", "orders": 1}],
        asks=[{"price": float("nan"), "quantity": 5, "orders": 1}],
        total_buy_qty=float("nan"),
        total_sell_qty=1e30,
    )
    assert d["book_valid"] == 0
    assert (d["exchange_ts"], d["sequence_number"], d["total_buy_qty"], d["total_sell_qty"]) == (None,) * 4
    assert d["bids"][0] == {"price": 100.0, "qty": None, "orders": 1}
    assert d["asks"][0]["price"] is None
    p = tmp_path / "malformed.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    tick = event(61, 100)
    tick["_depth"] = d
    w.add(tick)
    w.add(event(62, 110))  # the next flush still works
    w.close()
    c = sqlite3.connect(p)
    assert c.execute("select count(*) from depth5").fetchone()[0] == 2
    first = c.execute("select bid_qty_1, ask_price_1, book_valid from depth5 order by event_id").fetchone()
    c.close()
    assert first == (None, None, 0)


def test_unstorable_tick_values_are_skipped_or_zeroed_with_a_warning(tmp_path):
    p = tmp_path / "nan.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    bad = _band_tick(61)
    bad["ltp"] = float("nan")  # SQLite would store NULL in a NOT NULL column and fail every flush
    assert w.add(bad) is None
    odd = _band_tick(62)
    odd["atp"], odd["oi"] = float("inf"), 2**70
    eid = w.add(odd)
    good = w.add(_band_tick(63))
    w.close()
    assert good == eid + 1  # the skipped tick used no event ID
    c = sqlite3.connect(p)
    rows = c.execute("select ts, atp, oi from ticks order by id").fetchall()
    warnings = [r[0] for r in c.execute("select message from feed_events where event_type='FEED_WARNING'")]
    c.close()
    assert rows == [(62.0, 0.0, 0), (63.0, 100.0, 0)]
    assert len(warnings) == 2 and "skipped" in warnings[0] and "atp,oi" in warnings[1]


def test_merge_summary_accepts_rows_without_prices():
    base = dict.fromkeys(SUMMARY_FIELDS, 0)
    base.update(minute_ts=60, segment="CASH", symbol="X", high=None, low=None)
    row = tuple(base[k] for k in SUMMARY_FIELDS)
    merged = dict(zip(SUMMARY_FIELDS, data_server.merge_summary(row, row)))
    assert merged["low"] is None and merged["high"] is None
    priced = tuple(dict(base, low=99.5, high=101.0)[k] for k in SUMMARY_FIELDS)
    merged = dict(zip(SUMMARY_FIELDS, data_server.merge_summary(row, priced)))
    assert (merged["low"], merged["high"]) == (99.5, 101.0)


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


def test_finalized_sqlite_is_a_rollback_journal_file_that_opens_read_only(tmp_path):
    p = tmp_path / "kotak_full_2026-12-24.db"
    w = FullDepthWriter(p, "KOTAK")
    w.add(event(61, 100))
    w.close()
    m = finalize(p, export_parquet=True)
    header = p.read_bytes()[:20]
    assert (header[18], header[19]) == (1, 1)  # (2, 2) would mark the file as WAL
    conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    assert conn.execute("pragma journal_mode").fetchone()[0] == "delete"
    assert conn.execute("select count(*) from ticks").fetchone()[0] == 1
    conn.close()
    # a WAL file would need -shm next to it, which a read-only location cannot create
    assert not p.with_name(p.name + "-wal").exists() and not p.with_name(p.name + "-shm").exists()
    assert sha256(p) == m["sha256"]  # reading did not change the published file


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
    monkeypatch.setattr(data_server, "RECORDINGS_DIR_FD", os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY))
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


def test_binary_artifacts_are_not_gzip_reencoded(tmp_path, monkeypatch):
    monkeypatch.setattr(data_server, "API_TOKEN", "t" * 64)
    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    (snaps / f"{data_server.FILE_PREFIX}2026-12-24.snapshot.db").write_bytes(b"a" * 5000)
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", snaps)
    r = TestClient(data_server.app).get(
        "/v1/sessions/2026-12-24/snapshot",
        headers={"Authorization": "Bearer " + "t" * 64, "Accept-Encoding": "gzip"},
    )
    assert r.status_code == 200 and "content-encoding" not in r.headers
    assert r.headers["content-length"] == "5000"


def test_api_lists_sessions_and_eod_health_with_unreadable_files(tmp_path, monkeypatch):
    token = "t" * 64
    monkeypatch.setattr(data_server, "API_TOKEN", token)
    monkeypatch.setattr(data_server, "RECORDINGS_DIR", tmp_path)
    monkeypatch.setattr(data_server, "FILE_PREFIX", "kotak_full_")
    good = tmp_path / "kotak_full_2026-12-23.db"
    w = FullDepthWriter(good, "KOTAK", trade_date="2026-12-23")
    w.add(event(61, 100))
    w.close()
    (tmp_path / "kotak_full_2026-12-24.db").write_bytes(b"not sqlite" * 100)
    eod = tmp_path / "eod.db"
    eod.write_bytes(b"")  # created, never loaded: an empty database without tables
    monkeypatch.setattr(data_server, "EOD_DB_PATH", eod)
    client = TestClient(data_server.app)
    h = {"Authorization": "Bearer " + token}
    r = client.get("/v1/sessions", headers=h)
    assert r.status_code == 200
    by_date = {s["trade_date"]: s for s in r.json()["sessions"]}
    assert by_date["2026-12-23"]["tick_count"] == 1
    assert "unreadable" in by_date["2026-12-24"]["error"]
    r = client.get("/v1/eod/health", headers=h)
    assert r.status_code == 200 and r.json()["status"] == "empty"


def test_api_health_is_closed_not_stale_on_a_listed_holiday(tmp_path, monkeypatch):
    token = "t" * 64
    p = tmp_path / "kotak_full_2026-12-22.db"
    w = FullDepthWriter(p, "KOTAK", trade_date="2026-12-22")
    w.add(event(61, 100))  # last tick long ago
    w.close()
    monkeypatch.setattr(data_server, "API_TOKEN", token)
    monkeypatch.setattr(data_server, "RECORDINGS_DIR", tmp_path)
    monkeypatch.setattr(data_server, "FILE_PREFIX", "kotak_full_")
    monkeypatch.setattr(data_server, "HOLIDAYS_DIR", tmp_path)
    real_datetime = dt.datetime

    class Wednesday(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 23, 10, 0, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(data_server.dt, "datetime", Wednesday)
    client = TestClient(data_server.app)
    h = {"Authorization": "Bearer " + token}
    assert client.get("/v1/health", headers=h).json()["status"] == "stale"
    (tmp_path / "nse_holidays.txt").write_text("2026-12-23\n")
    assert client.get("/v1/health", headers=h).json()["status"] == "closed"


def test_snapshot_download_refuses_a_symlink(tmp_path, monkeypatch):
    token = "t" * 64
    monkeypatch.setattr(data_server, "API_TOKEN", token)
    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    target = tmp_path / "secret.db"
    target.write_bytes(b"x" * 100)
    (snaps / f"{data_server.FILE_PREFIX}2026-12-24.snapshot.db").symlink_to(target)
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", snaps)
    r = TestClient(data_server.app).get(
        "/v1/sessions/2026-12-24/snapshot", headers={"Authorization": "Bearer " + token}
    )
    assert r.status_code == 409


# --- Recorders (Kotak / Angel / OpenAlgo) ---


def test_broker_connect_attempts_are_bounded(monkeypatch):
    import angel_recorder
    import kotak_recorder

    for module in (kotak_recorder, angel_recorder):
        feed = module.LiveFeed.__new__(module.LiveFeed)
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
        monkeypatch.setattr(module, "BACKOFF_SEC", (0,))
        assert feed._connect_with_backoff() is False
        assert calls["count"] == 2


def test_reconnect_exhaustion_sets_fatal_and_marks_gap_at_last_tick():
    import kotak_recorder

    feed = kotak_recorder.LiveFeed.__new__(kotak_recorder.LiveFeed)
    feed.last_tick_ts = 123.0
    feed._connected_at = 100.0  # connected before the last tick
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


def test_recorder_queues_fail_loudly_when_capacity_is_exhausted():
    import kotak_recorder
    import openalgo

    broker = kotak_recorder.LiveFeed.__new__(kotak_recorder.LiveFeed)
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
    angel_recorder.LiveFeed._run_ws(ws)
    assert captured["sslopt"]["cert_reqs"] == ssl.CERT_REQUIRED and captured["sslopt"]["check_hostname"]


def test_login_guard_caps_refused_logins_across_restarts(tmp_path):
    from data_server import AuthRejected, LoginGuard

    env = tmp_path / ".env"
    env.write_text("X=1\n")
    state = tmp_path / "guard.json"
    LoginGuard(state, env, limit=2).rejected()
    guard = LoginGuard(state, env, limit=2)  # a restarted process sees the earlier refusal
    guard.check()
    guard.rejected()
    with pytest.raises(AuthRejected):
        LoginGuard(state, env, limit=2).check()
    # saving .env (fixed credentials) allows new attempts
    os.utime(env, ns=(env.stat().st_atime_ns, env.stat().st_mtime_ns + 1_000_000_000))
    LoginGuard(state, env, limit=2).check()
    # a successful login resets the count
    g = LoginGuard(state, env, limit=1)
    g.rejected()
    g.succeeded()
    g.check()
    # yesterday's refusals do not count today
    state.write_text(json.dumps({"date": "2000-01-01", "env_mtime_ns": env.stat().st_mtime_ns, "rejections": 9}))
    LoginGuard(state, env, limit=1).check()


def test_angel_refused_logins_stop_for_the_day_but_network_errors_do_not_count(tmp_path, monkeypatch):
    import angel_recorder

    for key in angel_recorder.KEYS:
        monkeypatch.setenv(key, "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP")
    monkeypatch.setattr(angel_recorder.config, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(angel_recorder.time, "sleep", lambda _s: None)
    calls = {"n": 0, "mode": "network"}

    class FakeSmartConnect:
        def __init__(self, api_key):
            calls["n"] += 1

        def generateSession(self, *_args):
            if calls["mode"] == "network":
                raise ConnectionError("offline")
            return {"status": False, "message": "Invalid totp", "errorcode": "AB1050", "data": None}

    monkeypatch.setattr(angel_recorder, "SmartConnect", FakeSmartConnect)
    with pytest.raises(RuntimeError, match="login failed"):
        angel_recorder.get_authenticated_client()  # two network failures are not refusals
    calls["mode"] = "refused"
    with pytest.raises(angel_recorder.AuthRejected):
        angel_recorder.get_authenticated_client()  # two refusals use up the day
    with pytest.raises(angel_recorder.AuthRejected):
        angel_recorder.get_authenticated_client()  # a restarted process does not try again
    assert calls["n"] == 4


def test_kotak_counts_only_server_refusals(tmp_path, monkeypatch):
    import kotak_recorder

    env = {
        "KOTAK_CONSUMER_KEY": "k",
        "KOTAK_MOBILE_NUMBER": "+911234567890",
        "KOTAK_UCC": "U",
        "KOTAK_MPIN": "123456",
        "KOTAK_TOTP_SECRET": "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(kotak_recorder.config, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(kotak_recorder.time, "sleep", lambda _s: None)
    replies = []

    class FakeNeo:
        def __init__(self, **_kwargs):
            pass

        def totp_login(self, **_kwargs):
            return replies.pop(0)

    monkeypatch.setattr(kotak_recorder, "NeoAPI", FakeNeo)
    replies[:] = [{"Error": "Unexpected response format. Expected JSON but received something else."}] * 2
    with pytest.raises(RuntimeError, match="login failed"):
        kotak_recorder.get_authenticated_client()  # a proxy error page says nothing about the MPIN
    replies[:] = [{"error": [{"code": "424", "message": "Invalid TOTP"}]}] * 2
    with pytest.raises(kotak_recorder.AuthRejected):
        kotak_recorder.get_authenticated_client()
    assert replies == []


def test_refused_session_refresh_stops_the_feed_without_more_logins(monkeypatch):
    import angel_recorder
    import kotak_recorder

    for module in (kotak_recorder, angel_recorder):
        feed = module.LiveFeed.__new__(module.LiveFeed)
        feed._stop = threading.Event()
        feed._close_ws = lambda: None
        feed.fatal_error = None
        opens = {"n": 0}

        def fail(*_args, **_kwargs):
            opens["n"] += 1
            raise RuntimeError("offline")

        def refused():
            raise module.AuthRejected("refused")

        feed._open = fail
        if module is kotak_recorder:
            feed._run = lambda value, timeout=180: value
        monkeypatch.setattr(module, "get_authenticated_client", refused)
        monkeypatch.setattr(module.config, "MAX_CONNECT_ATTEMPTS", 10)
        monkeypatch.setattr(module, "BACKOFF_SEC", (0,))
        assert feed._connect_with_backoff() is False
        assert opens["n"] == 2  # the refresh before the third attempt was refused: stop there
        assert feed.auth_rejected and feed._stop.is_set() and "refused" in feed.fatal_error


def test_disconnect_after_a_tickless_reconnect_starts_at_that_reconnect():
    import angel_recorder
    import kotak_recorder

    for module in (kotak_recorder, angel_recorder):
        feed = module.LiveFeed.__new__(module.LiveFeed)
        feed.last_tick_ts, feed._connected_at = 100.0, 250.0  # reconnected at 250, no tick since
        feed.tick_queue = queue.Queue()
        feed._stop = threading.Event()
        feed.fatal_error = None
        feed._close_ws = lambda: None
        feed._connect_with_backoff = lambda callback: False
        feed.reconnect()
        assert feed.tick_queue.get_nowait() == {"type": "DISCONNECT", "ts": 250.0}


def test_angel_late_open_of_a_replaced_socket_is_ignored():
    import angel_recorder

    feed = angel_recorder.LiveFeed.__new__(angel_recorder.LiveFeed)
    feed._opened = threading.Event()
    feed._connected_at = 0.0
    feed.token_to_info = {"nse_cm:1": {"token": "1", "segment": "CASH", "exch_seg": "nse_cm"}}
    seen = []
    feed._on_ready = lambda: seen.append("RECONNECT")
    feed._ws = object()  # the socket of the current attempt
    old = SimpleNamespace(subscribe=lambda *args: seen.append("subscribe"))
    feed._handle_open(old)
    assert seen == [] and not feed._opened.is_set()


def test_kotak_full_depth_open_gets_the_90_second_budget(monkeypatch):
    import kotak_recorder

    seen = []
    monkeypatch.setattr(kotak_recorder.LiveFeed, "_run", lambda self, coro, timeout=180: seen.append(timeout))
    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed._run("open")
    feed._run("close", timeout=10)
    assert seen == [90, 10]


def test_kotak_expiry_reads_both_epochs_after_2030():
    import kotak_recorder

    now = dt.datetime(2031, 1, 10, tzinfo=IST).timestamp()
    expiry = dt.datetime(2031, 1, 30, 15, 30, tzinfo=IST)
    unix = int(expiry.timestamp())
    nse = unix - kotak_recorder.FO_EPOCH_OFFSET
    assert nse > 1_600_000_000  # the old fixed cutoff would have read this as a 2021 date
    assert kotak_recorder._expiry({"lExpiryDate": str(nse)}, now) == expiry.date()
    assert kotak_recorder._expiry({"lExpiryDate": str(unix)}, now) == expiry.date()
    assert kotak_recorder._expiry({"lExpiryDate": "0"}, now) is None


def test_recorders_keep_the_nifty200_cache_when_a_download_is_truncated(tmp_path, monkeypatch):
    import angel_recorder
    import kotak_recorder

    header = "Company Name,Industry,Symbol,Series,ISIN Code\n"
    good = header + "".join(f"C{i},X,SYM{i},EQ,IN{i}\n" for i in range(200))
    short = header + "C1,X,SYM1,EQ,IN1\n"
    reply = SimpleNamespace(text=short, raise_for_status=lambda: None)
    for module in (kotak_recorder, angel_recorder):
        cache = tmp_path / f"{module.__name__}.csv"
        cache.write_text(good)
        os.utime(cache, (0, 0))  # older than 7 days: forces a refresh
        monkeypatch.setattr(module.requests, "get", lambda *args, **kwargs: reply)
        assert len(module.load_nifty200_symbols(str(cache))) == 200
        assert cache.read_text() == good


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

    monkeypatch.setattr(openalgo.requests, "get", lambda *a, **k: Html())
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


# --- EOD Loader And Holiday Lists ---


def _openalgo_recorder(monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    rec.stop = threading.Event()
    rec.authenticated = True
    rec.stale_disconnect_queued = False
    rec.ws = None
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    return openalgo, rec


def test_openalgo_malformed_values_never_hang_or_drop_the_tick(monkeypatch):
    openalgo, rec = _openalgo_recorder(monkeypatch)
    assert openalgo.epoch_seconds(float("inf")) is None  # used to loop forever on the socket thread
    assert openalgo.epoch_seconds("1e999") is None
    assert openalgo.epoch_seconds(float("nan")) is None
    assert openalgo.epoch_seconds(1_700_000_000_123) == 1_700_000_000.123
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    first = rec._market_event(msg({"ltp": 100.0, "volume": 10, "atp": 99.5}))
    second = rec._market_event(
        msg(
            {
                "ltp": "NaN",
                "volume": "12.5x",
                "atp": "bad",
                "timestamp": float("inf"),
                "depth": {
                    "buy": [{"price": 99.95, "quantity": "12.5", "orders": 1}],
                    "sell": [{"price": "oops", "quantity": 7, "orders": 2}],
                },
            }
        )
    )
    assert first is not None and second is not None
    assert (second["ltp"], second["cum_vol"], second["atp"]) == (100.0, 10, 99.5)  # carried forward
    assert second["best_bid"] == 99.95 and second["best_ask"] == 0.0
    assert second["_depth"]["exchange_ts"] is None and second["_depth"]["book_valid"] == 0


def test_openalgo_bad_packets_are_reported_at_most_20_times(monkeypatch):
    openalgo, rec = _openalgo_recorder(monkeypatch)

    def broken(_message):
        raise ValueError("bad packet")

    rec._market_event = broken
    payload = json.dumps({"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": {}})
    for _ in range(25):
        rec.on_message(None, payload)
    warnings = [rec.events.get_nowait() for _ in range(rec.events.qsize())]
    assert len(warnings) == 20 and all(w["type"] == "FEED_WARNING" for w in warnings)
    assert rec.bad_messages == 25


def test_openalgo_late_close_of_a_replaced_socket_is_ignored(monkeypatch):
    openalgo, rec = _openalgo_recorder(monkeypatch)
    old, current = object(), object()
    rec.ws = current
    rec.on_close(old, 1000, "late")
    assert rec.events.empty() and rec.authenticated
    rec.on_close(current, 1006, "dropped")
    assert rec.events.get_nowait()["type"] == "DISCONNECT"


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


# --- Upstox History (Offline, Mocked HTTP) ---


def _eod_reply(monkeypatch, body: bytes):
    class Response:
        status_code = 200
        content = body

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader.requests, "get", lambda *args, **kwargs: Response())
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)


def test_eod_fetch_rejects_inconsistent_ohlc_excess_delivery_and_bad_bytes(monkeypatch):
    header = "SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER\n"
    day = dt.date(2026, 1, 1)
    _eod_reply(monkeypatch, (header + "AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,500,50\n").encode())
    assert len(eod_loader.fetch(day)) == 1
    for row, message in (
        ("AAA,EQ,01-Jan-2026,10,9.5,9,10.5,1000,500,50", "inconsistent OHLC"),  # high below close
        ("AAA,EQ,01-Jan-2026,10,11,10.2,10.5,1000,500,50", "inconsistent OHLC"),  # low above open
        ("AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,1500,50", "delivery above traded volume"),
    ):
        _eod_reply(monkeypatch, (header + row + "\n").encode())
        with pytest.raises(ValueError, match=message):
            eod_loader.fetch(day)
    _eod_reply(monkeypatch, (header + "AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,500,50\n").encode() + b"\xff\n")
    with pytest.raises(ValueError, match="not valid UTF-8"):
        eod_loader.fetch(day)


def test_eod_newest_session_is_compared_with_the_previous_one(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class Evening(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 19, 0, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", Evening)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    conn = eod_loader.connect()
    eod_loader.save_session(conn, dt.date(2026, 12, 23), [(f"S{i}", "2026-12-23", 1, 1, 1, 1, 1, 1, 100) for i in range(100)])
    conn.close()
    seen = {}

    def fetch(day, minimum_rows=None):
        seen[day] = minimum_rows
        return []

    monkeypatch.setattr(eod_loader, "fetch", fetch)
    with pytest.raises(RuntimeError):
        eod_loader.sync(1)
    assert seen[dt.date(2026, 12, 24)] == 98  # 98% of the previous session, not MIN_EQ_ROWS


def _expiry_ms(day):
    """Return 15:30 IST on the given day in epoch milliseconds, the way Upstox sends expiries."""
    return int(
        dt.datetime.combine(day, dt.time(15, 30), dt.timezone(dt.timedelta(hours=5, minutes=30))).timestamp()
        * 1000
    )


def _uh_fixture(monkeypatch, tmp_path, fail_keys=(), rate_limited=None, extra=(), broken=None, holidays=()):
    """Patch upstox_history with fake downloads and HTTP; return the module and a call log.

    The fake serves 160 equities, NIFTY and any extra instruments. fail_keys get HTTP 400;
    rate_limited and broken are {"left": n} counters for HTTP 429 replies and truncated bodies.
    """
    import gzip as _gzip

    uh.STOP.clear()
    monkeypatch.setattr(uh, "sleep", lambda seconds: None)
    monkeypatch.setattr(uh.RateLimiter, "wait", lambda self: None)  # pacing has its own test
    monkeypatch.setattr(uh, "start_watchdog", lambda: None)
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

    def fake_http_get(url, timeout=30.0):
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
            day = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
        else:  # one candle on the last weekday of the requested range, like a real response's newest row
            day = dt.date.fromisoformat(url.rstrip("/").split("/")[-2])
            while day.weekday() >= 5:
                day -= dt.timedelta(days=1)
        stamp = (
            f"{day.isoformat()}T00:00:00+05:30" if "/days/" in url else f"{day.isoformat()}T15:29:00+05:30"
        )
        return json.dumps(
            {"status": "success", "data": {"candles": [[stamp, 1, 2, 0.5, 1.5, 100, 7]]}}
        ).encode()

    monkeypatch.setattr(uh, "download", fake_download)
    monkeypatch.setattr(uh, "http_get", fake_http_get)
    return uh, calls


def test_history_chunking_covers_ranges_without_gaps():
    months = list(uh.month_chunks(dt.date(2022, 1, 15), dt.date(2022, 3, 2)))
    assert [m[:2] for m in months] == [
        (dt.date(2022, 1, 15), dt.date(2022, 1, 31)),
        (dt.date(2022, 2, 1), dt.date(2022, 2, 28)),
        (dt.date(2022, 3, 1), dt.date(2022, 3, 2)),
    ]
    assert months[-1][2] == dt.date(2022, 3, 31)  # open chunk knows its natural end
    decades = list(uh.decade_chunks(dt.date(1990, 1, 1), dt.date(2026, 12, 25)))
    assert decades[0][:2] == (dt.date(1990, 1, 1), dt.date(1999, 12, 31)) and decades[-1][1] == dt.date(
        2026, 12, 25
    )
    assert all(b[0] == a[1] + dt.timedelta(days=1) for a, b in zip(decades, decades[1:]))


def test_history_calendar_settled_day():
    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    cal = uh.Calendar({dt.date(2026, 12, 25)})  # Friday holiday
    at = lambda *a: dt.datetime(*a, tzinfo=ist)
    assert cal.settled(at(2026, 12, 24, 15, 0)) == dt.date(2026, 12, 23)  # before close: previous session
    assert cal.settled(at(2026, 12, 24, 16, 0)) == dt.date(2026, 12, 24)  # after close
    assert cal.settled(at(2026, 12, 27, 10, 0)) == dt.date(2026, 12, 24)  # Sunday after a Friday holiday
    assert cal.settled(at(2026, 12, 29, 19, 0), cap=dt.date(2026, 12, 22)) == dt.date(2026, 12, 22)


def test_history_reused_token_creates_a_separate_contract(tmp_path):
    store = uh.Store(tmp_path / "h.db")
    old = {
        "instrument_key": "NSE_FO|777",
        "grp": "futures",
        "trading_symbol": "OLD",
        "expiry": _expiry_ms(dt.date(2026, 10, 27)),
    }
    new = dict(old, trading_symbol="NEW", expiry=_expiry_ms(dt.date(2026, 12, 29)))
    assert store.instrument_id(old) != store.instrument_id(new)


def test_history_gap_detection_reopens_missing_minutes(tmp_path):
    store = uh.Store(tmp_path / "h.db")
    iid = store.instrument_id({"instrument_key": "NSE_EQ|G", "grp": "equity", "trading_symbol": "G"})
    store.save(
        iid,
        "1d",
        dt.date(2023, 3, 1),
        dt.date(2023, 3, 31),
        [["2023-03-02T00:00:00+05:30", 1, 1, 1, 1, 10, 0], ["2023-03-01T00:00:00+05:30", 1, 1, 1, 1, 10, 0]],
        True,
    )
    store.save(
        iid,
        "1m",
        dt.date(2023, 3, 1),
        dt.date(2023, 3, 31),
        [["2023-03-01T09:15:00+05:30", 1, 1, 1, 1, 5, 0]],
        True,
    )
    assert store.reopen_gaps() == 1
    assert not store.up_to_date(iid, "1m", dt.date(2023, 3, 1), uh.last_close_ts())


def test_history_bad_instrument_is_skipped_and_rerun_is_free(tmp_path, monkeypatch):
    uh, calls = _uh_fixture(monkeypatch, tmp_path, fail_keys=("NSE_EQ|K001",))
    db = tmp_path / "h.db"
    assert (
        uh.main(["run", "--db", str(db), "--groups", "equity", "index", "--limit", "3", "--min-free-gb", "0"])
        == 0
    )
    c = sqlite3.connect(db)
    assert c.execute("select count(*) from instruments").fetchone()[0] == 4
    assert c.execute("select count(*) from errors").fetchone()[0] >= 1
    assert c.execute("select count(distinct instrument_id) from candles_1m").fetchone()[0] == 3
    c.close()
    first = calls["n"]
    uh.STOP.clear()
    assert (
        uh.main(["run", "--db", str(db), "--groups", "equity", "index", "--limit", "3", "--min-free-gb", "0"])
        == 0
    )
    # Only the failed instrument is retried; finished and already-topped-up chunks cost nothing.
    retried = [u for u in calls["urls"][first:] if _urlparse.quote("NSE_EQ|K001", safe="") not in u]
    assert retried == []


def test_history_retries_rate_limit_and_broken_responses(tmp_path, monkeypatch):
    uh, calls = _uh_fixture(monkeypatch, tmp_path, rate_limited={"left": 2}, broken={"left": 2})
    db = tmp_path / "h.db"
    assert uh.main(["run", "--db", str(db), "--groups", "index", "--min-free-gb", "0"]) == 0
    c = sqlite3.connect(db)
    assert c.execute("select count(*) from errors").fetchone()[0] == 0
    # one per 10-year request since 1990
    assert c.execute("select count(*) from candles_1d").fetchone()[0] == 4
    c.close()


def test_history_stop_request_exits_cleanly_and_keeps_data(tmp_path, monkeypatch):
    uh, calls = _uh_fixture(monkeypatch, tmp_path)
    real = uh.http_get

    def stop_after_some(url, timeout=30.0):
        if calls["n"] >= 5:
            uh.STOP.set()
        return real(url, timeout)

    monkeypatch.setattr(uh, "http_get", stop_after_some)
    db = tmp_path / "h.db"
    assert uh.main(["run", "--db", str(db), "--groups", "equity", "--limit", "5", "--min-free-gb", "0"]) == 0
    c = sqlite3.connect(db)
    assert c.execute("pragma integrity_check").fetchone()[0] == "ok"
    assert 0 < c.execute("select count(*) from progress").fetchone()[0] < 5 * 30
    c.close()
    uh.STOP.clear()


def test_history_skips_nights_without_a_new_session(tmp_path, monkeypatch):
    uh, calls = _uh_fixture(monkeypatch, tmp_path)
    db = tmp_path / "h.db"
    assert uh.main(["run", "--db", str(db), "--groups", "index", "--min-free-gb", "0"]) == 0
    made = calls["n"]
    uh.STOP.clear()
    assert uh.main(["run", "--db", str(db), "--groups", "index", "--min-free-gb", "0"]) == 0
    assert calls["n"] == made  # not even the instrument list


def test_history_stops_after_repeated_failures_and_on_low_disk(tmp_path, monkeypatch):
    uh, calls = _uh_fixture(monkeypatch, tmp_path, fail_keys=tuple(f"NSE_EQ|K{i:03d}" for i in range(160)))
    db = tmp_path / "h.db"
    assert uh.main(["run", "--db", str(db), "--groups", "equity", "--min-free-gb", "0"]) == uh.EXIT_FAILING
    uh.STOP.clear()
    made = calls["n"]
    assert uh.main(["run", "--db", str(tmp_path / "x.db"), "--min-free-gb", "1e9"]) == uh.EXIT_LOW_DISK
    assert calls["n"] == made  # no network before disk check


def test_history_derivatives_nearest_expiry_first_and_final_after_expiry(tmp_path, monkeypatch):
    today = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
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
    uh, calls = _uh_fixture(monkeypatch, tmp_path, extra=extra)
    universe = uh.load_universe(["idxopt", "futures"], None, tmp_path, None)
    assert [i["trading_symbol"] for i in universe] == ["EXPIRED", "SOON", "LATER"]  # across groups
    db = tmp_path / "h.db"
    assert uh.main(["run", "--db", str(db), "--groups", "futures", "--min-free-gb", "0"]) == 0
    c = sqlite3.connect(db)
    exp_id = c.execute("select id from instruments where trading_symbol='EXPIRED'").fetchone()[0]
    ends = [
        r[0]
        for r in c.execute(
            "select chunk_end from progress where instrument_id=? and interval='1m'", (exp_id,)
        )
    ]
    assert max(ends) == past.isoformat()  # never past expiry
    assert c.execute("select min(complete) from progress where instrument_id=?", (exp_id,)).fetchone()[0] == 1
    c.close()
    before = calls["n"]
    uh.STOP.clear()
    assert uh.main(["run", "--db", str(db), "--groups", "futures", "--min-free-gb", "0"]) == 0
    assert not any("/days/" in u for u in calls["urls"][before:])  # derivative daily fetched once


def test_history_month_end_is_final_in_one_request(tmp_path, monkeypatch):
    uh.STOP.clear()
    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    store, client = uh.Store(tmp_path / "h.db"), uh.Client()
    monkeypatch.setattr(uh.RateLimiter, "wait", lambda self: None)
    rows = {"days": []}
    monkeypatch.setattr(
        client,
        "candles",
        lambda key, unit, n, start, end: [
            [f"{d.isoformat()}T15:29:00+05:30", 1, 1, 1, 1, 1, 0] for d in rows["days"]
        ],
    )
    iid = store.instrument_id({"instrument_key": "NSE_EQ|M", "grp": "equity", "trading_symbol": "M"})
    cal = uh.Calendar()
    ctx = {
        "calendar": cal,
        "today": dt.date(2026, 11, 30),
        "expiry": None,
        "final_after": dt.datetime(2026, 11, 30, 15, 45, tzinfo=ist).timestamp(),
        "settled": dt.date(2026, 11, 30),
    }
    chunk = [(dt.date(2026, 11, 1), dt.date(2026, 11, 30), dt.date(2026, 11, 30))]
    rows["days"] = [dt.date(2026, 11, 27)]  # last session missing from the response
    uh.fetch_chunks(
        store,
        client,
        {"instrument_key": "NSE_EQ|M", "trading_symbol": "M"},
        iid,
        "1m",
        chunk,
        ctx,
        uh.Failures(),
    )
    assert store.conn.execute("select complete from progress").fetchone()[0] == 0  # not final by the clock
    store.conn.execute("update progress set fetched_at=0")
    store.conn.commit()
    rows["days"] = [dt.date(2026, 11, 27), dt.date(2026, 11, 30)]
    uh.fetch_chunks(
        store,
        client,
        {"instrument_key": "NSE_EQ|M", "trading_symbol": "M"},
        iid,
        "1m",
        chunk,
        ctx,
        uh.Failures(),
    )
    # final once the data shows it
    assert store.conn.execute("select complete from progress").fetchone()[0] == 1


def test_history_expiry_evening_uses_intraday(tmp_path, monkeypatch):
    uh.STOP.clear()
    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    expiry = dt.date(2026, 12, 29)
    store, client = uh.Store(tmp_path / "h.db"), uh.Client()
    monkeypatch.setattr(client, "candles", lambda *a: [["2026-12-28T15:29:00+05:30", 1, 1, 1, 1, 1, 9]])
    monkeypatch.setattr(
        client,
        "intraday",
        lambda key: [
            ["2026-12-29T15:29:00+05:30", 2, 2, 2, 2, 5, 9],
            ["2026-12-29T15:28:00+05:30", 2, 2, 2, 2, 5, 9],
        ],
    )
    iid = store.instrument_id(
        {"instrument_key": "NSE_FO|1", "grp": "idxopt", "trading_symbol": "X", "expiry": _expiry_ms(expiry)}
    )
    ctx = {
        "calendar": uh.Calendar(),
        "today": expiry,
        "expiry": expiry,
        "settled": expiry,
        "final_after": dt.datetime(2026, 12, 29, 15, 45, tzinfo=ist).timestamp(),
    }
    uh.fetch_chunks(
        store,
        client,
        {"instrument_key": "NSE_FO|1", "trading_symbol": "X"},
        iid,
        "1m",
        [(dt.date(2026, 12, 1), expiry, dt.date(2026, 12, 31))],
        ctx,
        uh.Failures(),
    )
    assert store.conn.execute("select complete, rows from progress").fetchone() == (1, 3)


def test_history_intraday_failure_keeps_historical_rows(tmp_path, monkeypatch):
    uh.STOP.clear()
    ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
    expiry = dt.date(2026, 12, 29)
    store, client = uh.Store(tmp_path / "h.db"), uh.Client()
    monkeypatch.setattr(client, "candles", lambda *a: [["2026-12-28T15:29:00+05:30", 1, 1, 1, 1, 1, 9]])
    monkeypatch.setattr(client, "intraday", lambda key: (_ for _ in ()).throw(RuntimeError("intraday down")))
    iid = store.instrument_id(
        {"instrument_key": "NSE_FO|2", "grp": "idxopt", "trading_symbol": "Y", "expiry": _expiry_ms(expiry)}
    )
    ctx = {
        "calendar": uh.Calendar(),
        "today": expiry,
        "expiry": expiry,
        "settled": expiry,
        "final_after": dt.datetime(2026, 12, 29, 15, 45, tzinfo=ist).timestamp(),
    }
    uh.fetch_chunks(
        store,
        client,
        {"instrument_key": "NSE_FO|2", "trading_symbol": "Y"},
        iid,
        "1m",
        [(dt.date(2026, 12, 1), expiry, dt.date(2026, 12, 31))],
        ctx,
        uh.Failures(),
    )
    assert store.conn.execute("select count(*) from candles_1m").fetchone()[0] == 1
    assert store.conn.execute("select complete from progress").fetchone()[0] == 0


def test_history_rate_limiter_and_watchdog_budget(monkeypatch):
    assert 8 * uh.MAX_SLEEP_SEC < uh.WATCHDOG_SEC  # retries alone can never trip the watchdog
    clock = {"t": 1000.0}
    monkeypatch.setattr(uh.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(uh, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter = uh.RateLimiter()
    stamps = []
    for _ in range(2500):
        limiter.wait()
        stamps.append(clock["t"])
    for span, cap in ((1.0, 50), (60.0, 500), (1800.0, 2000)):
        assert max(bisect.bisect_left(stamps, s + span) - i for i, s in enumerate(stamps)) <= cap
    assert max(b - a for a, b in zip(stamps, stamps[1:])) < 60  # no long pauses


def test_history_changed_response_format_gives_up_after_two_retries(monkeypatch):
    calls = {"n": 0}

    def fake_http_get(url, timeout=30.0):
        calls["n"] += 1
        return b'{"status":"success","data":{}}'  # no "candles": the format changed

    monkeypatch.setattr(uh, "http_get", fake_http_get)
    monkeypatch.setattr(uh, "sleep", lambda _s: None)
    client = uh.Client()
    client.limiter.wait = lambda: None
    with pytest.raises(RuntimeError, match="unexpected response format"):
        client.fetch("https://example.invalid/candles")
    assert calls["n"] == 3  # first try plus two retries, not all eight back-offs


def test_history_single_instance_lock(tmp_path):
    db = tmp_path / "h.db"
    held = uh.acquire_lock(db)
    with pytest.raises(SystemExit) as exc:
        uh.acquire_lock(db)
    assert exc.value.code == uh.EXIT_LOCKED
    held.close()
    uh.acquire_lock(db).close()


def test_history_install_refuses_symlink_ownership_change(tmp_path):
    target = tmp_path / "root-owned"
    target.write_text("x")
    link = tmp_path / "nifty200.csv"
    link.symlink_to(target)
    with pytest.raises(SystemExit, match="refusing"):
        uh.safe_chown(link, 65534, 65534)


def test_history_install_refuses_planted_db_symlink(tmp_path, monkeypatch):
    monkeypatch.setattr(uh.os, "geteuid", lambda: 0)
    monkeypatch.setattr(uh, "SYSTEMD_DIR", tmp_path / "units")
    monkeypatch.setattr(
        uh.subprocess, "run", lambda *a, **k: __import__("subprocess").CompletedProcess(a, 0, "", "")
    )
    victim = tmp_path / "etc"
    victim.mkdir()
    (victim / "shadow").write_text("secret")
    hist = tmp_path / "history"
    hist.mkdir()
    (hist / "market_history.db").symlink_to(victim / "shadow")
    user = pwd.getpwuid(65534).pw_name
    with pytest.raises(SystemExit, match="symlink"):
        uh.main(
            ["install", "--user", user, "--db", str(hist / "market_history.db"), "--python", sys.executable]
        )
    linked_dir = tmp_path / "linked"
    linked_dir.symlink_to(victim)
    with pytest.raises(SystemExit, match="symlink"):
        uh.main(["install", "--user", user, "--db", str(linked_dir / "h.db"), "--python", sys.executable])
    assert victim.stat().st_uid == os.getuid() and (victim / "shadow").stat().st_uid == os.getuid()


def test_history_install_refuses_hardlinked_file(tmp_path):
    victim = tmp_path / "victim"
    victim.write_text("x")
    os.link(victim, tmp_path / "market_history.db")
    with pytest.raises(SystemExit, match="hard links"):
        uh.safe_chown(tmp_path / "market_history.db", 65534, 65534)

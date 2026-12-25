"""Batched SQLite writer: every tick and its five-level book share one event ID."""
from __future__ import annotations

import datetime as dt
import os
import sqlite3
import time
from pathlib import Path

from .depth import flatten_depth
from .locking import SessionLock
from .schema import DEPTH_FIELDS, SCHEMA_SQL, SCHEMA_VERSION, SUMMARY_FIELDS, TICK_FIELDS
from .summary import MinuteAggregator, merge_summary

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def connect(path: str | Path, readonly: bool = False) -> sqlite3.Connection:
    path = str(path)
    if readonly:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


class FullDepthWriter:
    def __init__(self, db_path: str | Path, source: str, flush_size: int = 1000, flush_sec: float = 2.0):
        self.path = Path(db_path)
        self.source = source.upper()
        self.lock = SessionLock(self.path).acquire()
        # A same-day restart makes the old finalized artifact stale. Remove publication marker before appending.
        self.path.with_suffix(".manifest.json").unlink(missing_ok=True)
        try:
            self.conn = connect(self.path)
        except Exception:
            self.lock.close()
            raise
        self.conn.executescript(SCHEMA_SQL)
        meta_cols = {r[1] for r in self.conn.execute("PRAGMA table_info(session_meta)")}
        if "summary_count" not in meta_cols:
            self.conn.execute("ALTER TABLE session_meta ADD COLUMN summary_count INTEGER NOT NULL DEFAULT 0")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.next_id = int(self.conn.execute("SELECT COALESCE(MAX(id),0)+1 FROM ticks").fetchone()[0])
        self.flush_size, self.flush_sec = flush_size, flush_sec
        self.tick_buf: list[tuple] = []
        self.depth_buf: list[tuple] = []
        self.summary_buf: list[tuple] = []
        self.event_buf: list[tuple] = []
        self.summary = MinuteAggregator()
        self.last_flush = time.monotonic()
        self.ticks_written = self.depth_written = 0
        self._recover_recent_summaries()
        self.trade_date = dt.datetime.now(IST).date().isoformat()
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
        if r["depth_event_id"] is None:
            return None
        return {
            "receive_ts":r["ts"],"exchange_ts":r["exchange_ts"],"segment":r["segment"],"symbol":r["symbol"],
            "token":r["token"],"sequence_number":r["sequence_number"],"levels_received":r["levels_received"],
            "nonzero_bid_levels":r["nonzero_bid_levels"],"nonzero_ask_levels":r["nonzero_ask_levels"],
            "total_buy_qty":r["total_buy_qty"],"total_sell_qty":r["total_sell_qty"],"book_valid":r["book_valid"],
            "bids":[{"price":r[f"bid_price_{i}"],"qty":r[f"bid_qty_{i}"],"orders":r[f"bid_orders_{i}"]} for i in range(1,6)],
            "asks":[{"price":r[f"ask_price_{i}"],"qty":r[f"ask_qty_{i}"],"orders":r[f"ask_orders_{i}"]} for i in range(1,6)],
        }

    def _recover_recent_summaries(self):
        """After a hard crash, rebuild the last two minutes from committed raw rows before accepting new packets."""
        max_ts = self.conn.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
        if max_ts is None:
            return
        start = int(float(max_ts) // 60) * 60 - 60
        self.conn.execute("DELETE FROM depth_summary_1m WHERE minute_ts>=?", (start,))
        depth_cols = ",".join(f"d.{side}_{kind}_{i}" for side in ("bid","ask") for i in range(1,6) for kind in ("price","qty","orders"))
        base_q = "SELECT t.*,d.event_id AS depth_event_id,d.exchange_ts,d.token,d.sequence_number,d.levels_received," \
            "d.nonzero_bid_levels,d.nonzero_ask_levels,d.total_buy_qty,d.total_sell_qty,d.book_valid," + depth_cols + \
            " FROM ticks t JOIN (SELECT segment,symbol,MAX(id) AS id FROM ticks WHERE ts<? GROUP BY segment,symbol) x ON t.id=x.id " \
            "LEFT JOIN depth5 d ON d.event_id=t.id"
        q = "SELECT t.*,d.event_id AS depth_event_id,d.exchange_ts,d.token,d.sequence_number,d.levels_received," \
            "d.nonzero_bid_levels,d.nonzero_ask_levels,d.total_buy_qty,d.total_sell_qty,d.book_valid," + depth_cols + \
            " FROM ticks t LEFT JOIN depth5 d ON d.event_id=t.id WHERE t.ts>=? ORDER BY t.id"
        disconnects = [float(r[0]) for r in self.conn.execute(
            "SELECT ts FROM feed_events WHERE event_type='DISCONNECT' AND ts>=? ORDER BY ts", (start,))]
        last_disconnect_before = self.conn.execute(
            "SELECT MAX(ts) FROM feed_events WHERE event_type='DISCONNECT' AND ts<?", (start,)
        ).fetchone()[0]
        depth_q = "SELECT d.event_id AS depth_event_id,d.receive_ts AS ts,d.exchange_ts,d.segment,d.symbol,d.token," \
            "d.sequence_number,d.levels_received,d.nonzero_bid_levels,d.nonzero_ask_levels,d.total_buy_qty,d.total_sell_qty," \
            "d.book_valid," + depth_cols + " FROM depth5 d JOIN " \
            "(SELECT segment,symbol,MAX(event_id) AS event_id FROM depth5 WHERE receive_ts<? GROUP BY segment,symbol) x " \
            "ON d.event_id=x.event_id"
        prior_depth = {(r["segment"], r["symbol"]): self._depth_from_row(r) for r in self.conn.execute(depth_q, (start,))}
        for r in self.conn.execute(base_q, (start,)):
            depth = prior_depth.get((r["segment"], r["symbol"]))
            depth_ts = depth.get("receive_ts") if depth else None
            stale = depth_ts is not None and last_disconnect_before is not None and float(last_disconnect_before) >= float(depth_ts)
            self.summary.seed(r["segment"], r["symbol"], r["cum_vol"], 0 if stale else r["best_bid"],
                              0 if stale else r["best_ask"], None if stale else depth)
        di = 0
        for r in self.conn.execute(q, (start,)):
            while di < len(disconnects) and disconnects[di] <= r["ts"]:
                self.summary_buf.extend(self.summary.pause(disconnects[di])); di += 1
            event = {"type":"TICK","ts":r["ts"],"segment":r["segment"],"symbol":r["symbol"],"ltp":r["ltp"],
                     "cum_vol":r["cum_vol"],"atp":r["atp"],"best_bid":r["best_bid"],"best_ask":r["best_ask"],
                     "oi":r["oi"],"prev_close":r["prev_close"],"day_high":r["day_high"],"day_low":r["day_low"]}
            depth = self._depth_from_row(r)
            if depth is not None:
                event["_depth"] = depth
            self.summary_buf.extend(self.summary.add(r["id"], event))
        while di < len(disconnects):
            self.summary_buf.extend(self.summary.pause(disconnects[di])); di += 1
        self.flush()
        self.conn.commit()

    def add(self, event: dict) -> int | None:
        typ = event.get("type")
        if typ != "TICK":
            if typ == "DISCONNECT":
                self.summary_buf.extend(self.summary.pause(float(event.get("ts") or time.time())))
            self.add_feed_event(typ or "UNKNOWN", event.get("ts", time.time()), event.get("gap_sec"), event.get("message"))
            return None
        eid = self.next_id
        self.next_id += 1
        row = (
            eid, float(event["ts"]), event["segment"], event["symbol"], float(event["ltp"]),
            int(event.get("cum_vol") or 0), float(event.get("atp") or 0), float(event.get("best_bid") or 0),
            float(event.get("best_ask") or 0), int(event.get("oi") or 0), float(event.get("prev_close") or 0),
            float(event.get("day_high") or 0), float(event.get("day_low") or 0),
        )
        self.tick_buf.append(row)
        if event.get("_depth") is not None:
            self.depth_buf.append(flatten_depth(eid, event["_depth"]))
        self.summary_buf.extend(self.summary.add(eid, event))
        if len(self.tick_buf) >= self.flush_size or time.monotonic() - self.last_flush >= self.flush_sec:
            self.flush()
        return eid

    def add_feed_event(self, event_type: str, ts: float | None = None, gap_sec=None, message=None):
        self.event_buf.append((float(ts or time.time()), str(event_type), gap_sec, message))
        if len(self.event_buf) >= 50:
            self.flush()

    def flush(self):
        self.last_flush = time.monotonic()
        if not (self.tick_buf or self.depth_buf or self.summary_buf or self.event_buf):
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
                self.conn.executemany("INSERT INTO feed_events(ts,event_type,gap_sec,message) VALUES(?,?,?,?)", self.event_buf)
        self.ticks_written += len(self.tick_buf)
        self.depth_written += len(self.depth_buf)
        self.tick_buf.clear(); self.depth_buf.clear(); self.summary_buf.clear(); self.event_buf.clear()

    def close(self):
        try:
            self.summary_buf.extend(self.summary.flush(time.time()))
            self.flush()
            tick_count = self.conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
            depth_count = self.conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
            summary_count = self.conn.execute("SELECT COUNT(*) FROM depth_summary_1m").fetchone()[0]
            cash = self.conn.execute("SELECT COUNT(DISTINCT symbol) FROM ticks WHERE segment='CASH'").fetchone()[0]
            fut = self.conn.execute("SELECT COUNT(DISTINCT symbol) FROM ticks WHERE segment='FUT'").fetchone()[0]
            eligible = self.conn.execute("SELECT COUNT(*) FROM ticks WHERE segment IN ('CASH','FUT')").fetchone()[0]
            coverage = depth_count * 100.0 / max(1, eligible)
            self.conn.execute(
                "UPDATE session_meta SET ended_ts=?,tick_count=?,depth_count=?,summary_count=?,cash_symbols=?,fut_symbols=?,depth_coverage_pct=? WHERE trade_date=?",
                (time.time(), tick_count, depth_count, summary_count, cash, fut, round(coverage, 3), self.trade_date),
            )
            self.conn.commit()
        finally:
            self.conn.close()
            self.lock.close()

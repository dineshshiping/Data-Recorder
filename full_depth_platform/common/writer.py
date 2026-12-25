"""Batched SQLite writer: every tick and its five-level book share one event ID."""
from __future__ import annotations

import datetime as dt
import os
import sqlite3
import time
from pathlib import Path

from .depth import flatten_depth
from .locking import SessionLock
from .schema import DEPTH_FIELDS, SCHEMA_SQL, SCHEMA_VERSION, TICK_FIELDS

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
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.next_id = int(self.conn.execute("SELECT COALESCE(MAX(id),0)+1 FROM ticks").fetchone()[0])
        self.flush_size, self.flush_sec = flush_size, flush_sec
        self.tick_buf: list[tuple] = []
        self.depth_buf: list[tuple] = []
        self.event_buf: list[tuple] = []
        self.last_flush = time.monotonic()
        self.ticks_written = self.depth_written = 0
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

    def add(self, event: dict) -> int | None:
        typ = event.get("type")
        if typ != "TICK":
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
        if len(self.tick_buf) >= self.flush_size or time.monotonic() - self.last_flush >= self.flush_sec:
            self.flush()
        return eid

    def add_feed_event(self, event_type: str, ts: float | None = None, gap_sec=None, message=None):
        self.event_buf.append((float(ts or time.time()), str(event_type), gap_sec, message))
        if len(self.event_buf) >= 50:
            self.flush()

    def flush(self):
        self.last_flush = time.monotonic()
        if not (self.tick_buf or self.depth_buf or self.event_buf):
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
            if self.event_buf:
                self.conn.executemany("INSERT INTO feed_events(ts,event_type,gap_sec,message) VALUES(?,?,?,?)", self.event_buf)
        self.ticks_written += len(self.tick_buf)
        self.depth_written += len(self.depth_buf)
        self.tick_buf.clear(); self.depth_buf.clear(); self.event_buf.clear()

    def close(self):
        try:
            self.flush()
            tick_count = self.conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
            depth_count = self.conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
            cash = self.conn.execute("SELECT COUNT(DISTINCT symbol) FROM ticks WHERE segment='CASH'").fetchone()[0]
            fut = self.conn.execute("SELECT COUNT(DISTINCT symbol) FROM ticks WHERE segment='FUT'").fetchone()[0]
            eligible = self.conn.execute("SELECT COUNT(*) FROM ticks WHERE segment IN ('CASH','FUT')").fetchone()[0]
            coverage = depth_count * 100.0 / max(1, eligible)
            self.conn.execute(
                "UPDATE session_meta SET ended_ts=?,tick_count=?,depth_count=?,cash_symbols=?,fut_symbols=?,depth_coverage_pct=? WHERE trade_date=?",
                (time.time(), tick_count, depth_count, cash, fut, round(coverage, 3), self.trade_date),
            )
            self.conn.commit()
        finally:
            self.conn.close()
            self.lock.close()

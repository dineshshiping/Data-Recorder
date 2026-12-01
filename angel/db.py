import datetime as dt
import json
import os
import sqlite3
import time

import config

TICK_FIELDS = (
    "ts", "segment", "symbol", "ltp", "cum_vol", "atp",
    "best_bid", "best_ask", "oi", "prev_close", "day_high", "day_low",
)
EOD_COLS = ("symbol", "trade_date", "open", "high", "low", "close", "tot_vol", "deliv_qty", "deliv_pct")
ALERT_COLS = (
    "ts", "trade_date", "symbol", "direction", "pattern_type", "score",
    "entry_low", "entry_high", "stop_loss", "risk_pct", "target_1", "target_2",
    "rvol_5m", "clv_pct", "oi_regime", "eod_tag", "data_mode",
    "score_breakdown_json", "raw_alert_json",
)


def _connect(db_path):
    parent = os.path.dirname(db_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_core_db(db_path):
    conn = _connect(db_path)
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS eod_bhavcopy(
            symbol TEXT, trade_date TEXT, open REAL, high REAL, low REAL,
            close REAL, tot_vol INTEGER, deliv_qty INTEGER, deliv_pct REAL,
            PRIMARY KEY(symbol, trade_date)
        );
        CREATE INDEX IF NOT EXISTS idx_eod_date ON eod_bhavcopy(trade_date);
        CREATE TABLE IF NOT EXISTS scrip_master(
            trade_date TEXT, token TEXT, segment TEXT, symbol TEXT, expiry TEXT,
            PRIMARY KEY(trade_date, segment, token)
        );
        CREATE TABLE IF NOT EXISTS alerts_journal(
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, trade_date TEXT,
            symbol TEXT, direction TEXT, pattern_type TEXT, score REAL,
            entry_low REAL, entry_high REAL, stop_loss REAL, risk_pct REAL,
            target_1 REAL, target_2 REAL, rvol_5m REAL, clv_pct REAL,
            oi_regime TEXT, eod_tag TEXT, data_mode TEXT,
            score_breakdown_json TEXT, raw_alert_json TEXT
        );
    """)
    conn.commit()
    return conn


def save_eod_rows(conn, rows):
    if not rows:
        return 0
    with conn:
        conn.executemany(
            f"INSERT OR REPLACE INTO eod_bhavcopy VALUES ({','.join('?' * len(EOD_COLS))})",
            rows,
        )
    return len(rows)


def get_eod_history(conn, symbols, days=20):
    out = {s: [] for s in symbols}
    if not symbols:
        return out
    dates = [
        r[0] for r in conn.execute(
            "SELECT DISTINCT trade_date FROM eod_bhavcopy ORDER BY trade_date DESC LIMIT ?",
            (days,),
        )
    ]
    if not dates:
        return out
    sql = (
        f"SELECT * FROM eod_bhavcopy WHERE trade_date >= ? "
        f"AND symbol IN ({','.join('?' * len(symbols))}) ORDER BY symbol, trade_date DESC"
    )
    for r in conn.execute(sql, [dates[-1], *symbols]):
        out[r["symbol"]].append(dict(r))
    return out


def save_scrip_cache(conn, trade_date, rows):
    with conn:  # rows: (token, segment, symbol, expiry)
        conn.execute("DELETE FROM scrip_master WHERE trade_date = ?", (trade_date,))
        conn.executemany(
            "INSERT OR REPLACE INTO scrip_master VALUES (?,?,?,?,?)",
            [(trade_date, *r) for r in rows],
        )


def load_scrip_cache(conn, trade_date):
    cur = conn.execute(
        "SELECT token, segment, symbol, expiry FROM scrip_master WHERE trade_date = ?",
        (trade_date,),
    )
    return [dict(r) for r in cur]


def log_alert(conn, alert):
    vals = dict(alert)
    vals.setdefault("ts", time.time())
    if not vals.get("trade_date"):
        vals["trade_date"] = dt.datetime.fromtimestamp(vals["ts"], config.IST).date().isoformat()
    if vals.get("score_breakdown_json") is None:
        vals["score_breakdown_json"] = alert.get("score_breakdown")
    for k in ("score_breakdown_json", "raw_alert_json"):
        if vals.get(k) is not None and not isinstance(vals[k], str):
            vals[k] = json.dumps(vals[k], default=str)
    if vals.get("raw_alert_json") is None:
        vals["raw_alert_json"] = json.dumps(alert, default=str)
    with conn:
        conn.execute(
            f"INSERT INTO alerts_journal ({','.join(ALERT_COLS)}) VALUES ({','.join('?' * len(ALERT_COLS))})",
            [vals.get(c) for c in ALERT_COLS],
        )


class TickDBWriter:
    def __init__(self, db_path, flush_size=500, flush_sec=5.0):
        self.conn = _connect(db_path)
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS ticks(
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, segment TEXT,
                symbol TEXT, ltp REAL, cum_vol INTEGER, atp REAL,
                best_bid REAL, best_ask REAL, oi INTEGER,
                prev_close REAL, day_high REAL, day_low REAL
            );
            CREATE INDEX IF NOT EXISTS idx_ticks_ts ON ticks(ts);
            CREATE INDEX IF NOT EXISTS idx_ticks_sym_ts ON ticks(symbol, ts);
        """)
        self.flush_size = flush_size
        self.flush_sec = flush_sec
        self.buf = []
        self.last_flush = time.monotonic()
        self.total = 0

    def add(self, tick):
        if tick.get("type") != "TICK":
            return
        self.buf.append(tuple(tick[f] for f in TICK_FIELDS))
        if len(self.buf) >= self.flush_size or (time.monotonic() - self.last_flush) >= self.flush_sec:
            self.flush()

    def flush(self):
        self.last_flush = time.monotonic()
        if not self.buf:
            return
        with self.conn:
            self.conn.executemany(
                f"INSERT INTO ticks ({','.join(TICK_FIELDS)}) VALUES ({','.join('?' * len(TICK_FIELDS))})",
                self.buf,
            )
        self.total += len(self.buf)
        self.buf = []

    def close(self):
        try:
            self.flush()
        finally:
            self.conn.close()


def iter_ticks(db_path, start_ts=None, end_ts=None, symbols=None):
    if not os.path.exists(db_path):
        raise FileNotFoundError(db_path)
    conn = _connect(db_path)
    try:
        conds = []
        if start_ts is not None:
            conds.append(("ts >= ?", [start_ts]))
        if end_ts is not None:
            conds.append(("ts <= ?", [end_ts]))
        if symbols:
            conds.append((f"symbol IN ({','.join('?' * len(symbols))})", list(symbols)))
        sql = f"SELECT {','.join(TICK_FIELDS)} FROM ticks"
        if conds:
            sql += " WHERE " + " AND ".join(c for c, _ in conds)
        sql += " ORDER BY ts ASC, id ASC"
        params = [p for _, ps in conds for p in ps]
        for r in conn.execute(sql, params):
            yield {"type": "TICK", **dict(r)}
    finally:
        conn.close()

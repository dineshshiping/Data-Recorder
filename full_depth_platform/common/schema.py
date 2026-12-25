"""SQLite schema shared by Kotak and Angel full-depth recorders."""
from __future__ import annotations

TICK_FIELDS = (
    "id", "ts", "segment", "symbol", "ltp", "cum_vol", "atp",
    "best_bid", "best_ask", "oi", "prev_close", "day_high", "day_low",
)

DEPTH_META_FIELDS = (
    "event_id", "receive_ts", "exchange_ts", "segment", "symbol", "token",
    "sequence_number", "levels_received", "nonzero_bid_levels", "nonzero_ask_levels",
    "total_buy_qty", "total_sell_qty", "book_valid",
)

DEPTH_LEVEL_FIELDS = tuple(
    f"{side}_{kind}_{level}"
    for side in ("bid", "ask")
    for level in range(1, 6)
    for kind in ("price", "qty", "orders")
)
DEPTH_FIELDS = DEPTH_META_FIELDS + DEPTH_LEVEL_FIELDS

SUMMARY_FIELDS = (
    "minute_ts", "segment", "symbol", "first_event_id", "last_event_id", "packet_count",
    "depth_packet_count", "invalid_book_count", "observed_seconds", "open", "high", "low", "close",
    "volume_start", "volume_end", "volume_delta", "interval_vwap", "atp_close",
    "spread_bps_time_avg", "spread_bps_packet_p90", "spread_bps_max",
    "bid_value_top5_time_avg", "ask_value_top5_time_avg", "book_imbalance_time_avg", "book_imbalance_close",
    "bid_avg_order_size_time_avg", "ask_avg_order_size_time_avg", "bid_update_count", "ask_update_count",
    "bid_cancel_candidate_count", "ask_cancel_candidate_count", "estimated_buy_aggressor_volume", "estimated_sell_aggressor_volume",
    "bid_refill_candidate_count", "ask_refill_candidate_count", "liquidity_collapse_count", "missing_data_flag",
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
    day_low REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ticks_ts ON ticks(ts);
CREATE INDEX IF NOT EXISTS idx_ticks_sym_ts ON ticks(symbol, ts);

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

SCHEMA_VERSION = 1

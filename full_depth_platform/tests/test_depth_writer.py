import sqlite3
from types import SimpleNamespace

from full_depth_platform.common.depth import make_depth, normalize_levels, validate_book
from full_depth_platform.common.writer import FullDepthWriter


def test_depth_normalization_dict_and_object():
    bids = [SimpleNamespace(price=100 - i * .05, quantity=10 + i, orders=2 + i) for i in range(5)]
    asks = [{"price": 100.05 + i * .05, "quantity": 20 + i, "no of orders": 3 + i} for i in range(5)]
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
    d = make_depth(receive_ts=1, exchange_ts=None, segment="CASH", symbol="X", token="1",
                   sequence_number=1, bids=b, asks=a, total_buy_qty=-1, total_sell_qty=10)
    assert d["book_valid"] == 0


def test_tick_and_depth_share_event_id(tmp_path):
    path = tmp_path / "angel_full_2026-12-25.db"
    w = FullDepthWriter(path, "ANGEL", flush_size=2)
    d = make_depth(
        receive_ts=1000.0, exchange_ts=999.5, segment="CASH", symbol="SBIN", token="3045",
        sequence_number=77,
        bids=[{"price": 1092 - i * .05, "quantity": 100 + i, "no of orders": i + 1} for i in range(5)],
        asks=[{"price": 1092.05 + i * .05, "quantity": 200 + i, "no of orders": i + 2} for i in range(5)],
        total_buy_qty=10000, total_sell_qty=12000,
    )
    eid = w.add({"type": "TICK", "ts": 1000, "segment": "CASH", "symbol": "SBIN", "ltp": 1092,
                 "cum_vol": 50, "atp": 1090, "best_bid": 1092, "best_ask": 1092.05, "oi": 0,
                 "prev_close": 1080, "day_high": 1100, "day_low": 1070, "_depth": d})
    w.add({"type": "DISCONNECT", "ts": 1001, "gap_sec": 16.2})
    w.close()
    c = sqlite3.connect(path)
    assert c.execute("select count(*) from ticks").fetchone()[0] == 1
    row = c.execute("select event_id,bid_price_1,bid_qty_1,bid_orders_1,ask_price_5,book_valid from depth5").fetchone()
    assert row == (eid, 1092.0, 100, 1, 1092.25, 1)
    assert c.execute("select count(*) from depth_summary_1m").fetchone()[0] == 1
    summary = c.execute("select packet_count,depth_packet_count,open,close,bid_value_top5_time_avg from depth_summary_1m").fetchone()
    assert summary[0:4] == (1, 1, 1092.0, 1092.0)
    assert summary[4] > 0
    assert c.execute("select event_type from feed_events").fetchone()[0] == "DISCONNECT"
    meta = c.execute("select source,tick_count,depth_count from session_meta").fetchone()
    assert meta == ("ANGEL", 1, 1)

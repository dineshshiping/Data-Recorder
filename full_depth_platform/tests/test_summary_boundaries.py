import sqlite3

import pytest

from full_depth_platform.common.depth import make_depth
from full_depth_platform.common.writer import FullDepthWriter


def event(ts, cum, ask=100.1, valid=True):
    d = make_depth(receive_ts=ts, exchange_ts=ts, segment="CASH", symbol="X", token="1", sequence_number=int(ts*10),
                   bids=[{"price":100,"quantity":100,"orders":2}], asks=[{"price":ask,"quantity":100,"orders":2}])
    if not valid: d["book_valid"] = 0
    return {"type":"TICK","ts":ts,"segment":"CASH","symbol":"X","ltp":100.1,"cum_vol":cum,"atp":100,
            "best_bid":100,"best_ask":ask,"oi":0,"prev_close":99,"day_high":101,"day_low":98,"_depth":d}


def test_disconnect_and_restart_merge_same_minute_and_keep_volume_baseline(tmp_path):
    p = tmp_path / "x.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(61, 100)); w.add({"type":"DISCONNECT","ts":65}); w.add(event(70, 120)); w.flush()
    # Simulate SIGKILL/power loss: raw rows committed, active minute summary never flushed.
    w.conn.close(); w.lock.close()
    assert sqlite3.connect(p).execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    # Restart rebuilds the last two minutes from raw ticks + depth + feed_events, then continues the same minute.
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(75, 130)); w.close()
    c = sqlite3.connect(p)
    row = c.execute("select first_event_id,last_event_id,packet_count,volume_delta,spread_bps_packet_p90,missing_data_flag from depth_summary_1m").fetchone()
    assert row[0:4] == (1, 3, 3, 30)
    assert row[4] == pytest.approx(9.995002498750056)
    assert row[5] == 0
    c.close()


def test_invalid_depth_not_in_time_weighted_book(tmp_path):
    p = tmp_path / "y.db"; w = FullDepthWriter(p, "ANGEL", flush_size=99)
    w.add(event(61, 100)); w.add(event(70, 110, valid=False)); w.add(event(120, 120)); w.close()
    c = sqlite3.connect(p)
    observed, invalid = c.execute("select observed_seconds,invalid_book_count from depth_summary_1m order by minute_ts limit 1").fetchone()
    assert observed == 9 and invalid == 1  # valid quote only from second 61 through second 70
    c.close()

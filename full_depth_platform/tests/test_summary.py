import pytest

from full_depth_platform.common.depth import make_depth
from full_depth_platform.common.schema import SUMMARY_FIELDS
from full_depth_platform.common.summary import MinuteAggregator, book_metrics


def ev(ts, ltp, cum, ask):
    d = make_depth(receive_ts=ts, exchange_ts=ts, segment="CASH", symbol="X", token="1", sequence_number=int(ts),
                   bids=[{"price":100,"quantity":100,"orders":2}], asks=[{"price":ask,"quantity":100,"orders":2}])
    return {"type":"TICK","ts":ts,"segment":"CASH","symbol":"X","ltp":ltp,"cum_vol":cum,"atp":100,
            "best_bid":100,"best_ask":ask,"oi":0,"prev_close":99,"day_high":101,"day_low":98,"_depth":d}


def test_time_weighted_spread_and_estimated_aggressor():
    a = MinuteAggregator()
    assert a.add(1, ev(60, 100, 100, 100.1)) == []
    assert a.add(2, ev(70, 100.1, 110, 100.2)) == []
    rows = a.add(3, ev(120, 100.2, 120, 100.3))
    assert len(rows) == 1
    x = dict(zip(SUMMARY_FIELDS, rows[0]))
    s1 = book_metrics(ev(60,100,100,100.1)["_depth"])["spread"]
    s2 = book_metrics(ev(70,100.1,110,100.2)["_depth"])["spread"]
    assert x["observed_seconds"] == 60
    assert x["spread_bps_time_avg"] == pytest.approx((s1*10+s2*50)/60)
    assert x["estimated_buy_aggressor_volume"] == 10
    assert x["packet_count"] == x["depth_packet_count"] == 2
    assert x["missing_data_flag"] == 0

import sqlite3

from full_depth_platform.tests.test_summary_boundaries import event
from full_depth_platform.common.writer import FullDepthWriter


def test_restart_uses_latest_prior_depth_even_if_latest_tick_has_no_depth(tmp_path):
    p = tmp_path / "r.db"; w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(50, 100, ask=100.1))
    no_depth = event(55, 105, ask=100.1); no_depth.pop("_depth")
    w.add(no_depth)
    w.add(event(130, 120, ask=100.2)); w.flush()
    w.conn.close(); w.lock.close()  # hard crash before summary close
    w = FullDepthWriter(p, "ANGEL", flush_size=1); w.close()
    c = sqlite3.connect(p)
    row = c.execute("select ask_update_count,ask_refill_candidate_count from depth_summary_1m where minute_ts=120").fetchone()
    assert row == (1, 0)
    c.close()


def test_disconnect_before_recovery_window_invalidates_prior_depth(tmp_path):
    p = tmp_path / "d.db"; w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(50, 100, ask=100.1)); w.add({"type":"DISCONNECT","ts":58}); w.add(event(130, 120, ask=100.2)); w.flush()
    w.conn.close(); w.lock.close()
    w = FullDepthWriter(p, "ANGEL", flush_size=1); w.close()
    c = sqlite3.connect(p)
    assert c.execute("select ask_update_count from depth_summary_1m where minute_ts=120").fetchone()[0] == 0
    c.close()

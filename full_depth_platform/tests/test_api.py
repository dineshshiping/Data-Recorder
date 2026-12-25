import datetime as dt
import importlib
import os

from fastapi.testclient import TestClient

from full_depth_platform.common.depth import make_depth
from full_depth_platform.common.writer import FullDepthWriter

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def test_api_auth_paging_and_snapshot(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=10)
    for n in range(3):
        d = make_depth(receive_ts=1000+n, exchange_ts=None, segment="CASH", symbol="SBIN", token="3045",
                       sequence_number=n, bids=[{"price":100,"quantity":10,"orders":1}],
                       asks=[{"price":100.05,"quantity":20,"orders":2}])
        w.add({"type":"TICK","ts":1000+n,"segment":"CASH","symbol":"SBIN","ltp":100+n,"cum_vol":n,
               "atp":100,"best_bid":100,"best_ask":100.05,"oi":0,"prev_close":99,"day_high":102,
               "day_low":98,"_depth":d})
    w.close()
    token = "x" * 64
    monkeypatch.setenv("DATA_SOURCE", "kotak")
    monkeypatch.setenv("RECORDINGS_DIR", str(tmp_path))
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    monkeypatch.setenv("FILE_PREFIX", "kotak_full_")
    monkeypatch.setenv("DATA_API_TOKEN", token)
    import full_depth_platform.common.api as api
    importlib.reload(api)
    c = TestClient(api.app)
    assert c.get("/v1/health").status_code == 401
    h = {"Authorization": f"Bearer {token}"}
    assert c.get("/v1/health", headers=h).json()["tick_count"] == 3
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409  # no atomic manifest yet
    p.with_suffix(".manifest.json").write_text('{"finalized": true, "trade_date": "' + day + '"}')
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409  # stale manifest cannot override DB finalized=0
    p.with_suffix(".manifest.json").unlink()
    x = c.get(f"/v1/ticks?date={day}&limit=2", headers=h).json()
    assert x["count"] == 2 and x["next_after"] == 2
    y = c.get(f"/v1/depth?date={day}&after_event_id=2", headers=h).json()
    assert y["count"] == 1 and y["rows"][0]["sequence_number"] == 2
    z = c.post(f"/v1/sessions/{day}/snapshot", headers=h)
    assert z.status_code == 200 and len(z.json()["sha256"]) == 64
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 200

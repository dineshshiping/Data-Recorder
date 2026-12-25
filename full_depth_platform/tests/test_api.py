import datetime as dt
import importlib
import json
import os
import sqlite3

from fastapi.testclient import TestClient

from full_depth_platform.common.depth import make_depth
from full_depth_platform.common.finalize import finalize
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
    d = make_depth(receive_ts=1001, exchange_ts=1001, segment="FUT", symbol="SBIN", token="F1", sequence_number=99,
                   bids=[{"price":101,"quantity":5,"orders":1}], asks=[{"price":101.05,"quantity":8,"orders":1}])
    w.add({"type":"TICK","ts":1001,"segment":"FUT","symbol":"SBIN","ltp":101,"cum_vol":1,"atp":101,
           "best_bid":101,"best_ask":101.05,"oi":1000,"prev_close":100,"day_high":102,"day_low":100,"_depth":d})
    w.close()
    token = "x" * 64
    eod_db = tmp_path / "eod.db"
    ec = sqlite3.connect(eod_db)
    ec.execute("create table eod_bhavcopy(symbol text,trade_date text,open real,high real,low real,close real,tot_vol integer,deliv_qty integer,deliv_pct real,primary key(symbol,trade_date))")
    ec.execute("insert into eod_bhavcopy values('SBIN','2026-12-24',100,110,99,108,1000,500,50)"); ec.commit(); ec.close()
    monkeypatch.setenv("DATA_SOURCE", "kotak")
    monkeypatch.setenv("RECORDINGS_DIR", str(tmp_path))
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    monkeypatch.setenv("FILE_PREFIX", "kotak_full_")
    monkeypatch.setenv("DATA_API_TOKEN", token)
    monkeypatch.setenv("EOD_DB_PATH", str(eod_db))
    import full_depth_platform.common.api as api
    importlib.reload(api)
    c = TestClient(api.app)
    assert c.get("/v1/health").status_code == 401
    h = {"Authorization": f"Bearer {token}"}
    assert c.get("/v1/health", headers=h).json()["tick_count"] == 4
    assert c.get("/v1/eod/health", headers=h).json()["rows"] == 1
    er = c.get("/v1/eod?start=2026-12-01&limit=1", headers=h).json()
    assert er["count"] == 1 and er["rows"][0]["symbol"] == "SBIN"
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409  # no atomic manifest yet
    p.with_suffix(".manifest.json").write_text('{"finalized": true, "trade_date": "' + day + '"}')
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409  # stale manifest cannot override DB finalized=0
    p.with_suffix(".manifest.json").unlink()
    x = c.get(f"/v1/ticks?date={day}&limit=2", headers=h).json()
    assert x["count"] == 2 and x["next_after"] == 2
    y = c.get(f"/v1/depth?date={day}&after_event_id=2", headers=h).json()
    assert y["count"] == 2 and y["rows"][0]["sequence_number"] == 2
    sm = c.get(f"/v1/depth-summary?date={day}&limit=1", headers=h).json()
    assert sm["count"] == 1 and "segment" in sm["next_after"]
    cur = sm["next_after"]
    sm2 = c.get(f"/v1/depth-summary?date={day}&after_minute_ts={cur['minute_ts']}&after_segment={cur['segment']}&after_symbol={cur['symbol']}&limit=1", headers=h).json()
    assert sm2["count"] == 1 and sm2["rows"][0]["segment"] != sm["rows"][0]["segment"]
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
    outside = tmp_path.parent / "outside.parquet"; outside.write_bytes(depth_file.read_bytes())
    depth_file.unlink(); depth_file.symlink_to(outside)
    assert c.get(f"/v1/sessions/{day}/parquet/depth", headers=h).status_code == 409

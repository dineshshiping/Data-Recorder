import gzip
import json
import sqlite3

import pytest

from full_depth_platform.common.archive import digest
from full_depth_platform.common.finalize import finalize
from full_depth_platform.common.writer import FullDepthWriter


def test_finalize_manifest_and_gzip(tmp_path):
    p = tmp_path / "kotak_full_2026-12-25.db"
    w = FullDepthWriter(p, "KOTAK")
    w.add({"type":"TICK","ts":1,"segment":"INDEX","symbol":"NIFTY 50","ltp":25000,"cum_vol":0,
           "atp":0,"best_bid":0,"best_ask":0,"oi":0,"prev_close":24900,"day_high":25100,"day_low":24800})
    with pytest.raises(BlockingIOError):
        finalize(p, compress=True)  # active recorder owns the cross-process lock
    w.close()
    reader = sqlite3.connect(p)
    reader.execute("BEGIN"); reader.execute("SELECT COUNT(*) FROM ticks").fetchone()  # active reader must not corrupt publish
    m = finalize(p, compress=True, export_parquet=True)
    reader.close()
    assert m["integrity"] == "ok" and m["tick_count"] == 1
    assert len(m["sha256"]) == len(m["gzip_sha256"]) == 64
    assert set(m["parquet"]) == {"ticks", "depth", "summary_1m", "feed_events", "session_meta"}
    assert m["parquet"]["ticks"]["rows"] == 1
    assert m["parquet"]["summary_1m"]["rows"] == 1
    for meta in m["parquet"].values():
        assert (tmp_path / meta["file"]).exists() and len(meta["sha256"]) == 64
    gz = p.with_name(p.name + ".gz")
    assert digest(gz) == m["gzip_sha256"]
    restored = tmp_path / "restored.db"
    with gzip.open(gz, "rb") as src, restored.open("wb") as dst:
        dst.write(src.read())
    assert sqlite3.connect(restored).execute("select count(*) from ticks").fetchone()[0] == 1
    assert json.loads(p.with_suffix(".manifest.json").read_text())["finalized"] is True
    w2 = FullDepthWriter(p, "KOTAK")
    assert not p.with_suffix(".manifest.json").exists()  # same-day append invalidates old published gzip/DB
    w2.close()

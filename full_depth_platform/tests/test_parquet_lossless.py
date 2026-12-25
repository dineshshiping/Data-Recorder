import sqlite3

import pyarrow.parquet as pq

from full_depth_platform.common.parquet_export import export_table


def test_parquet_preserves_float_precision_and_nullable_chunks(tmp_path):
    db = tmp_path / "x.db"; out = tmp_path / "x.parquet"
    c = sqlite3.connect(db)
    c.execute("create table x(id INTEGER PRIMARY KEY, ts REAL NOT NULL, price REAL, note TEXT)")
    c.executemany("insert into x values(?,?,?,?)", [(1, 1.0004, 100.009, None), (2, 1.0005, 100.011, "now set")])
    c.commit()
    meta = export_table(c, "x", out, row_group=1)
    c.close()
    t = pq.read_table(out).to_pydict()
    assert t["ts"] == [1.0004, 1.0005]
    assert t["price"] == [100.009, 100.011]
    assert t["note"] == [None, "now set"]
    assert meta["lossless_sqlite_values"] is True and meta["rows"] == 2

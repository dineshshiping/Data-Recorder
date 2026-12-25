"""Chunked, atomic, lossless Parquet/Zstd export of SQLite tables."""
from __future__ import annotations

import hashlib
import os
import sqlite3
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def sha256(path: Path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda: f.read(8 * 1024 * 1024), b""): h.update(b)
    return h.hexdigest()


def arrow_schema(conn: sqlite3.Connection, table: str) -> pa.Schema:
    fields = []
    for _, name, typ, notnull, _, _ in conn.execute(f"PRAGMA table_info({table})"):
        typ = (typ or "").upper()
        at = pa.int64() if "INT" in typ else (pa.float64() if any(x in typ for x in ("REAL", "FLOA", "DOUB")) else pa.string())
        fields.append(pa.field(name, at, nullable=not bool(notnull)))
    return pa.schema(fields)


def export_table(conn: sqlite3.Connection, table: str, out: Path, row_group=100_000) -> dict:
    schema = arrow_schema(conn, table); cols = schema.names
    cur = conn.execute(f"SELECT {','.join(cols)} FROM {table} ORDER BY 1")
    tmp = out.with_name(out.name + ".tmp"); tmp.unlink(missing_ok=True)
    dictionary = [x for x in ("segment", "symbol", "token") if x in cols]
    writer = pq.ParquetWriter(tmp, schema, compression="zstd", compression_level=6,
                              use_dictionary=dictionary, write_statistics=True)
    count = 0
    try:
        while True:
            rows = cur.fetchmany(row_group)
            if not rows: break
            data = {name: pa.array([r[i] for r in rows], type=schema.field(name).type) for i, name in enumerate(cols)}
            writer.write_table(pa.Table.from_pydict(data, schema=schema), row_group_size=row_group); count += len(rows)
        writer.close(); writer = None
        check = pq.ParquetFile(tmp).metadata.num_rows
        if check != count: raise RuntimeError(f"Parquet row-count mismatch for {table}: {check}/{count}")
        os.replace(tmp, out)
        return {"file": out.name, "rows": count, "size_bytes": out.stat().st_size, "sha256": sha256(out),
                "compression": "zstd-6", "lossless_sqlite_values": True}
    finally:
        if writer is not None: writer.close()
        tmp.unlink(missing_ok=True)


def export_session(db: Path) -> dict:
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        stem = db.with_suffix("")
        return {
            "ticks": export_table(conn, "ticks", Path(str(stem) + ".ticks.parquet")),
            "depth": export_table(conn, "depth5", Path(str(stem) + ".depth.parquet")),
            "summary_1m": export_table(conn, "depth_summary_1m", Path(str(stem) + ".summary_1m.parquet")),
            "feed_events": export_table(conn, "feed_events", Path(str(stem) + ".feed_events.parquet")),
            "session_meta": export_table(conn, "session_meta", Path(str(stem) + ".session_meta.parquet")),
        }
    finally:
        conn.close()

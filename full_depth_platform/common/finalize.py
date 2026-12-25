#!/usr/bin/env python3
"""Atomically publish a standalone, integrity-checked session DB, gzip and SHA-256 manifest."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
from pathlib import Path

from .locking import SessionLock
from .writer import connect


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def atomic_json(path: Path, obj: dict):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True))
    os.replace(tmp, path)


def finalize(path: Path, compress: bool = False, export_parquet: bool = False) -> dict:
    path = path.resolve()
    if not path.exists():
        raise FileNotFoundError(path)
    # The recorder owns this lock for its entire life. Publishing while it is active would lose later rows.
    with SessionLock(path, blocking=False):
        # Invalidate any previous publication marker/artifact before touching same-day data.
        path.with_suffix(".manifest.json").unlink(missing_ok=True)
        Path(str(path) + ".gz").unlink(missing_ok=True)
        Path(str(path) + ".gz.tmp").unlink(missing_ok=True)
        tmp_db = path.with_name(path.name + ".finalizing")
        tmp_db.unlink(missing_ok=True)
        src = connect(path)
        try:
            ticks = src.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
            depth = src.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
            summary = src.execute("SELECT COUNT(*) FROM depth_summary_1m").fetchone()[0]
            eligible = src.execute("SELECT COUNT(*) FROM ticks WHERE segment IN ('CASH','FUT')").fetchone()[0]
            coverage = depth * 100.0 / max(1, eligible)
            first_ts, last_ts = src.execute("SELECT MIN(ts),MAX(ts) FROM ticks").fetchone()
            valid = src.execute("SELECT COUNT(*) FROM depth5 WHERE book_valid=1").fetchone()[0]
            source_row = src.execute("SELECT source,trade_date FROM session_meta ORDER BY trade_date DESC LIMIT 1").fetchone()
            if not source_row:
                raise RuntimeError("session_meta is missing")
            src.execute(
                "UPDATE session_meta SET ended_ts=COALESCE(ended_ts,?),tick_count=?,depth_count=?,summary_count=?,depth_coverage_pct=?,"
                "finalized=1,integrity_status='ok' WHERE trade_date=?",
                (last_ts, ticks, depth, summary, round(coverage, 3), source_row[1]),
            )
            src.commit()
            dst = sqlite3.connect(tmp_db)
            try:
                src.backup(dst)  # includes committed WAL pages and creates a standalone DB
                status = dst.execute("PRAGMA integrity_check").fetchone()[0]
                bt = dst.execute("SELECT COUNT(*) FROM ticks").fetchone()[0]
                bd = dst.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
                bs = dst.execute("SELECT COUNT(*) FROM depth_summary_1m").fetchone()[0]
                if status != "ok" or bt != ticks or bd != depth or bs != summary:
                    raise RuntimeError(f"standalone backup validation failed: integrity={status}, ticks={bt}/{ticks}, depth={bd}/{depth}, summary={bs}/{summary}")
                dst.commit()
            finally:
                dst.close()
        finally:
            src.close()
        os.replace(tmp_db, path)
        Path(str(path) + "-wal").unlink(missing_ok=True)
        Path(str(path) + "-shm").unlink(missing_ok=True)
        manifest = {
            "source": source_row[0], "trade_date": source_row[1], "schema_version": 1,
            "file": path.name, "size_bytes": path.stat().st_size, "sha256": sha256(path),
            "tick_count": ticks, "depth_count": depth, "summary_count": summary, "valid_depth_count": valid,
            "depth_coverage_pct": round(coverage, 3), "first_ts": first_ts, "last_ts": last_ts,
            "integrity": "ok", "finalized": True,
        }
        if export_parquet:
            from .parquet_export import export_session
            manifest["parquet"] = export_session(path)
        if compress:
            gz = Path(str(path) + ".gz")
            tmp_gz = gz.with_name(gz.name + ".tmp")
            tmp_gz.unlink(missing_ok=True)
            with path.open("rb") as inp, gzip.open(tmp_gz, "wb", compresslevel=6) as out:
                shutil.copyfileobj(inp, out, 8 * 1024 * 1024)
            with gzip.open(tmp_gz, "rb") as f:
                while f.read(8 * 1024 * 1024): pass
            manifest.update({"gzip_file": gz.name, "gzip_size_bytes": tmp_gz.stat().st_size, "gzip_sha256": sha256(tmp_gz)})
            os.replace(tmp_gz, gz)
        # Publish manifest last: consumers never observe a finalized manifest pointing at an incomplete gzip.
        atomic_json(path.with_suffix(".manifest.json"), manifest)
        return manifest


def main():
    p = argparse.ArgumentParser()
    p.add_argument("db", type=Path)
    p.add_argument("--compress", action="store_true")
    p.add_argument("--parquet", action="store_true")
    a = p.parse_args()
    print(json.dumps(finalize(a.db, a.compress, a.parquet), indent=2))


if __name__ == "__main__": main()

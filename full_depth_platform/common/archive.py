#!/usr/bin/env python3
"""Remove old uncompressed DBs only after verified .db.gz + manifest exist. Compressed full data stays local/API-downloadable."""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
from pathlib import Path

from .locking import SessionLock


def digest(path: Path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()


def managed_file(root: Path, path: Path) -> bool:
    if path.is_symlink() or not path.is_file(): return False
    try: path.resolve().relative_to(root.resolve())
    except ValueError: return False
    return True


def main():
    p = argparse.ArgumentParser()
    p.add_argument("recordings", type=Path)
    p.add_argument("--keep-days", type=int, default=5)
    a = p.parse_args()
    cutoff = dt.date.today() - dt.timedelta(days=a.keep_days)
    for db in sorted(a.recordings.glob("*_full_????-??-??.db")):
        try: day = dt.date.fromisoformat(db.stem[-10:])
        except ValueError: continue
        if not managed_file(a.recordings, db):
            print("KEEP (DB is not a regular managed file):", db.name); continue
        if day >= cutoff: continue
        gz, mp = Path(str(db) + ".gz"), db.with_suffix(".manifest.json")
        if not mp.exists():
            print("KEEP (missing manifest):", db.name); continue
        m = json.loads(mp.read_text())
        try:
            lock = SessionLock(db, blocking=False).acquire()
        except BlockingIOError:
            print("KEEP (active recorder):", db.name); continue
        try:
            if m.get("sha256") != digest(db):
                print("KEEP (DB changed after finalization):", db.name); continue
            archived = None
            has_parquet_manifest = "parquet" in m
            parquet = m.get("parquet") or {}
            required = ("ticks", "depth", "summary_1m", "feed_events", "session_meta")
            if has_parquet_manifest:
                if not all(k in parquet for k in required):
                    print("KEEP (incomplete Parquet manifest):", db.name); continue
                good = True
                for k in required:
                    meta = parquet[k]
                    f = a.recordings / Path(meta["file"]).name
                    if not managed_file(a.recordings, f) or digest(f) != meta.get("sha256"):
                        print("KEEP (Parquet missing/unsafe/checksum mismatch):", f.name); good = False; break
                if good: archived = "verified Parquet/Zstd"
            elif managed_file(a.recordings, gz) and m.get("gzip_sha256") == digest(gz):
                try:
                    with gzip.open(gz, "rb") as f:
                        while f.read(8 * 1024 * 1024): pass
                    archived = gz.name
                except Exception as e:
                    print("KEEP (gzip corrupt):", db.name, e)
            if not archived:
                print("KEEP (no complete verified archive):", db.name); continue
            db.unlink()
            for suffix in ("-wal", "-shm"):
                Path(str(db) + suffix).unlink(missing_ok=True)
            print("ARCHIVED:", db.name, "->", archived)
        finally:
            lock.close()


if __name__ == "__main__": main()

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


def main():
    p = argparse.ArgumentParser()
    p.add_argument("recordings", type=Path)
    p.add_argument("--keep-days", type=int, default=5)
    a = p.parse_args()
    cutoff = dt.date.today() - dt.timedelta(days=a.keep_days)
    for db in sorted(a.recordings.glob("*_full_????-??-??.db")):
        try: day = dt.date.fromisoformat(db.stem[-10:])
        except ValueError: continue
        if day >= cutoff: continue
        gz, mp = Path(str(db) + ".gz"), db.with_suffix(".manifest.json")
        if not (gz.exists() and mp.exists()):
            print("KEEP (missing gzip/manifest):", db.name); continue
        m = json.loads(mp.read_text())
        try:
            lock = SessionLock(db, blocking=False).acquire()
        except BlockingIOError:
            print("KEEP (active recorder):", db.name); continue
        try:
            if m.get("sha256") != digest(db):
                print("KEEP (DB changed after finalization):", db.name); continue
            if m.get("gzip_sha256") != digest(gz):
                print("KEEP (gzip checksum mismatch):", db.name); continue
            try:
                with gzip.open(gz, "rb") as f:
                    while f.read(8 * 1024 * 1024): pass
            except Exception as e:
                print("KEEP (gzip corrupt):", db.name, e); continue
            db.unlink()
            for suffix in ("-wal", "-shm"):
                Path(str(db) + suffix).unlink(missing_ok=True)
            print("ARCHIVED:", db.name, "->", gz.name)
        finally:
            lock.close()


if __name__ == "__main__": main()

#!/usr/bin/env python3
"""Read-only FastAPI for one broker's local tick + depth recordings."""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import os
import re
import sqlite3
import stat
import tempfile
import threading
import time
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, StreamingResponse

from .writer import connect

SOURCE = os.getenv("DATA_SOURCE", "unknown").lower()
RECORDINGS_DIR = Path(os.environ.get("RECORDINGS_DIR", "recordings")).resolve()
RECORDINGS_DIR.mkdir(parents=True, exist_ok=True)
RECORDINGS_DIR_FD = os.open(RECORDINGS_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
FILE_PREFIX = os.getenv("FILE_PREFIX", f"{SOURCE}_full_")
API_TOKEN = os.getenv("DATA_API_TOKEN", "")
SNAPSHOT_DIR = Path(os.environ.get("SNAPSHOT_DIR", str(RECORDINGS_DIR / "snapshots"))).resolve()
EOD_DB_PATH = Path(os.environ.get("EOD_DB_PATH", "data/sniper_core.db")).resolve()
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MAX_LIMIT = int(os.getenv("API_MAX_ROWS", "50000"))
SNAPSHOT_LOCK = threading.Lock()


def verified_download(path: Path, expected_sha: str | None, expected_size: int | None = None):
    """Open via dir_fd/O_NOFOLLOW, copy+hash once, then stream that immutable temporary descriptor."""
    if Path(path.name).name != path.name:
        raise HTTPException(409, "artifact name is unsafe")
    if not expected_sha:
        raise HTTPException(409, "artifact checksum is missing from manifest")
    try: fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=RECORDINGS_DIR_FD)
    except OSError: raise HTTPException(409, "artifact is missing, unsafe, or a symlink")
    src = os.fdopen(fd, "rb")
    st = os.fstat(src.fileno())
    if not stat.S_ISREG(st.st_mode) or (expected_size is not None and st.st_size != int(expected_size)):
        src.close(); raise HTTPException(409, "artifact type/size does not match manifest")
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    frozen = tempfile.TemporaryFile(dir=SNAPSHOT_DIR)
    h = hashlib.sha256()
    try:
        while True:
            block = src.read(8 * 1024 * 1024)
            if not block: break
            h.update(block); frozen.write(block)
    finally:
        src.close()
    if not hmac.compare_digest(h.hexdigest(), expected_sha):
        frozen.close(); raise HTTPException(409, "artifact checksum does not match manifest")
    frozen.seek(0)
    def body():
        try:
            while True:
                block = frozen.read(8 * 1024 * 1024)
                if not block: break
                yield block
        finally: frozen.close()
    headers = {"Content-Length": str(st.st_size), "Content-Disposition": f'attachment; filename="{path.name}"'}
    return StreamingResponse(body(), media_type="application/octet-stream", headers=headers)

if len(API_TOKEN) < 32:
    raise RuntimeError("DATA_API_TOKEN must be at least 32 characters")

app = FastAPI(title=f"{SOURCE.upper()} Full Depth Data API", version="1.0.0")
app.add_middleware(GZipMiddleware, minimum_size=1000)


def auth(authorization: str | None = Header(None)):
    want = f"Bearer {API_TOKEN}"
    if not authorization or not hmac.compare_digest(authorization, want):
        raise HTTPException(401, "invalid bearer token")


def session_paths(day: str) -> tuple[Path, Path]:
    if not DATE_RE.fullmatch(day):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    p = RECORDINGS_DIR / f"{FILE_PREFIX}{day}.db"
    return p, Path(str(p) + ".gz")


def db_path(day: str) -> Path:
    p, gz = session_paths(day)
    if p.exists():
        return p
    if gz.exists():
        raise HTTPException(410, "session is archived; download /file (incremental queries require uncompressed DB)")
    raise HTTPException(404, "session not found")


def scalar(conn, sql, args=()):
    return conn.execute(sql, args).fetchone()[0]


def session_manifest(path: Path) -> dict:
    sidecar = path.with_suffix(".manifest.json")
    if sidecar.exists():
        return json.loads(sidecar.read_text())
    conn = connect(path, readonly=True)
    try:
        meta = conn.execute("SELECT * FROM session_meta ORDER BY trade_date DESC LIMIT 1").fetchone()
        ticks = scalar(conn, "SELECT COUNT(*) FROM ticks")
        depth = scalar(conn, "SELECT COUNT(*) FROM depth5")
        first_ts, last_ts = conn.execute("SELECT MIN(ts),MAX(ts) FROM ticks").fetchone()
        return {
            "source": SOURCE, "trade_date": meta["trade_date"] if meta else path.stem[-10:],
            "file": path.name, "size_bytes": path.stat().st_size, "tick_count": ticks,
            "depth_count": depth, "first_ts": first_ts, "last_ts": last_ts,
            "depth_coverage_pct": meta["depth_coverage_pct"] if meta else 0,
            # A DB flag alone is not publication: only the atomic external manifest makes a session downloadable.
            "finalized": False,
        }
    finally:
        conn.close()


@app.get("/v1/health", dependencies=[Depends(auth)])
def health():
    files = sorted(RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.db"))
    if not files:
        return {"source": SOURCE, "status": "empty", "recordings_dir": str(RECORDINGS_DIR)}
    m = session_manifest(files[-1])
    age = time.time() - (m.get("last_ts") or 0)
    m.update({"status": "ok", "last_tick_age_sec": round(age, 1), "api_time": time.time()})
    return m


@app.get("/v1/sessions", dependencies=[Depends(auth)])
def sessions():
    found = {}
    for p in RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.db"):
        found[p.stem[-10:]] = session_manifest(p)
    for mp in RECORDINGS_DIR.glob(f"{FILE_PREFIX}????-??-??.manifest.json"):
        try:
            m = json.loads(mp.read_text()); found[m["trade_date"]] = m
        except Exception:
            pass
    return {"source": SOURCE, "sessions": [found[k] for k in sorted(found, reverse=True)]}


@app.get("/v1/sessions/{day}/manifest", dependencies=[Depends(auth)])
def manifest(day: str):
    p, gz = session_paths(day)
    sidecar = p.with_suffix(".manifest.json")
    if sidecar.exists():
        return json.loads(sidecar.read_text())
    return session_manifest(db_path(day))


def page(table: str, id_col: str, day: str, after: int, limit: int, symbol: str | None):
    p = db_path(day)
    conn = connect(p, readonly=True)
    try:
        where, args = [f"{id_col}>?"], [after]
        if symbol:
            where.append("symbol=?"); args.append(symbol.upper())
        args.append(limit)
        rows = [dict(r) for r in conn.execute(
            f"SELECT * FROM {table} WHERE {' AND '.join(where)} ORDER BY {id_col} LIMIT ?", args
        )]
        nxt = rows[-1][id_col] if rows else after
        return {"source": SOURCE, "date": day, "rows": rows, "next_after": nxt, "count": len(rows)}
    finally:
        conn.close()


@app.get("/v1/ticks", dependencies=[Depends(auth)])
def ticks(date: str, after_id: int = 0, limit: int = Query(10000, ge=1, le=MAX_LIMIT), symbol: str | None = None):
    return page("ticks", "id", date, after_id, limit, symbol)


@app.get("/v1/depth", dependencies=[Depends(auth)])
def depth(date: str, after_event_id: int = 0, limit: int = Query(5000, ge=1, le=MAX_LIMIT), symbol: str | None = None):
    return page("depth5", "event_id", date, after_event_id, limit, symbol)


@app.get("/v1/depth-summary", dependencies=[Depends(auth)])
def depth_summary(date: str, after_minute_ts: int = 0, after_segment: str = "", after_symbol: str = "",
                  limit: int = Query(5000, ge=1, le=MAX_LIMIT), symbol: str | None = None):
    conn = connect(db_path(date), readonly=True)
    try:
        if symbol:
            rows = [dict(r) for r in conn.execute(
                "SELECT * FROM depth_summary_1m WHERE symbol=? AND (minute_ts>? OR (minute_ts=? AND segment>?)) "
                "ORDER BY minute_ts,segment LIMIT ?",
                (symbol.upper(), after_minute_ts, after_minute_ts, after_segment.upper(), limit))]
        else:
            rows = [dict(r) for r in conn.execute(
                "SELECT * FROM depth_summary_1m WHERE minute_ts>? OR "
                "(minute_ts=? AND (segment>? OR (segment=? AND symbol>?))) "
                "ORDER BY minute_ts,segment,symbol LIMIT ?",
                (after_minute_ts, after_minute_ts, after_segment.upper(), after_segment.upper(), after_symbol.upper(), limit))]
        nxt = ({"minute_ts": rows[-1]["minute_ts"], "segment": rows[-1]["segment"], "symbol": rows[-1]["symbol"]}
               if rows else {"minute_ts": after_minute_ts, "segment": after_segment, "symbol": after_symbol})
        return {"source": SOURCE, "date": date, "rows": rows, "next_after": nxt, "count": len(rows)}
    finally:
        conn.close()


@app.get("/v1/eod/health", dependencies=[Depends(auth)])
def eod_health():
    if not EOD_DB_PATH.exists():
        return {"source": SOURCE, "status": "empty", "path": str(EOD_DB_PATH)}
    conn = connect(EOD_DB_PATH, readonly=True)
    try:
        count, sessions, first, last = conn.execute(
            "SELECT COUNT(*),COUNT(DISTINCT trade_date),MIN(trade_date),MAX(trade_date) FROM eod_bhavcopy"
        ).fetchone()
        age = ((dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date() - dt.date.fromisoformat(last)).days
               if last else None)
        status = "ok" if age is not None and age <= 5 else "stale"
        return {"source": SOURCE, "status": status, "rows": count, "sessions": sessions,
                "first_date": first, "last_date": last, "age_days": age}
    finally: conn.close()


@app.get("/v1/eod", dependencies=[Depends(auth)])
def eod(after_date: str = "", after_symbol: str = "", start: str | None = None, end: str | None = None,
        symbol: str | None = None, limit: int = Query(5000, ge=1, le=MAX_LIMIT)):
    if not EOD_DB_PATH.exists(): raise HTTPException(404, "EOD database not found")
    conn = connect(EOD_DB_PATH, readonly=True)
    try:
        where, args = [], []
        if start: where.append("trade_date>=?"); args.append(start)
        if end: where.append("trade_date<=?"); args.append(end)
        if symbol:
            where.append("symbol=?"); args.append(symbol.upper())
            where.append("trade_date>?"); args.append(after_date)
        else:
            where.append("(trade_date>? OR (trade_date=? AND symbol>?))")
            args.extend((after_date, after_date, after_symbol.upper()))
        sql = "SELECT * FROM eod_bhavcopy" + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY trade_date,symbol LIMIT ?"
        rows = [dict(r) for r in conn.execute(sql, (*args, limit))]
        nxt = ({"trade_date": rows[-1]["trade_date"], "symbol": rows[-1]["symbol"]} if rows
               else {"trade_date": after_date, "symbol": after_symbol})
        return {"source": SOURCE, "rows": rows, "next_after": nxt, "count": len(rows)}
    finally: conn.close()


@app.get("/v1/sessions/{day}/file", dependencies=[Depends(auth)])
def session_file(day: str):
    p, gz = session_paths(day)
    if not p.exists() and not gz.exists():
        raise HTTPException(404, "session not found")
    sidecar = p.with_suffix(".manifest.json")
    if not sidecar.exists():
        raise HTTPException(409, "session has not been atomically published; use incremental endpoints or snapshot")
    m = json.loads(sidecar.read_text())
    if not m.get("finalized"):
        raise HTTPException(409, "session is not finalized")
    if p.exists():
        conn = connect(p, readonly=True)
        try:
            db_finalized = scalar(conn, "SELECT COALESCE(MAX(finalized),0) FROM session_meta")
        finally:
            conn.close()
        if not db_finalized:
            raise HTTPException(409, "database was reopened after finalization; wait for a new manifest")
    use_gz = gz.exists() and m.get("gzip_file") == gz.name and bool(m.get("gzip_sha256"))
    return (verified_download(gz, m.get("gzip_sha256"), m.get("gzip_size_bytes")) if use_gz
            else verified_download(p, m.get("sha256"), m.get("size_bytes")))


@app.get("/v1/sessions/{day}/parquet/{kind}", dependencies=[Depends(auth)])
def parquet_file(day: str, kind: str):
    if kind not in ("ticks", "depth", "summary_1m", "feed_events", "session_meta"):
        raise HTTPException(400, "kind must be ticks, depth, summary_1m, feed_events or session_meta")
    p, _ = session_paths(day)
    sidecar = p.with_suffix(".manifest.json")
    if not sidecar.exists(): raise HTTPException(404, "finalized manifest not found")
    meta = json.loads(sidecar.read_text()).get("parquet", {}).get(kind)
    if not meta: raise HTTPException(404, "Parquet artifact not available")
    artifact = RECORDINGS_DIR / Path(meta["file"]).name
    return verified_download(artifact, meta.get("sha256"), meta.get("size_bytes"))


@app.post("/v1/sessions/{day}/snapshot", dependencies=[Depends(auth)])
def create_snapshot(day: str):
    src = db_path(day)
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    dst = SNAPSHOT_DIR / f"{FILE_PREFIX}{day}.snapshot.db"
    with SNAPSHOT_LOCK:
        fd, tmp_name = tempfile.mkstemp(prefix=dst.name + ".", suffix=".tmp", dir=SNAPSHOT_DIR)
        os.close(fd)
        tmp = Path(tmp_name)
        try:
            source = connect(src, readonly=True)
            target = sqlite3.connect(tmp)
            try:
                source.backup(target)
                status = target.execute("PRAGMA integrity_check").fetchone()[0]
                if status != "ok":
                    raise RuntimeError(f"snapshot integrity failed: {status}")
            finally:
                target.close(); source.close()
            os.replace(tmp, dst)
            h = hashlib.sha256()
            with dst.open("rb") as f:
                for block in iter(lambda: f.read(8 * 1024 * 1024), b""):
                    h.update(block)
            result = {"source": SOURCE, "date": day, "file": dst.name,
                      "size_bytes": dst.stat().st_size, "sha256": h.hexdigest()}
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
    return result


@app.get("/v1/sessions/{day}/snapshot", dependencies=[Depends(auth)])
def get_snapshot(day: str):
    if not DATE_RE.fullmatch(day):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    p = SNAPSHOT_DIR / f"{FILE_PREFIX}{day}.snapshot.db"
    if not p.exists():
        raise HTTPException(404, "create the snapshot first with POST")
    if p.is_symlink() or not p.is_file():
        raise HTTPException(409, "snapshot is not a regular managed file")
    return FileResponse(p, filename=p.name)

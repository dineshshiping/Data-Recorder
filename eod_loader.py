#!/usr/bin/env python3
"""Load official NSE end-of-day data for the EQ series into SQLite.

Downloads NSE's sec_bhavdata_full file per session and keeps every SERIES=EQ row: OHLC, traded quantity,
delivery quantity and delivery percent. A partial or malformed file is rejected whole, never half saved.
Run: `python3 eod_loader.py [--sessions N]` (default 21 recent sessions); install.sh runs it from a
weekday 18:45 IST systemd timer. Data: data/eod.db (override with EOD_DB_PATH), tables eod_bhavcopy and
eod_sessions (row count and download time per verified session). The run exits with an error when a session is
missing or the latest one is more than 5 days old.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import math
import os
import sqlite3
import time
from pathlib import Path

import requests

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
DB = Path(os.getenv("EOD_DB_PATH", DATA / "eod.db"))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UA = {"User-Agent": "Mozilla/5.0 Chrome/124 Safari/537.36"}
BHAV = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{:%d%m%Y}.csv"
# A complete EQ file has more rows than this; fewer means a partial download.
MIN_EQ_ROWS = int(os.getenv("EOD_MIN_EQ_ROWS", "1500"))
REQUIRED_COLUMNS = {
    "SYMBOL",
    "SERIES",
    "DATE1",
    "OPEN_PRICE",
    "HIGH_PRICE",
    "LOW_PRICE",
    "CLOSE_PRICE",
    "TTL_TRD_QNTY",
    "DELIV_QTY",
    "DELIV_PER",
}


# --- Parsing ---


def read_csv(text: str) -> list[dict[str, str]]:
    """Rows as dicts with stripped keys and values (NSE pads columns with spaces)."""
    return [
        {key.strip(): (value or "").strip() for key, value in row.items() if key}
        for row in csv.DictReader(io.StringIO(text))
    ]


def number(value, cast=float):
    """Parse a number, or return None for blanks and placeholders such as "-"."""
    try:
        return cast(float(value))
    except (TypeError, ValueError, OverflowError):
        return None


def parse_trade_date(value: str) -> str | None:
    """DATE1 (for example 02-Jan-2026) as an ISO date, or None if it is not a date."""
    for fmt in ("%d-%b-%Y", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime((value or "").strip().title(), fmt).date().isoformat()
        except ValueError:
            pass
    return None


# --- Database ---


def connect() -> sqlite3.Connection:
    DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB, timeout=10)
    conn.row_factory = sqlite3.Row
    # Rollback journal, not WAL: the sandboxed API opens this file read-only from a
    # directory it cannot write, and WAL readers would need to create `-shm` there.
    conn.execute("PRAGMA journal_mode=DELETE")
    # A committed session must survive a power cut.
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=10000")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS eod_bhavcopy(
            symbol TEXT NOT NULL,
            trade_date TEXT NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            tot_vol INTEGER,
            deliv_qty INTEGER,
            deliv_pct REAL,
            PRIMARY KEY(symbol, trade_date)
        );
        CREATE INDEX IF NOT EXISTS idx_eod_date ON eod_bhavcopy(trade_date);
        CREATE TABLE IF NOT EXISTS eod_sessions(
            trade_date TEXT PRIMARY KEY,
            row_count INTEGER NOT NULL,
            downloaded_ts REAL NOT NULL,
            complete INTEGER NOT NULL
        );
        """)
    conn.commit()
    return conn


# --- Download and Validation ---


def fetch(day: dt.date, minimum_rows: int | None = None) -> list[tuple]:
    """Download one session and return its EQ rows, or [] when NSE has no file for the day (HTTP 404).

    The whole file is rejected with ValueError if it is not valid UTF-8, a required column is missing,
    any EQ row has a missing or non-positive price, OHLC that do not fit together (high below open,
    close or low; low above open or close), a negative volume, missing or out-of-range delivery data,
    delivery above traded volume, or a duplicate symbol, if there are fewer than
    max(MIN_EQ_ROWS, minimum_rows) EQ rows, or if DATE1 is not `day`.
    """
    response = requests.get(BHAV.format(day), headers=UA, timeout=20)
    if response.status_code == 404:
        return []
    response.raise_for_status()
    try:
        # Strict: a corrupted byte would otherwise turn into a wrong symbol and be stored.
        text = response.content.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError(f"NSE bhavcopy for {day} is not valid UTF-8: {exc}") from exc
    raw = read_csv(text)
    if not raw or not REQUIRED_COLUMNS.issubset(raw[0]):
        raise ValueError(f"unexpected NSE bhavcopy columns for {day}")

    rows = []
    symbols = set()
    dates = set()
    for item in raw:
        if item.get("SERIES") != "EQ":
            continue
        symbol = item["SYMBOL"].strip().upper()
        actual_date = parse_trade_date(item.get("DATE1", ""))
        prices_and_volume = (
            number(item.get("OPEN_PRICE")),
            number(item.get("HIGH_PRICE")),
            number(item.get("LOW_PRICE")),
            number(item.get("CLOSE_PRICE")),
            number(item.get("TTL_TRD_QNTY"), int),
        )
        delivery_qty = number(item.get("DELIV_QTY"), int)
        delivery_pct = number(item.get("DELIV_PER"))
        if not symbol or actual_date is None or any(value is None for value in prices_and_volume):
            raise ValueError(f"incomplete required EOD row for {symbol or '<blank>'} on {day}")
        if any(not math.isfinite(float(value)) for value in prices_and_volume):
            raise ValueError(f"non-finite price/volume EOD row for {symbol} on {day}")
        if any(value <= 0 for value in prices_and_volume[:4]) or prices_and_volume[4] < 0:
            raise ValueError(f"invalid price/volume EOD row for {symbol} on {day}")
        open_, high, low, close, _volume = prices_and_volume
        if high < max(open_, close, low) or low > min(open_, close):
            raise ValueError(f"inconsistent OHLC EOD row for {symbol} on {day}")
        if (
            delivery_qty is None
            or delivery_qty < 0
            or delivery_pct is None
            or not math.isfinite(float(delivery_pct))
            or not 0 <= delivery_pct <= 100
        ):
            raise ValueError(f"invalid delivery EOD row for {symbol} on {day}")
        if delivery_qty > prices_and_volume[4]:
            raise ValueError(f"delivery above traded volume in EOD row for {symbol} on {day}")
        if symbol in symbols:
            raise ValueError(f"duplicate EQ symbol {symbol} on {day}")
        symbols.add(symbol)
        dates.add(actual_date)
        rows.append((symbol, actual_date, *prices_and_volume, delivery_qty, delivery_pct))

    required_rows = max(MIN_EQ_ROWS, int(minimum_rows or 0))
    if len(rows) < required_rows:
        raise ValueError(
            f"partial NSE EQ bhavcopy for {day}: {len(rows)} rows, require at least {required_rows}"
        )
    if dates != {day.isoformat()}:
        raise ValueError(f"NSE bhavcopy date mismatch for {day}: {sorted(dates)}")
    return rows


# --- Sync ---


def save_session(conn: sqlite3.Connection, day: dt.date, rows: list[tuple]):
    """Replace the day's rows and record its verified row count in one transaction."""
    with conn:
        conn.execute("DELETE FROM eod_bhavcopy WHERE trade_date=?", (day.isoformat(),))
        conn.executemany("INSERT INTO eod_bhavcopy VALUES(?,?,?,?,?,?,?,?,?)", rows)
        conn.execute(
            "INSERT OR REPLACE INTO eod_sessions VALUES(?,?,?,1)",
            (day.isoformat(), len(rows), time.time()),
        )


def holidays() -> set[str]:
    """Dates in data/nse_holidays.txt: one per line, `#` comments allowed, same format the recorders read."""
    path = DATA / "nse_holidays.txt"
    if not path.exists():
        return set()
    parsed = {line.split("#", 1)[0].strip() for line in path.read_text(encoding="utf-8").splitlines()}
    return parsed - {""}


def sync(sessions_needed: int = 21) -> int:
    """Fill the latest `sessions_needed` trading sessions and return how many verified sessions exist.

    A stored session counts as complete only when its eod_sessions row count matches the rows actually
    in eod_bhavcopy. Raises RuntimeError when any day fails, too few sessions exist, or the latest
    session is more than 5 days old, so the systemd unit reports the problem.
    """
    conn = connect()
    today = dt.datetime.now(IST).date()
    official_holidays = holidays()
    retry_seconds = float(os.getenv("EOD_RETRY_SEC", "30"))
    saved = 0
    failures: list[str] = []
    try:
        complete = {
            row[0]
            for row in conn.execute(
                "SELECT s.trade_date FROM eod_sessions s WHERE s.complete=1 "
                "AND s.row_count>=? AND s.row_count="
                "(SELECT COUNT(*) FROM eod_bhavcopy e WHERE e.trade_date=s.trade_date)",
                (MIN_EQ_ROWS,),
            )
        }
        seen: set[str] = set()
        day = today
        for _ in range(max(45, sessions_needed * 2 + 15)):
            if len(seen) >= sessions_needed:
                break
            iso = day.isoformat()
            if day.weekday() < 5 and iso not in official_holidays:
                if iso in complete:
                    seen.add(iso)
                else:
                    try:
                        # Fewer than 98% of the rows of the nearest stored session means a truncated file.
                        # Use the next later session; for the newest day (today) there is none, so use the
                        # previous one, or a truncated file of today would pass with just MIN_EQ_ROWS.
                        next_count_row = conn.execute(
                            "SELECT row_count FROM eod_sessions WHERE complete=1 AND trade_date>? "
                            "ORDER BY trade_date LIMIT 1",
                            (iso,),
                        ).fetchone() or conn.execute(
                            "SELECT row_count FROM eod_sessions WHERE complete=1 AND trade_date<? "
                            "ORDER BY trade_date DESC LIMIT 1",
                            (iso,),
                        ).fetchone()
                        adjacent_minimum = int(next_count_row[0] * 0.98) if next_count_row else MIN_EQ_ROWS
                        rows = fetch(day, adjacent_minimum)
                        # Today's file may not be published yet; retry twice before calling it missing.
                        if not rows and day == today:
                            for attempt in range(2):
                                print(
                                    f"[EOD] today missing; retry {attempt + 1}/2 " f"in {retry_seconds:.0f}s"
                                )
                                time.sleep(retry_seconds)
                                rows = fetch(day, adjacent_minimum)
                                if rows:
                                    break
                        if not rows:
                            failures.append(
                                f"{iso} bhavcopy missing; add the date to "
                                f"{DATA / 'nse_holidays.txt'} only if it was an official holiday"
                            )
                        else:
                            save_session(conn, day, rows)
                            complete.add(iso)
                            seen.add(iso)
                            saved += len(rows)
                            print(f"[EOD] {iso} saved {len(rows)} NSE EQ rows")
                    except Exception as exc:
                        failures.append(f"{iso}: {exc}")
                        print(f"[EOD] {iso} FAILED: {exc}")
                    # Pause between downloads to stay polite to the NSE archive.
                    time.sleep(1)
            day -= dt.timedelta(days=1)

        dates = [
            row[0]
            for row in conn.execute(
                "SELECT s.trade_date FROM eod_sessions s WHERE s.complete=1 "
                "AND s.row_count>=? AND s.row_count="
                "(SELECT COUNT(*) FROM eod_bhavcopy e WHERE e.trade_date=s.trade_date) "
                "ORDER BY s.trade_date DESC LIMIT ?",
                (MIN_EQ_ROWS, sessions_needed),
            )
        ]
        latest = dates[0] if dates else None
        age = (today - dt.date.fromisoformat(latest)).days if latest else 9999
        print(
            f"[EOD] new rows {saved} | sessions {len(dates)}/{sessions_needed} "
            f"| latest {latest or '-'} | age {age}d"
        )
        if failures:
            preview = "; ".join(failures[:5])
            raise RuntimeError(f"EOD verification failed for {len(failures)} date(s): {preview}")
        if len(dates) < sessions_needed:
            raise RuntimeError(f"only {len(dates)} complete EOD sessions available; need {sessions_needed}")
        if age > 5:
            raise RuntimeError(f"EOD stale: latest session is {age} days old")
        return len(dates)
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sessions", type=int, default=21)
    args = parser.parse_args()
    sync(args.sessions)


if __name__ == "__main__":
    main()

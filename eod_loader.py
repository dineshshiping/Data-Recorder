#!/usr/bin/env python3
"""Load the official NSE end-of-day file (sec_bhavdata_full) for the EQ series into SQLite.

Stores every SERIES=EQ row of a session: OHLC, traded quantity, delivery quantity and delivery percent.
A partial or malformed file is rejected as a whole, so a session is either fully stored or absent.
Run: `python3 eod_loader.py [--sessions N]` (default: the latest 21 sessions); install.sh schedules it
on weekdays at 18:45 and 20:15 IST. Data: data/eod.db (or EOD_DB_PATH) with tables eod_bhavcopy (rows)
and eod_sessions (verified row count and download time per session). The run fails when a session is
missing or invalid, or when the newest stored session is more than 5 days old.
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
# Fewest EQ rows a complete file can have; a shorter file is treated as a truncated download.
MIN_EQ_ROWS = int(os.getenv("EOD_MIN_EQ_ROWS", "1500"))
OHLC_TOLERANCE = 1e-6  # rupees; only float rounding, never a real price gap
# Until this IST time a missing bhavcopy for today is "not published yet", not a failure. The 18:45 run
# and a catch-up run after a reboot then pass; the 20:15 run still reports a file that never came.
TODAY_DEADLINE = os.getenv("EOD_TODAY_DEADLINE", "20:00")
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
    """CSV rows as dicts with keys and values stripped, because NSE pads its columns with spaces."""
    return [
        {key.strip(): (value or "").strip() for key, value in row.items() if key}
        for row in csv.DictReader(io.StringIO(text))
    ]


def number(value, cast=float):
    """`value` read through float() and then `cast`; None for blanks and placeholders such as "-"."""
    if isinstance(value, bool):
        return None
    try:
        return cast(float(value))
    except (TypeError, ValueError, OverflowError):
        return None


def parse_trade_date(value: str) -> str | None:
    """DATE1 (for example 02-Jan-2026, or already ISO) as an ISO date; None when it is not a date."""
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
    # Rollback journal instead of WAL: the sandboxed API opens this file read-only in a directory
    # it cannot write to, and a WAL reader would have to create the `-shm` file there.
    conn.execute("PRAGMA journal_mode=DELETE")
    # FULL sync so that a committed session survives a power cut.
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
    """Download one session and return its EQ rows; [] when NSE has no file for the day (HTTP 404).

    Other HTTP errors are raised. The whole file is rejected with ValueError when a required column is
    missing; when any EQ row has a blank symbol, an unreadable DATE1, a missing, non-finite or
    non-positive price, a high below its low, an open or close outside low-high, a missing or negative
    volume, missing or out-of-range delivery data, a delivery quantity above the traded quantity, or a
    duplicate symbol; when it has fewer than max(MIN_EQ_ROWS, minimum_rows) EQ rows; or when DATE1 is
    not `day`.
    """
    response = requests.get(BHAV.format(day), headers=UA, timeout=20)
    if response.status_code == 404:
        return []
    response.raise_for_status()
    raw = read_csv(response.content.decode("utf-8-sig", "replace"))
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
        # A valid bhavcopy always has low <= open, close <= high and delivery <= traded quantity; a row
        # that breaks any of them is corrupt, so the whole file is rejected (OHLC_TOLERANCE absorbs
        # float rounding).
        open_price, high, low, close, traded = prices_and_volume
        if high < low - OHLC_TOLERANCE:
            raise ValueError(f"EOD row for {symbol} on {day} has high {high} below low {low}")
        for name, price in (("open", open_price), ("close", close)):
            if not low - OHLC_TOLERANCE <= price <= high + OHLC_TOLERANCE:
                raise ValueError(
                    f"EOD row for {symbol} on {day} has {name} {price} outside low {low} - high {high}"
                )
        if (
            delivery_qty is None
            or delivery_qty < 0
            or delivery_pct is None
            or not math.isfinite(float(delivery_pct))
            or not 0 <= delivery_pct <= 100
        ):
            raise ValueError(f"invalid delivery EOD row for {symbol} on {day}")
        if delivery_qty > traded:
            raise ValueError(f"EOD row for {symbol} on {day} delivers {delivery_qty} of {traded} traded")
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
    """Replace the day's rows and record their count in one transaction.

    A crash therefore leaves either the previous rows or the complete new session, never a mix.
    """
    with conn:
        conn.execute("DELETE FROM eod_bhavcopy WHERE trade_date=?", (day.isoformat(),))
        conn.executemany("INSERT INTO eod_bhavcopy VALUES(?,?,?,?,?,?,?,?,?)", rows)
        conn.execute(
            "INSERT OR REPLACE INTO eod_sessions VALUES(?,?,?,1)",
            (day.isoformat(), len(rows), time.time()),
        )


def holidays() -> set[str]:
    """ISO dates in data/nse_holidays.txt, one per line with `#` comments allowed (the recorders' list)."""
    path = DATA / "nse_holidays.txt"
    if not path.exists():
        return set()
    parsed = {line.split("#", 1)[0].strip() for line in path.read_text(encoding="utf-8-sig").splitlines()}
    return parsed - {""}


def clock_time(value: str, name: str) -> dt.time:
    """`value` ("20:00", "8:00") as a time of day; RuntimeError naming the setting otherwise."""
    try:
        hours, minutes = (int(part) for part in value.strip().split(":"))
        return dt.time(hours, minutes)
    except (ValueError, TypeError) as exc:
        raise RuntimeError(f"{name} must be HH:MM; got {value!r}") from exc


def sync(sessions_needed: int = 21) -> int:
    """Fill in the latest `sessions_needed` trading sessions and return the number of verified ones.

    A stored session is verified only when its eod_sessions row count is at least MIN_EQ_ROWS and equals
    the rows actually present in eod_bhavcopy; any other session is downloaded again. Raises
    RuntimeError when a day fails, fewer sessions are verified than needed, or the newest one is more
    than 5 days old, so the systemd unit fails and its OnFailure Telegram alert is sent. Today's file
    counts as missing only from TODAY_DEADLINE on.
    """
    deadline = clock_time(TODAY_DEADLINE, "EOD_TODAY_DEADLINE")
    raw_retry = os.getenv("EOD_RETRY_SEC", "30")
    try:
        retry_seconds = float(raw_retry)
    except ValueError:
        retry_seconds = math.nan
    if not math.isfinite(retry_seconds) or retry_seconds < 0:
        raise RuntimeError(f"EOD_RETRY_SEC must be 0 or more seconds; got {raw_retry!r}")
    if MIN_EQ_ROWS < 1:
        raise RuntimeError(f"EOD_MIN_EQ_ROWS must be at least 1; got {MIN_EQ_ROWS}")
    conn = connect()
    started = dt.datetime.now(IST)
    today = started.date()
    # Compared as times, so "8:00" and "08:00" mean the same.
    before_deadline = started.time() < deadline
    official_holidays = holidays()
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
        # Walk back one calendar day at a time; the bound leaves room for weekends and holidays.
        for _ in range(max(45, sessions_needed * 2 + 15)):
            if len(seen) >= sessions_needed:
                break
            iso = day.isoformat()
            if day.weekday() < 5 and iso not in official_holidays:
                if iso in complete:
                    seen.add(iso)
                else:
                    try:
                        # A truncated file has far fewer rows than its neighbours. A day must reach 98% of
                        # the next later verified session. The newest day has no later one, so it must
                        # reach 90% of the latest earlier session: loose enough for real listing changes,
                        # so that a genuine drop in listings cannot block this day and every day after it.
                        next_count_row = (
                            conn.execute(
                                "SELECT row_count,1 FROM eod_sessions WHERE complete=1 AND trade_date>? "
                                "ORDER BY trade_date LIMIT 1",
                                (iso,),
                            ).fetchone()
                            or conn.execute(
                                "SELECT row_count,0 FROM eod_sessions WHERE complete=1 AND trade_date<? "
                                "ORDER BY trade_date DESC LIMIT 1",
                                (iso,),
                            ).fetchone()
                        )
                        adjacent_minimum = (
                            int(next_count_row[0] * (0.98 if next_count_row[1] else 0.90))
                            if next_count_row
                            else MIN_EQ_ROWS
                        )
                        rows = fetch(day, adjacent_minimum)
                        # Today's file may be published late; try twice more before reporting it missing.
                        if not rows and day == today:
                            for attempt in range(2):
                                print(
                                    f"[EOD] today missing; retry {attempt + 1}/2 " f"in {retry_seconds:.0f}s"
                                )
                                time.sleep(retry_seconds)
                                rows = fetch(day, adjacent_minimum)
                                if rows:
                                    break
                        if not rows and day == today and before_deadline:
                            print(
                                f"[EOD] {iso} not published yet; a run after {TODAY_DEADLINE} IST must find it"
                            )
                        elif not rows:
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
                    # One second between downloads keeps the load on the NSE archive low.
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

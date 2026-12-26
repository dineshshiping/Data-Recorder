#!/usr/bin/env python3
"""Resumable download of public Upstox historical candles, daily and 1-minute, into one SQLite database.

Covers the Nifty 200 stocks (daily from about 2000), 10 major indices (daily from 1990) and every live
NSE future, index option and stock option; 1-minute candles start on 2022-01-03. No login needed;
standard library only (Python 3.9+). Commands: `python3 upstox_history.py run|stats` and
`sudo python3 upstox_history.py install|uninstall` (a systemd service plus a nightly 19:00 IST timer).
Data: history/market_history.db next to this script, or --db. Safety: each chunk commits together with
its progress row, a lock file allows one run per database, and the run stops before the disk fills.
"""

from __future__ import annotations  # allows `X | None` annotations on Python 3.9

import argparse
import collections
import csv
import datetime as dt
import fcntl
import gzip
import http.client
import io
import json
import os
import pwd
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# --- Settings ---

VERSION = "1.2"
API = "https://api.upstox.com/v3/historical-candle"
INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
NIFTY200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
HOLIDAYS_URL = "https://api.upstox.com/v2/market/holidays"
INTRADAY_API = "https://api.upstox.com/v3/historical-candle/intraday"
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) Data-Recorder-History/" + VERSION
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
MINUTE_START = dt.date(2022, 1, 1)  # first month with 1-minute data; its first session is 2022-01-03
DAILY_START = dt.date(1990, 1, 1)  # earliest daily request; index history begins in 1990
MARKET_CLOSE = dt.time(15, 45)  # IST; a session's candles count as final from this time on
GROUPS = ("equity", "index", "futures", "idxopt", "stkopt")
DERIVATIVES = ("futures", "idxopt", "stkopt")
INDEX_UNDERLYINGS = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"}
INDEX_KEYS = (
    "NSE_INDEX|Nifty 50",
    "NSE_INDEX|Nifty Bank",
    "NSE_INDEX|Nifty Fin Service",
    "NSE_INDEX|NIFTY MID SELECT",
    "NSE_INDEX|Nifty Next 50",
    "NSE_INDEX|Nifty 100",
    "NSE_INDEX|Nifty 200",
    "NSE_INDEX|Nifty 500",
    "NSE_INDEX|India VIX",
    "BSE_INDEX|SENSEX",
)
MAX_SLEEP_SEC = 120  # longest single back-off
WATCHDOG_SEC = 20 * 60  # more than a whole 8 x 120 s retry cycle, so only a real hang trips it
# A failed chunk is logged and skipped; this many consecutive failures stop the run.
MAX_CONSECUTIVE_FAILURES = 50
# Exit codes: 0 finished or stopped on request, 2 low disk, 3 database locked by another run,
# 4 too many consecutive failures.
EXIT_LOW_DISK, EXIT_LOCKED, EXIT_FAILING = 2, 3, 4
SERVICE = "upstox-history"
SYSTEMD_DIR = Path("/etc/systemd/system")


# --- Database Schema ---

# Candle `ts` is in Unix seconds; the v_candles_* views show it in IST. An instrument's uid is its
# instrument_key plus expiry, because the exchange reuses tokens for later contracts.
SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS instruments(
    id INTEGER PRIMARY KEY,
    uid TEXT NOT NULL UNIQUE,            -- instrument_key + expiry: exchange tokens are reused
    instrument_key TEXT NOT NULL,
    grp TEXT NOT NULL,
    segment TEXT, instrument_type TEXT, trading_symbol TEXT, name TEXT, isin TEXT,
    underlying TEXT, expiry TEXT, strike REAL, lot_size INTEGER
);
CREATE TABLE IF NOT EXISTS candles_1d(
    instrument_id INTEGER NOT NULL, ts INTEGER NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume INTEGER, oi INTEGER,
    PRIMARY KEY(instrument_id, ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS candles_1m(
    instrument_id INTEGER NOT NULL, ts INTEGER NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume INTEGER, oi INTEGER,
    PRIMARY KEY(instrument_id, ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS progress(
    instrument_id INTEGER NOT NULL, interval TEXT NOT NULL, chunk_start TEXT NOT NULL,
    chunk_end TEXT NOT NULL, rows INTEGER NOT NULL, complete INTEGER NOT NULL, fetched_at REAL NOT NULL,
    PRIMARY KEY(instrument_id, interval, chunk_start)
);
CREATE TABLE IF NOT EXISTS errors(
    instrument_id INTEGER NOT NULL, interval TEXT, chunk_start TEXT, message TEXT NOT NULL, at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE VIEW IF NOT EXISTS v_candles_1m AS
    SELECT i.trading_symbol, i.grp, i.expiry, datetime(c.ts, 'unixepoch', '+5 hours', '+30 minutes') AS ist,
           c.open, c.high, c.low, c.close, c.volume, c.oi
    FROM candles_1m c JOIN instruments i ON i.id = c.instrument_id;
CREATE VIEW IF NOT EXISTS v_candles_1d AS
    SELECT i.trading_symbol, i.grp, i.expiry, date(c.ts, 'unixepoch', '+5 hours', '+30 minutes') AS day,
           c.open, c.high, c.low, c.close, c.volume, c.oi
    FROM candles_1d c JOIN instruments i ON i.id = c.instrument_id;
"""


# --- Time and Trading Calendar ---


def log(message: str) -> None:
    print(f"{dt.datetime.now(IST):%Y-%m-%d %H:%M:%S} {message}", flush=True)


def now_ist() -> dt.datetime:
    return dt.datetime.now(IST)


def last_close_ts(now: dt.datetime | None = None) -> float:
    """Unix time of the most recent 15:45 IST mark; an open chunk fetched after it needs no refetch yet."""
    now = now or now_ist()
    close = now.replace(hour=MARKET_CLOSE.hour, minute=MARKET_CLOSE.minute, second=0, microsecond=0)
    if now < close:
        close -= dt.timedelta(days=1)
    return close.timestamp()


class Calendar:
    """NSE trading days: weekdays except the NSE trading holidays in the public Upstox holiday list."""

    def __init__(self, holidays: set[dt.date] | None = None) -> None:
        self.holidays = holidays or set()

    @classmethod
    def load(cls) -> "Calendar":
        try:
            body = json.loads(http_get(HOLIDAYS_URL))
            days = {
                dt.date.fromisoformat(d["date"])
                for d in body.get("data", [])
                if d.get("holiday_type") == "TRADING_HOLIDAY" and "NSE" in (d.get("closed_exchanges") or [])
            }
            return cls(days)
        except Exception as exc:  # weekends only is safe: an unknown holiday just costs extra requests
            log(f"[calendar] holiday list unavailable ({exc}); using weekends only")
            return cls()

    def is_trading(self, day: dt.date) -> bool:
        return day.weekday() < 5 and day not in self.holidays

    def last_on_or_before(self, day: dt.date) -> dt.date:
        while not self.is_trading(day):
            day -= dt.timedelta(days=1)
        return day

    def settled(self, now: dt.datetime, cap: dt.date | None = None) -> dt.date:
        """Newest trading day whose 15:45 IST mark has passed, capped at `cap` (an expiry) when given."""
        day = (
            now.date()
            if now.timetz().replace(tzinfo=None) >= MARKET_CLOSE
            else now.date() - dt.timedelta(days=1)
        )
        if cap is not None:
            day = min(day, cap)
        return self.last_on_or_before(day)


# --- Stop Handling and Rate Limit ---


class PermanentError(Exception):
    """An HTTP error that a retry cannot fix, such as an invalid date range."""


class StopRequested(Exception):
    """Raised inside waits after Ctrl+C or SIGTERM sets STOP, so the run unwinds cleanly."""

    pass


STOP = threading.Event()
# Monotonic time at which the last request attempt finished; the watchdog checks its age.
PROGRESS = {"at": time.monotonic()}


def touch_progress() -> None:
    PROGRESS["at"] = time.monotonic()


def sleep(seconds: float) -> None:
    """Sleep in steps of at most 1 s and raise StopRequested as soon as STOP is set."""
    end = time.monotonic() + seconds
    while not STOP.is_set():
        left = end - time.monotonic()
        if left <= 0:
            return
        time.sleep(min(left, 1.0))
    raise StopRequested


class RateLimiter:
    """Keeps a steady request pace below the Upstox caps of 50/s, 500/min and 2000 per 30 min."""

    # (window seconds, max requests). At 60/min a 30-minute window holds 1800 requests, under the
    # 2000 cap that would bind first, so the run never runs into a long forced pause.
    WINDOWS = ((1.0, 3), (60.0, 60), (1800.0, 1850))

    def __init__(self) -> None:
        self.calls: collections.deque[float] = collections.deque()

    def wait(self) -> None:
        while True:
            now = time.monotonic()
            while self.calls and now - self.calls[0] > 1800.0:
                self.calls.popleft()
            delay = 0.0
            for span, limit in self.WINDOWS:
                recent = [t for t in self.calls if now - t <= span]
                if len(recent) >= limit:
                    delay = max(delay, span - (now - recent[0]) + 0.01)
            if delay <= 0:
                self.calls.append(now)
                return
            sleep(min(delay, 5.0))


# --- HTTP Client ---


def http_get(url: str, timeout: float = 30.0) -> bytes:
    request = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read()


# Retryable errors: refused or reset connections, timeouts, DNS and TLS failures (OSError, which
# covers URLError and SSLError), broken or truncated bodies (HTTPException, including IncompleteRead)
# and malformed JSON or payloads (ValueError, KeyError, TypeError).
TRANSIENT = (OSError, http.client.HTTPException, ValueError, KeyError, TypeError)


class Client:
    """Upstox candle API client; every request goes through the rate limiter and the retry loop."""

    def __init__(self) -> None:
        self.limiter = RateLimiter()
        self.requests = 0

    def candles(self, key: str, unit: str, n: int, start: dt.date, end: dt.date) -> list[list]:
        # The V3 path puts the end date before the start date: .../to_date/from_date.
        return self.fetch(
            f"{API}/{urllib.parse.quote(key, safe='')}/{unit}/{n}/{end.isoformat()}/{start.isoformat()}"
        )

    def intraday(self, key: str) -> list[list]:
        """Today's 1-minute candles; this endpoint is authoritative for the current session."""
        return self.fetch(f"{INTRADAY_API}/{urllib.parse.quote(key, safe='')}/minutes/1")

    def fetch(self, url: str) -> list[list]:
        """Return the response's candle list, trying at most 8 times.

        HTTP 429 and 5xx wait for Retry-After or an exponential back-off, capped at MAX_SLEEP_SEC.
        HTTP 403 is retried 3 times as a brief CDN block; other HTTP errors raise PermanentError.
        Network and parse errors back off and retry. RuntimeError is raised when all 8 attempts fail.
        """
        last = "unknown"
        for attempt in range(8):
            self.limiter.wait()
            self.requests += 1
            try:
                body = json.loads(http_get(url))
                candles = body["data"]["candles"]
                if not isinstance(candles, list):
                    raise ValueError("candles is not a list")
                return candles
            except urllib.error.HTTPError as exc:
                try:
                    text = exc.read()[:300].decode(errors="replace")
                except Exception:
                    text = ""
                last = f"HTTP {exc.code} {text[:120]}"
                if exc.code == 429 or exc.code >= 500:
                    retry_after = (exc.headers or {}).get("Retry-After") or ""
                    wait = float(retry_after) if retry_after.strip().isdigit() else 5 * 2**attempt
                    sleep(min(wait, MAX_SLEEP_SEC))
                    continue
                if exc.code == 403 and attempt < 3:
                    sleep(30 * (attempt + 1))  # the CDN edge can block a client for a short while
                    continue
                raise PermanentError(f"HTTP {exc.code}: {text}") from exc
            except TRANSIENT as exc:
                last = f"{type(exc).__name__}: {exc}"
                sleep(min(MAX_SLEEP_SEC, 5 * 2**attempt))
            finally:
                touch_progress()  # a finished attempt, failed or not, proves the process is alive
        raise RuntimeError(f"gave up after 8 attempts ({last})")


def download(url: str, attempts: int = 4) -> bytes:
    """Fetch a large file (instrument list, Nifty 200 CSV): 120 s timeout, linear back-off between tries."""
    last: Exception | None = None
    for attempt in range(attempts):
        try:
            return http_get(url, timeout=120)
        except TRANSIENT as exc:
            last = exc
            sleep(10 * (attempt + 1))
    raise RuntimeError(f"download failed: {url}: {last}")


# --- Instrument Universe ---


def nifty200_symbols(cache: Path, symbols_file: str | None) -> set[str]:
    """Nifty 200 symbols from --symbols-file, else from NSE, else from the cached last good download.

    A list with fewer than 150 symbols counts as broken. The cache is written to a temporary file and
    renamed, so it always holds a complete list.
    """

    def parse(text: str) -> set[str]:
        symbols = {
            (r.get("Symbol") or r.get("symbol") or "").strip().upper()
            for r in csv.DictReader(io.StringIO(text))
        } - {""}
        if len(symbols) < 150:
            raise ValueError(f"only {len(symbols)} symbols")
        return symbols

    if symbols_file:
        return parse(Path(symbols_file).read_text(encoding="utf-8-sig"))
    try:
        text = download(NIFTY200_URL).decode("utf-8-sig")
        symbols = parse(text)
        temporary = cache.with_name(cache.name + ".tmp")
        temporary.write_text(text, encoding="utf-8")
        os.replace(temporary, cache)
        return symbols
    except StopRequested:
        raise
    except Exception as exc:
        if cache.exists():
            log(f"[universe] NSE Nifty 200 download failed ({exc}); using cached list {cache}")
            return parse(cache.read_text(encoding="utf-8"))
        raise RuntimeError(
            f"cannot get Nifty 200 list ({exc}); pass --symbols-file with a Symbol column"
        ) from exc


def expiry_date(item: dict) -> str | None:
    """Expiry as an ISO date in IST; the instrument list stores it as epoch milliseconds."""
    value = item.get("expiry")
    return dt.datetime.fromtimestamp(value / 1000, IST).date().isoformat() if value else None


def load_universe(
    groups: list[str], limit: int | None, cache_dir: Path, symbols_file: str | None
) -> list[dict]:
    """Instruments to fetch, in download order; `limit` keeps only the first N per group (for tests)."""
    instruments = json.load(gzip.open(io.BytesIO(download(INSTRUMENTS_URL))))
    cash: list[dict] = []
    derivatives: list[dict] = []

    def add(target: list, group: str, items) -> None:
        items = list(items)
        target.extend(dict(item, grp=group) for item in (items[:limit] if limit else items))

    fo = [i for i in instruments if i.get("segment") == "NSE_FO"]
    options = [i for i in fo if i.get("instrument_type") in ("CE", "PE")]
    order = lambda i: (i.get("expiry") or 0, i.get("underlying_symbol") or "", i.get("strike_price") or 0)
    for group in groups:
        if group == "equity":
            symbols = nifty200_symbols(cache_dir / "nifty200.csv", symbols_file)
            equities = {
                i["trading_symbol"]: i
                for i in instruments
                if i.get("segment") == "NSE_EQ" and i.get("instrument_type") == "EQ"
            }
            missing = sorted(symbols - set(equities))
            if missing:
                log(f"[universe] not on Upstox, skipped: {missing}")
            add(cash, "equity", (equities[s] for s in sorted(symbols & set(equities))))
        elif group == "index":
            by_key = {i["instrument_key"]: i for i in instruments}
            add(cash, "index", (by_key[k] for k in INDEX_KEYS if k in by_key))
        elif group == "futures":
            add(
                derivatives,
                "futures",
                sorted((i for i in fo if i.get("instrument_type") == "FUT"), key=order),
            )
        elif group == "idxopt":
            add(
                derivatives,
                "idxopt",
                sorted((i for i in options if i.get("underlying_symbol") in INDEX_UNDERLYINGS), key=order),
            )
        elif group == "stkopt":
            add(
                derivatives,
                "stkopt",
                sorted(
                    (i for i in options if i.get("underlying_symbol") not in INDEX_UNDERLYINGS), key=order
                ),
            )
    # The few cash instruments go first, then every derivative ordered by nearest expiry, so that a
    # contract about to expire is saved before it drops out of the live instrument list.
    rank = {g: n for n, g in enumerate(GROUPS)}
    derivatives.sort(
        key=lambda i: (
            i.get("expiry") or 0,
            rank[i["grp"]],
            i.get("underlying_symbol") or "",
            i.get("strike_price") or 0,
        )
    )
    return cash + derivatives


# --- Date Chunks ---


def month_chunks(start: dt.date, end: dt.date):
    """Yield (start, end, natural_end) per calendar month; an open chunk grows up to natural_end."""
    current = start.replace(day=1)
    while current <= end:
        following = (current.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
        natural = following - dt.timedelta(days=1)
        yield max(current, start), min(natural, end), natural
        current = following


def decade_chunks(start: dt.date, end: dt.date):
    """Yield (start, end, natural_end) blocks of up to ten calendar years, the Upstox daily range limit."""
    current = start
    while current <= end:
        natural = dt.date(current.year + 9, 12, 31)
        yield current, min(natural, end), natural
        current = natural + dt.timedelta(days=1)


def epoch(text: str) -> int:
    """Unix seconds of an Upstox candle timestamp (ISO text that includes its +05:30 offset)."""
    return int(dt.datetime.fromisoformat(text).timestamp())


# --- Storage ---


class Store:
    def __init__(self, path: Path) -> None:
        self.conn = sqlite3.connect(path, timeout=60)
        self.conn.executescript(SCHEMA)
        self.conn.execute("INSERT OR REPLACE INTO meta VALUES('version', ?)", (VERSION,))
        self.conn.commit()

    def instrument_id(self, i: dict) -> int:
        """Insert or update the instrument and return its row id; the key is instrument_key plus expiry."""
        expiry = expiry_date(i)
        uid = f"{i['instrument_key']}|{expiry or ''}"
        with self.conn:
            self.conn.execute(
                "INSERT INTO instruments(uid,instrument_key,grp,segment,instrument_type,trading_symbol,name,isin,"
                "underlying,expiry,strike,lot_size) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(uid) DO UPDATE SET grp=excluded.grp,trading_symbol=excluded.trading_symbol,"
                "name=excluded.name,lot_size=excluded.lot_size",
                (
                    uid,
                    i["instrument_key"],
                    i["grp"],
                    i.get("segment"),
                    i.get("instrument_type"),
                    i.get("trading_symbol"),
                    i.get("name"),
                    i.get("isin"),
                    i.get("underlying_symbol"),
                    expiry,
                    i.get("strike_price"),
                    i.get("lot_size"),
                ),
            )
        return self.conn.execute("SELECT id FROM instruments WHERE uid=?", (uid,)).fetchone()[0]

    def up_to_date(self, iid: int, interval: str, start: dt.date, final_after: float) -> bool:
        row = self.conn.execute(
            "SELECT complete, fetched_at FROM progress WHERE instrument_id=? AND interval=? AND chunk_start=?",
            (iid, interval, start.isoformat()),
        ).fetchone()
        # Up to date: the chunk is final, or it is open but was fetched after the latest 15:45 mark.
        return bool(row and (row[0] or row[1] >= final_after))

    def reopen_daily(self, iid: int) -> None:
        """Mark all daily chunks of the instrument as open and unfetched, so they are downloaded again."""
        with self.conn:
            self.conn.execute(
                "UPDATE progress SET complete=0, fetched_at=0 WHERE instrument_id=? AND interval='1d'", (iid,)
            )

    def first_day(self, iid: int) -> dt.date | None:
        ts = self.conn.execute("SELECT MIN(ts) FROM candles_1d WHERE instrument_id=?", (iid,)).fetchone()[0]
        return dt.datetime.fromtimestamp(ts, IST).date() if ts is not None else None

    def save(
        self, iid: int, interval: str, start: dt.date, end: dt.date, candles: list[list], complete: bool
    ) -> None:
        """Write the candles and the chunk's progress row in one transaction.

        A crash can therefore never leave a chunk marked as fetched without its candles. A missing
        volume or open interest is stored as 0.
        """
        table = "candles_1d" if interval == "1d" else "candles_1m"
        rows = [
            (iid, epoch(c[0]), c[1], c[2], c[3], c[4], int(c[5] or 0), int((c[6] if len(c) > 6 else 0) or 0))
            for c in candles
        ]
        with self.conn:
            self.conn.executemany(f"INSERT OR REPLACE INTO {table} VALUES(?,?,?,?,?,?,?,?)", rows)
            self.conn.execute(
                "INSERT OR REPLACE INTO progress VALUES(?,?,?,?,?,?,?)",
                (iid, interval, start.isoformat(), end.isoformat(), len(rows), int(complete), time.time()),
            )

    def error(self, iid: int, interval: str | None, start: dt.date, message: str) -> None:
        with self.conn:
            self.conn.execute(
                "INSERT INTO errors VALUES(?,?,?,?,?)",
                (iid, interval, start.isoformat(), message[:500], time.time()),
            )

    def reopen_gaps(self) -> int:
        """Reopen final minute months of equities and indices that miss minute candles on a trading day.

        A trading day here is a day since 2022 with a daily candle (with volume, for equities). The
        download loop then fetches the reopened months once more. Returns the number of reopened chunks.
        """
        months = self.conn.execute("""
            SELECT DISTINCT d.instrument_id, substr(date(d.ts,'unixepoch','+5 hours','+30 minutes'),1,7)||'-01'
            FROM candles_1d d
            JOIN instruments i ON i.id = d.instrument_id AND i.grp IN ('equity','index')
            WHERE d.ts >= strftime('%s','2022-01-01') AND (d.volume > 0 OR i.grp = 'index') AND NOT EXISTS (
                SELECT 1 FROM candles_1m m WHERE m.instrument_id=d.instrument_id
                  AND m.ts >= d.ts AND m.ts < d.ts + 86400)""").fetchall()
        reopened = 0
        with self.conn:
            for iid, month in months:
                cur = self.conn.execute(
                    "UPDATE progress SET complete=0, fetched_at=0 WHERE instrument_id=? AND interval='1m' "
                    "AND chunk_start>=? AND chunk_start<date(?, '+1 month') AND complete=1",
                    (iid, month, month),
                )
                reopened += cur.rowcount
        return reopened


# --- Download Loop ---


class Failures:
    """Counts failed chunks and raises TooManyFailures after MAX_CONSECUTIVE_FAILURES in a row."""

    def __init__(self) -> None:
        self.total = 0
        self.consecutive = 0

    def failed(self) -> None:
        self.total += 1
        self.consecutive += 1
        if self.consecutive >= MAX_CONSECUTIVE_FAILURES:
            raise TooManyFailures(f"{self.consecutive} consecutive failed chunks")

    def succeeded(self) -> None:
        self.consecutive = 0


class TooManyFailures(Exception):
    """The API or network keeps failing; the run exits with EXIT_FAILING and a later run resumes."""

    pass


def candle_days(candles: list[list]) -> set[dt.date]:
    return {dt.date.fromisoformat(c[0][:10]) for c in candles}


def fetch_chunks(
    store: Store, client: Client, inst: dict, iid: int, interval: str, chunks, ctx: dict, failures: Failures
) -> None:
    """Fetch the chunks that are not up to date; mark one final only when its data shows it is settled.

    L is the chunk's last possible trading day (month end, decade end or expiry) and T is the newest
    trading day whose 15:45 mark has passed. If L < T, the chunk is settled. If L == T, it is final
    only when the response has a candle on T; for a contract expiring today without one, the intraday
    endpoint decides, and no candles there means the contract did not trade. If L > T, the chunk stays
    open and is topped up after the next close. A failed chunk is recorded in `errors` and skipped.
    """
    unit = "days" if interval == "1d" else "minutes"
    cal, settled, expiry = ctx["calendar"], ctx["settled"], ctx["expiry"]
    for start, end, natural_end in chunks:
        if STOP.is_set():
            raise StopRequested
        if store.up_to_date(iid, interval, start, ctx["final_after"]):
            continue
        try:
            candles = client.candles(inst["instrument_key"], unit, 1, start, end)
            last = cal.last_on_or_before(min(natural_end, expiry) if expiry else natural_end)
            final = last < settled or (last == settled and settled in candle_days(candles))
            if (
                not final
                and interval == "1m"
                and expiry is not None
                and last == settled == expiry
                and settled == ctx["today"]
            ):
                # Store the historical candles first, so they are kept if the intraday call fails.
                store.save(iid, interval, start, end, candles, complete=False)
                extra = [
                    c
                    for c in client.intraday(inst["instrument_key"])
                    if dt.date.fromisoformat(c[0][:10]) == settled
                ]
                candles = candles + extra
                # The intraday answer settles the expiry session, traded or not, while the clock is
                # still on that day. After midnight an empty answer may only mean "next day": the chunk
                # then stays open, and `stats` lists the contract as missing its final day.
                final = bool(extra) or ctx.get("wall_date", settled) == settled
        except (PermanentError, RuntimeError) as exc:
            store.error(iid, interval, start, str(exc))
            log(f"[skip] {inst['trading_symbol']} {interval} {start}: {str(exc)[:160]}")
            failures.failed()
            continue
        store.save(iid, interval, start, end, candles, complete=final)
        failures.succeeded()


def fetch_instrument(
    store: Store,
    client: Client,
    calendar: Calendar,
    inst: dict,
    iid: int,
    failures: Failures,
    now: dt.datetime | None = None,
) -> None:
    """Fetch daily and 1-minute chunks of one instrument.

    `now` is the run's start time. Using it for every instrument keeps a run that passes midnight
    (late start, catch-up after reboot, long back-off) on the session it started for, so contracts
    that expired that day still get their final update.
    """
    now = now or now_ist()
    raw_expiry = expiry_date(inst)
    expiry = dt.date.fromisoformat(raw_expiry) if raw_expiry else None
    ctx = {
        "calendar": calendar,
        "today": now.date(),
        "final_after": last_close_ts(now),
        "expiry": expiry,
        "settled": calendar.settled(now, expiry),
        "wall_date": now_ist().date(),
    }
    end = min(now.date(), expiry) if expiry else now.date()
    derivative = inst["grp"] in DERIVATIVES
    # Daily candles come first: they give the first trading day, so minute months before it are never
    # requested. A derivative's daily candles are fetched when it is first seen and once more, settled,
    # on the evening of its expiry. Stock options skip that refresh, because about 37k requests in one
    # night would exceed the rate limit.
    refresh_daily = (
        not derivative
        or store.first_day(iid) is None
        or (inst["grp"] in ("futures", "idxopt") and expiry == ctx["settled"] == now.date())
    )
    if refresh_daily:
        if derivative:
            store.reopen_daily(iid)
        fetch_chunks(
            store,
            client,
            inst,
            iid,
            "1d",
            decade_chunks(MINUTE_START if derivative else DAILY_START, end),
            ctx,
            failures,
        )
    first = store.first_day(iid)
    if first is not None:
        fetch_chunks(
            store, client, inst, iid, "1m", month_chunks(max(first, MINUTE_START), end), ctx, failures
        )


# --- Run Command ---


def start_watchdog() -> None:
    """Re-exec the process with the same arguments if no request attempt finishes for WATCHDOG_SEC."""

    def watch() -> None:
        while not STOP.wait(30):
            if time.monotonic() - PROGRESS["at"] > WATCHDOG_SEC:
                log(f"[watchdog] no request completed for {WATCHDOG_SEC // 60} minutes; restarting")
                sys.stdout.flush()
                # Python opens files close-on-exec, so exec frees the lock; committed chunks are kept.
                os.execv(sys.executable, [sys.executable, *sys.argv])

    threading.Thread(target=watch, name="watchdog", daemon=True).start()


def acquire_lock(db_path: Path):
    """Hold an exclusive flock on `<db>.lock` while the process lives, so only one run writes the database.

    Exits with EXIT_LOCKED when another run already holds it.
    """
    handle = open(str(db_path) + ".lock", "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        log(f"[stop] another download is already using {db_path}")
        sys.exit(EXIT_LOCKED)
    return handle


def free_gb(path: Path) -> float:
    return shutil.disk_usage(path).free / 1024**3


def cmd_run(args) -> int:
    db_path = Path(args.db).resolve()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if free_gb(db_path.parent) < args.min_free_gb:
        log(
            f"[stop] only {free_gb(db_path.parent):.1f} GB free (minimum {args.min_free_gb}); free space and rerun"
        )
        return EXIT_LOW_DISK
    lock = acquire_lock(db_path)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: (STOP.set(), log("[stop] finishing current request, then exiting")))
    store, client, failures = Store(db_path), Client(), Failures()
    touch_progress()
    start_watchdog()
    try:
        calendar = Calendar.load()
        # One reference time for the whole run, so a run that passes midnight keeps its session.
        run_now = now_ist()
        settled = calendar.settled(run_now)
        # The sync marker records the settled session after a full run without skipped chunks, so a
        # night with no new session (weekend or holiday) ends here at once.
        sync_key = "synced:" + ",".join(sorted(args.groups))
        synced = store.conn.execute("SELECT value FROM meta WHERE key=?", (sync_key,)).fetchone()
        if synced and synced[0] == settled.isoformat() and not args.limit and not args.refetch_gaps:
            log(
                f"[up-to-date] already synced through the {settled} session; nothing new until the next close"
            )
            return 0
        if args.refetch_gaps:
            log(f"[gaps] reopened {store.reopen_gaps()} minute months with missing trading days")
        universe = load_universe(args.groups, args.limit, db_path.parent, args.symbols_file)
        counts = dict(collections.Counter(i["grp"] for i in universe))
        log(f"[universe] {len(universe)} instruments {counts}; database {db_path}")
        started = time.time()
        for n, inst in enumerate(universe, 1):
            if free_gb(db_path.parent) < args.min_free_gb:
                log(f"[stop] only {free_gb(db_path.parent):.1f} GB free; free space and rerun to resume")
                return EXIT_LOW_DISK
            iid = store.instrument_id(inst)
            try:
                fetch_instrument(store, client, calendar, inst, iid, failures, now=run_now)
            except (StopRequested, TooManyFailures):
                raise
            except Exception as exc:  # a single broken instrument must not end a run that lasts days
                store.error(iid, None, now_ist().date(), f"{type(exc).__name__}: {exc}")
                log(f"[error] {inst['trading_symbol']}: {exc}")
                failures.failed()
            if n % 25 == 0 or n == len(universe):
                elapsed = max(time.time() - started, 1)
                eta_h = (len(universe) - n) * elapsed / n / 3600
                log(
                    f"[{n}/{len(universe)}] {inst['grp']:<7} {inst['trading_symbol']:<28} "
                    f"requests={client.requests} skipped_chunks={failures.total} "
                    f"db={db_path.stat().st_size / 1024 ** 3:.2f}GB eta={eta_h:.1f}h"
                )
        log(f"[done] {len(universe)} instruments; {failures.total} chunks skipped (retried next run)")
        if failures.total == 0 and not args.limit:
            with store.conn:
                store.conn.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (sync_key, settled.isoformat()))
        print_stats(store.conn)
        return 0
    except StopRequested:
        log("[stop] stopped cleanly; run the same command again to resume")
        return 0
    except TooManyFailures as exc:
        log(f"[stop] {exc}: the API or network is failing; check connectivity, the run resumes later")
        return EXIT_FAILING
    finally:
        STOP.set()
        store.conn.close()
        lock.close()


# --- Stats ---


def print_stats(conn: sqlite3.Connection) -> None:
    """Print counts per group, chunks still failing, expired contracts with open minute chunks and gaps."""
    print("group     instruments  with_1m  daily_rows    minute_rows    first_day   last_minute (IST)")
    for row in conn.execute("""
        SELECT i.grp, COUNT(*),
               SUM(EXISTS(SELECT 1 FROM candles_1m m WHERE m.instrument_id=i.id)),
               (SELECT COUNT(*) FROM candles_1d d JOIN instruments x ON x.id=d.instrument_id WHERE x.grp=i.grp),
               (SELECT COUNT(*) FROM candles_1m m JOIN instruments x ON x.id=m.instrument_id WHERE x.grp=i.grp),
               (SELECT date(MIN(ts),'unixepoch','+5 hours','+30 minutes') FROM candles_1d d
                  JOIN instruments x ON x.id=d.instrument_id WHERE x.grp=i.grp),
               (SELECT datetime(MAX(ts),'unixepoch','+5 hours','+30 minutes') FROM candles_1m m
                  JOIN instruments x ON x.id=m.instrument_id WHERE x.grp=i.grp)
        FROM instruments i GROUP BY i.grp ORDER BY i.grp"""):
        grp, n, with_m, d1, m1, first, last = row
        print(f"{grp:<9} {n:>11,} {with_m or 0:>8,} {d1:>11,} {m1:>14,}    {first or '-':<10}  {last or '-'}")
    open_errors = conn.execute("""
        SELECT COUNT(*) FROM (SELECT DISTINCT e.instrument_id, e.interval, e.chunk_start FROM errors e
        WHERE NOT EXISTS (SELECT 1 FROM progress p WHERE p.instrument_id=e.instrument_id
          AND (e.interval IS NULL OR (p.interval=e.interval AND p.chunk_start=e.chunk_start))
          AND p.fetched_at > e.at))""").fetchone()[0]
    today = now_ist().date().isoformat()
    expired_open = conn.execute(
        """
        SELECT COUNT(DISTINCT i.id) FROM instruments i JOIN progress p ON p.instrument_id=i.id
        WHERE i.expiry < ? AND p.interval='1m' AND p.complete=0""",
        (today,),
    ).fetchone()[0]
    gaps = conn.execute("""
        SELECT COUNT(*) FROM candles_1d d JOIN instruments i ON i.id=d.instrument_id AND i.grp IN ('equity','index')
        WHERE d.ts >= strftime('%s','2022-01-01') AND (d.volume > 0 OR i.grp = 'index') AND NOT EXISTS (
            SELECT 1 FROM candles_1m m WHERE m.instrument_id=d.instrument_id AND m.ts >= d.ts AND m.ts < d.ts + 86400)
    """).fetchone()[0]
    print(f"chunks still failing (retried next run): {open_errors}")
    print(f"expired contracts missing their final days: {expired_open}")
    print(
        f"equity/index trading days without minute data: {gaps}"
        + ("  (run with --refetch-gaps to try them once more)" if gaps else "")
    )


def cmd_stats(args) -> int:
    path = Path(args.db)
    if not path.exists():
        sys.exit(f"{path} does not exist yet; run `python3 {Path(__file__).name} run` first")
    # Open read-only, so stats is safe while a download is running.
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
    except sqlite3.OperationalError as exc:
        text = str(exc).lower()
        if "readonly" not in text and "unable to open" not in text:
            raise
        # Without write access to the directory SQLite cannot create the WAL index (`-shm`), so fall
        # back to an immutable read of the main database file.
        conn.close()
        conn = sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)
        print("note: read without the WAL; data not yet checkpointed into the main file is not counted")
    try:
        print_stats(conn)
    except sqlite3.DatabaseError as exc:
        sys.exit(f"stats could not read {path} ({exc}); run it as the service user or after the download")
    print(f"database size: {path.stat().st_size / 1024 ** 3:.2f} GB")
    return 0


# --- Systemd Service ---


def systemd_quote(arg: str, command: bool = True) -> str:
    """Quote one unit-file value: `%` doubled, double quotes if it has whitespace, quotes or a backslash.

    `$` is doubled only for command lines (`command=True`, as in ExecStart=), where systemd expands
    variables; other settings such as ReadWritePaths= take it literally.
    """
    arg = arg.replace("%", "%%")
    if command:
        arg = arg.replace("$", "$$")
    if any(c in arg for c in " \t\"'\\"):
        arg = '"' + arg.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return arg


def safe_chown(path: Path, uid: int, gid: int) -> None:
    """Change the owner of a regular file or directory without following symlinks; exit on anything else.

    Symlinks, other file types and files with extra hard links are refused, because the service account
    could plant one to aim root's chown at a file it must not own.
    """
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) or not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
        sys.exit(f"refusing to change ownership of {path}: not a regular file or directory")
    if stat.S_ISREG(info.st_mode) and info.st_nlink > 1:
        sys.exit(f"refusing to change ownership of {path}: it has other hard links")
    os.lchown(path, uid, gid)


def cmd_install(args) -> int:
    """Install the systemd service and nightly timer; the service runs `run` as the non-root --user."""
    if os.geteuid() != 0:
        sys.exit("install needs root: sudo python3 upstox_history.py install --user <account> --start")
    try:
        account = pwd.getpwnam(args.user)
    except KeyError:
        sys.exit(f"user {args.user!r} does not exist (create it with: sudo useradd -m {args.user})")
    if account.pw_uid == 0:
        sys.exit("run the downloader as a normal account, not root")
    script = Path(__file__).resolve()
    python = Path(args.python)
    if not python.is_absolute() or not os.access(python, os.X_OK):
        sys.exit(f"--python must be an absolute path to an executable interpreter, got {python}")
    requested = Path(os.path.abspath(args.db))
    # The service account controls the database directory and file, so a symlink at either could
    # make root hand it a path it must not own. Symlinks further up belong to the system and are allowed.
    for part in (requested, requested.parent):
        if os.path.islink(part):
            sys.exit(f"refusing to install: {part} is a symlink; use a real directory for --db")
    db_path = Path(os.path.realpath(requested.parent)) / requested.name
    # Before writing any unit, check that the service user can run this exact interpreter and script.
    runner = shutil.which("setpriv")
    if runner:
        cmd = [runner, f"--reuid={account.pw_uid}", f"--regid={account.pw_gid}", "--init-groups"]
    elif shutil.which("runuser"):
        cmd = [shutil.which("runuser"), "-u", account.pw_name, "--"]
    else:
        cmd = None
        print("warning: neither setpriv nor runuser found; skipping the service-user access check")
    if cmd:
        probe = subprocess.run([*cmd, str(python), str(script), "--help"], capture_output=True, text=True)
        if probe.returncode != 0:
            sys.exit(
                f"{args.user} cannot run {python} {script}:\n{probe.stderr.strip()[:500]}\n"
                "make the repository readable by that user, or pass another --python"
            )
    # Give the service account only the database directory and this tool's own files inside it.
    db_path.parent.mkdir(parents=True, exist_ok=True)
    safe_chown(db_path.parent, account.pw_uid, account.pw_gid)
    os.chmod(db_path.parent, 0o750)
    for path in (
        db_path,
        Path(f"{db_path}-wal"),
        Path(f"{db_path}-shm"),
        Path(f"{db_path}.lock"),
        db_path.parent / "nifty200.csv",
    ):
        if os.path.lexists(path):
            safe_chown(path, account.pw_uid, account.pw_gid)
    # ProtectSystem=strict makes the whole file system read-only for the service except the
    # database directory listed in ReadWritePaths=.
    exec_start = " ".join(
        systemd_quote(str(a))
        for a in (python, "-u", script, "run", "--db", db_path, "--groups", *args.groups)
    )
    unit = f"""[Unit]
Description=Upstox history downloader (daily + 1-minute, resumable)
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=6h
StartLimitBurst=6

[Service]
Type=simple
User={account.pw_name}
WorkingDirectory={db_path.parent}
ExecStart={exec_start}
Restart=on-failure
RestartSec=300
# Low disk / another run active: retrying would not help, wait for the next timer run.
RestartPreventExitStatus={EXIT_LOW_DISK} {EXIT_LOCKED}
Nice=10
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths={systemd_quote(str(db_path.parent), command=False)}
"""
    timer = """[Unit]
Description=Nightly Upstox history top-up

[Timer]
OnCalendar=*-*-* 19:00:00 Asia/Kolkata
Persistent=true

[Install]
WantedBy=timers.target
"""
    (SYSTEMD_DIR / f"{SERVICE}.service").write_text(unit)
    (SYSTEMD_DIR / f"{SERVICE}.timer").write_text(timer)
    subprocess.run(["systemctl", "daemon-reload"], check=True)
    subprocess.run(["systemctl", "enable", "--now", f"{SERVICE}.timer"], check=True)
    if args.start:
        subprocess.run(["systemctl", "start", "--no-block", f"{SERVICE}.service"], check=True)
    print(f"installed {SERVICE}.service and nightly {SERVICE}.timer (19:00 IST)")
    print(f"database: {db_path}")
    print(f"progress: journalctl -u {SERVICE} -f      summary: {python} {script} stats --db {db_path}")
    return 0


def cmd_uninstall(_args) -> int:
    """Stop and remove the service and timer; the database stays in place."""
    if os.geteuid() != 0:
        sys.exit("uninstall needs root")
    for name in (f"{SERVICE}.timer", f"{SERVICE}.service"):
        subprocess.run(["systemctl", "disable", "--now", name], check=False)
        (SYSTEMD_DIR / name).unlink(missing_ok=True)
    subprocess.run(["systemctl", "daemon-reload"], check=False)
    print("service and timer removed; the database was kept")
    return 0


# --- Command Line ---


def main(argv: list[str] | None = None) -> int:
    if sys.version_info < (3, 9):
        sys.exit("Python 3.9 or newer is required")
    # The module docstring doubles as the --help text.
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command")
    default_db = str(Path(__file__).resolve().parent / "history" / "market_history.db")
    default_python = (
        "/usr/bin/python3"
        if Path("/usr/bin/python3").exists()
        else (shutil.which("python3") or sys.executable)
    )
    for name in ("run", "stats", "install", "uninstall"):
        p = sub.add_parser(name)
        p.add_argument("--db", default=default_db, help=f"SQLite file (default {default_db})")
        if name in ("run", "install"):
            p.add_argument(
                "--groups", nargs="+", choices=GROUPS, default=list(GROUPS), help="default: all groups"
            )
        if name == "run":
            p.add_argument("--limit", type=int, help="only the first N instruments per group (testing)")
            p.add_argument("--min-free-gb", type=float, default=5.0)
            p.add_argument("--symbols-file", help="CSV with a Symbol column instead of downloading Nifty 200")
            p.add_argument(
                "--refetch-gaps",
                action="store_true",
                help="refetch minute months that have trading days without minute candles",
            )
        if name == "install":
            p.add_argument("--user", required=True, help="normal account that will own the database")
            p.add_argument(
                "--python", default=default_python, help=f"interpreter for the service ({default_python})"
            )
            p.add_argument("--start", action="store_true", help="start the full download now")
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 0
    return {"run": cmd_run, "stats": cmd_stats, "install": cmd_install, "uninstall": cmd_uninstall}[
        args.command
    ](args)


if __name__ == "__main__":
    sys.exit(main())

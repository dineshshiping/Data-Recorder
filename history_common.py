#!/usr/bin/env python3
"""Broker-independent historical candle downloader: one interface, one resumable download loop.

A broker module (angelone_history.py, upstox_history.py, ...) subclasses HistoryBroker and supplies
only what is broker-specific: login, the instrument master, one candle request, how its errors map onto
the common ones, its rate limit and how many days one request may cover. Everything else lives here and
is the same for every broker: instrument selection (symbols, Nifty 200, indices, futures and options),
the trading calendar, date chunks, rate limiting, retries, re-login, duplicate-free SQLite storage,
resume, stats, gap refetch, the Parquet export and the systemd service.

Each broker keeps its own files under history/<broker>/ (database, lock, instrument cache, Parquet),
and its database refuses to open for another broker, so data from two brokers never mixes.

Run a broker module directly (`python3 angelone_history.py run ...`) or through this file
(`python3 history_common.py --broker angelone run ...`). A new broker is one new file named
<broker>_history.py that defines `BROKER = <its HistoryBroker subclass>`; nothing here changes.
"""

from __future__ import annotations

import abc
import argparse
import dataclasses
import datetime as dt
import fcntl
import hashlib
import http.client
import importlib
import json
import math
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
import urllib.request
from pathlib import Path

# --- Settings ---

VERSION = "2.0"
BASE = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = BASE / "history"
HOLIDAY_FILE = BASE / "data" / "nse_holidays.txt"  # the list the recorders use
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
MARKET_CLOSE = dt.time(15, 45)  # IST; a session's candles count as final from this time on
SCHEMA_VERSION = "2"
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) Data-Recorder-History/" + VERSION
NIFTY200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
# Chunks are fixed date windows counted from this month, so a rerun asks for exactly the same windows
# and finds them in `progress`.
CHUNK_ANCHOR = dt.date(2000, 1, 1)
MAX_ATTEMPTS = 8  # per request; temporary errors back off 5, 10, 20 ... seconds, capped below
MAX_BACKOFF_SEC = 120
MAX_PENALTY_SEC = 30  # most extra spacing the rate limiter adds after "too many requests" answers
WATCHDOG_SEC = 20 * 60  # longer than a whole 8 x 120 s retry cycle, so only a real hang trips it
MAX_RELOGINS = 10  # per run; a session that keeps expiring is a broker problem, not ours to hammer
MAX_CONSECUTIVE_FAILURES = 50  # failed chunks in a row that stop the run
MAX_INSTRUMENT_FAILURES = 5  # failed chunks in a row after which the rest of one instrument waits
# Walking back in time, this many days without a single candle means the broker has nothing older.
# It must exceed any trading suspension worth bridging.
EMPTY_DAYS_TO_STOP = 365
# Exit codes: 0 finished or stopped on request, 2 low disk, 3 database locked by another run,
# 4 too many consecutive failures, 78 login refused (fix the credentials; never retried).
EXIT_LOW_DISK, EXIT_LOCKED, EXIT_FAILING, EXIT_LOGIN_REFUSED = 2, 3, 4, 78
SYSTEMD_DIR = Path("/etc/systemd/system")

# Canonical timeframe names and their length in seconds. A broker lists the ones it supports.
TIMEFRAMES = {"1m": 60, "3m": 180, "5m": 300, "10m": 600, "15m": 900, "30m": 1800, "1h": 3600, "1d": 86400}
# Instrument groups that --groups selects. equity is the Nifty 200 (or --symbols-file); index is the
# broker's default index list; the derivative groups take every live contract of the broker.
GROUPS = ("equity", "index", "futures", "idxopt", "stkopt")
DERIVATIVE_GROUPS = ("futures", "idxopt", "stkopt")
DERIVATIVE_KINDS = ("FUT", "CE", "PE")
INDEX_UNDERLYINGS = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"}


# --- Logging, Stop and Watchdog ---


def log(message: str) -> None:
    text = " ".join(str(message).splitlines())  # one journal line per message, even for a multi-line error
    print(f"{dt.datetime.now(IST):%Y-%m-%d %H:%M:%S} {text}", flush=True)


def now_ist() -> dt.datetime:
    return dt.datetime.now(IST)


class StopRequested(Exception):
    """Raised inside waits after Ctrl+C or SIGTERM sets STOP, so the run unwinds cleanly."""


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


class TooManyFailures(Exception):
    """The API or network keeps failing; the run exits with EXIT_FAILING and a later run resumes."""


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


# --- Trading Calendar ---


def last_close_ts(now: dt.datetime | None = None) -> float:
    """Unix time of the most recent 15:45 IST mark; an open chunk fetched after it needs no refetch yet."""
    now = now or now_ist()
    close = now.replace(hour=MARKET_CLOSE.hour, minute=MARKET_CLOSE.minute, second=0, microsecond=0)
    if now < close:
        close -= dt.timedelta(days=1)
    return close.timestamp()


def read_holiday_file(path: Path = HOLIDAY_FILE) -> set[dt.date]:
    """Dates in data/nse_holidays.txt: one YYYY-MM-DD per line, `#` comments, an optional BOM."""
    days = set()
    if path.is_file():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            text = line.split("#", 1)[0].strip()
            try:
                days.add(dt.date.fromisoformat(text))
            except ValueError:
                pass
    return days


class Calendar:
    """NSE trading days: weekdays except the listed holidays."""

    def __init__(self, holidays: set[dt.date] | None = None) -> None:
        self.holidays = holidays or set()

    def is_trading(self, day: dt.date) -> bool:
        return day.weekday() < 5 and day not in self.holidays

    def last_on_or_before(self, day: dt.date) -> dt.date:
        while not self.is_trading(day):
            day -= dt.timedelta(days=1)
        return day

    def settled(self, now: dt.datetime, cap: dt.date | None = None) -> dt.date:
        """Newest trading day whose 15:45 IST mark has passed, capped at `cap` (an expiry) when given."""
        after_close = now.timetz().replace(tzinfo=None) >= MARKET_CLOSE
        day = now.date() if after_close else now.date() - dt.timedelta(days=1)
        if cap is not None:
            day = min(day, cap)
        return self.last_on_or_before(day)


# --- Rate Limit ---


@dataclasses.dataclass(frozen=True)
class RateLimit:
    """Request limits of one broker's candle API: (window seconds, max requests) pairs of any length.

    `min_gap_sec` spaces requests evenly. Left at 0 it is derived from the tightest window, so a run
    settles into a steady pace instead of bursting into a window and then waiting it out.
    """

    windows: tuple[tuple[float, int], ...] = ()
    min_gap_sec: float = 0.0

    def gap(self) -> float:
        derived = max((span / limit for span, limit in self.windows), default=0.0)
        return max(self.min_gap_sec, derived)

    def with_env(self, broker: str) -> "RateLimit":
        """Override from <BROKER>_HISTORY_RATE_LIMIT ("1:3,60:150,3600:4500") and _MIN_GAP_SEC."""
        prefix = f"{broker.upper()}_HISTORY_"
        result = self
        raw = os.getenv(prefix + "RATE_LIMIT", "").strip()
        if raw:
            try:
                windows = tuple(
                    (float(span), int(limit)) for span, limit in (part.split(":") for part in raw.split(","))
                )
                if not windows or any(
                    not math.isfinite(span) or span <= 0 or limit <= 0 for span, limit in windows
                ):
                    raise ValueError
            except ValueError as exc:
                hint = f"{prefix}RATE_LIMIT must look like 1:3,60:150,3600:4500; got {raw!r}"
                raise SystemExit(hint) from exc
            result = dataclasses.replace(result, windows=windows)
        gap = os.getenv(prefix + "MIN_GAP_SEC", "").strip()
        if gap:
            try:
                seconds = float(gap)
                if not math.isfinite(seconds) or seconds < 0:
                    raise ValueError
            except ValueError as exc:
                raise SystemExit(f"{prefix}MIN_GAP_SEC must be 0 or more seconds; got {gap!r}") from exc
            result = dataclasses.replace(result, min_gap_sec=seconds)
        return result


class RateLimiter:
    """Sliding-window limiter for one broker; each broker gets its own instance and its own limits."""

    def __init__(self, limit: RateLimit) -> None:
        self.windows = list(limit.windows)
        self.gap = limit.gap()
        # Calls are kept as long as any rule can still need them: the longest window, or the spacing
        # (gap plus the largest penalty) when that is longer.
        self.longest = max(max((span for span, _ in self.windows), default=0.0), self.gap + MAX_PENALTY_SEC)
        # Extra spacing learned from "too many requests" answers. Brokers often throttle below their
        # published caps (a shared cloud IP, a busy hour); without this every request after a back-off
        # would hit the limit again at full pace.
        self.penalty = 0.0
        self.calls: list[float] = []

    def slow_down(self) -> None:
        """The broker said too many requests: double the extra spacing, up to MAX_PENALTY_SEC."""
        self.penalty = min(MAX_PENALTY_SEC, max(self.penalty * 2, self.gap, 1.0))

    def speed_up(self) -> None:
        """A request went through: let the extra spacing shrink slowly back towards the configured pace."""
        self.penalty = self.penalty * 0.9 if self.penalty > 0.05 else 0.0

    def wait(self) -> None:
        while True:
            now = time.monotonic()
            self.calls = [t for t in self.calls if now - t < self.longest]
            delay = self.gap + self.penalty - (now - self.calls[-1]) if self.calls else 0.0
            for span, limit in self.windows:
                recent = [t for t in self.calls if now - t < span]
                if len(recent) >= limit:
                    delay = max(delay, span - (now - recent[0]))
            if delay <= 0:
                self.calls.append(now)
                return
            touch_progress()  # waiting for the limit is progress too; keeps the watchdog quiet
            sleep(min(delay + 0.01, 5.0))


# --- Errors ---


class TemporaryError(Exception):
    """A network fault, server error or unreadable answer; the request is retried with back-off."""


class RateLimited(TemporaryError):
    """The broker says too many requests; retried after `retry_after` seconds when it gives one."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class SessionExpired(Exception):
    """The login session is no longer valid; the downloader logs in again and repeats the request."""


class PermanentError(Exception):
    """The broker rejects this request itself (bad token, bad range); the chunk is skipped this run."""


class LoginRefused(Exception):
    """The broker refused the credentials. The run stops with EXIT_LOGIN_REFUSED, so a wrong PIN is
    never retried until the account locks."""


# --- Broker Interface ---


@dataclasses.dataclass(frozen=True)
class Instrument:
    """One instrument as a broker knows it. `token` is the broker's own id for it.

    kind is EQ, INDEX, FUT, CE or PE. Derivatives also carry expiry (ISO date), underlying, strike
    and lot size. A broker can reuse a token for a later contract, so (exchange, token, expiry) is
    the identity.
    """

    exchange: str  # NSE, BSE, NFO, ...
    symbol: str  # RELIANCE, NIFTY 200, SBIN FUT 29 DEC 26 (uppercase)
    kind: str
    token: str
    name: str = ""
    expiry: str = ""
    underlying: str = ""
    strike: float | None = None
    lot_size: int | None = None

    @property
    def derivative(self) -> bool:
        return self.kind in DERIVATIVE_KINDS

    @property
    def expiry_date(self) -> dt.date | None:
        return dt.date.fromisoformat(self.expiry) if self.expiry else None

    @property
    def group(self) -> str:
        if self.kind == "FUT":
            return "futures"
        if self.kind in ("CE", "PE"):
            return "idxopt" if self.underlying.upper() in INDEX_UNDERLYINGS else "stkopt"
        return "index" if self.kind == "INDEX" else "equity"


# One candle: start time in Unix seconds, open, high, low, close, volume, open interest (0 if none).
Candle = tuple


class HistoryBroker(abc.ABC):
    """What a broker module provides. Subclass it, fill in the class attributes and the methods.

    Class attributes:
      name                 lowercase id, also the folder and database name (angelone, upstox, ...)
      label                display name
      rate_limit           default RateLimit; .env can override it (RateLimit.with_env)
      chunks               {timeframe: ("days", n) or ("months", n)}: what one request may cover;
                           its keys are the supported timeframes
      earliest             {timeframe: date}: no request goes before it ("*" is the fallback)
      default_indices      the `index` group: index tokens, symbols or names
      derivative_exchanges where the futures and options groups come from
    """

    name: str = ""
    label: str = ""
    rate_limit: RateLimit = RateLimit()
    chunks: dict[str, tuple[str, int]] = {}
    earliest: dict[str, dt.date] = {"*": dt.date(2000, 1, 1)}
    default_indices: tuple[str, ...] = ()
    derivative_exchanges: tuple[str, ...] = ("NFO",)

    def __init__(self, options: argparse.Namespace | None = None) -> None:
        self.options = options or argparse.Namespace()

    # Required.

    @abc.abstractmethod
    def login(self) -> None:
        """Log in, or log in again after SessionExpired. Raise LoginRefused for refused credentials."""

    @abc.abstractmethod
    def instrument_master(self) -> list[Instrument]:
        """Every instrument this broker can serve history for."""

    @abc.abstractmethod
    def fetch(self, instrument: Instrument, timeframe: str, start: dt.date, end: dt.date) -> list[Candle]:
        """Candles from `start` 00:00 to `end` 23:59 IST, both days inclusive; [] when there are none.

        Raise RateLimited, TemporaryError, SessionExpired or PermanentError; any other exception
        counts as temporary.
        """

    # Optional; the defaults suit most brokers.

    def fetch_today(self, instrument: Instrument, timeframe: str) -> list[Candle] | None:
        """Candles of the current session from an intraday endpoint, or None if the broker has none.

        Used on an expiry evening, so a contract's last session is saved before it leaves the master.
        """
        return None

    def holidays(self) -> set[dt.date]:
        """Extra trading holidays the broker publishes (data/nse_holidays.txt is always added)."""
        return set()

    def earliest_for(self, instrument: Instrument, timeframe: str) -> dt.date:
        """No request goes before this date. A derivative also never trades more than five years before
        its expiry, which saves an empty request per contract."""
        day = self.earliest.get(timeframe, self.earliest.get("*", dt.date(2000, 1, 1)))
        expiry = instrument.expiry_date
        return max(day, expiry - dt.timedelta(days=5 * 366)) if expiry else day

    def adjust_intraday(
        self, instrument: Instrument, timeframe: str, candles: list, daily: dict[dt.date, tuple[int, int]]
    ) -> list:
        """Correct intraday candles with the same days' daily candles, `daily` = {day: (volume, oi)}.

        The daily candles are already stored when this runs. The default changes nothing; a broker whose
        intraday numbers are less exact than its daily ones (Upstox's 32-bit OI) fixes them here.
        """
        return candles

    def refresh_daily(
        self, instrument: Instrument, has_daily: bool, expiry_evening: bool, latest_oi: int = 0
    ) -> bool:
        """Whether a run asks for the instrument's daily candles again.

        Equities and indices: every run (one request tops up the open window). A derivative: when it is
        first seen, and once more, settled, on the evening of its expiry. `latest_oi` is the open
        interest of its newest stored candle, for brokers that need fresh daily OI (see Upstox).
        """
        return not instrument.derivative or not has_daily or expiry_evening

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        """Add broker-wide command-line options (for example the .env key prefix)."""

    def service_arguments(self) -> list[str]:
        """Broker-wide options to repeat in the systemd service command line."""
        return []

    @classmethod
    def add_commands(cls, sub) -> dict:
        """Add broker-only subcommands; return {name: function(broker, args, paths) -> exit code}."""
        return {}


def load_broker(name: str) -> type[HistoryBroker]:
    """The HistoryBroker class of <name>_history.py, which must define BROKER."""
    module_name = f"{name}_history"
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name == module_name:
            raise SystemExit(f"no broker module {module_name}.py next to history_common.py") from exc
        raise
    broker = getattr(module, "BROKER", None)
    if not (isinstance(broker, type) and issubclass(broker, HistoryBroker)):
        raise SystemExit(f"{module_name}.py does not define BROKER as a history_common.HistoryBroker")
    return broker


# --- HTTP Helpers (for brokers that use plain HTTPS) ---


def http_get(url: str, timeout: float = 30.0, headers: dict | None = None) -> bytes:
    request = urllib.request.Request(
        url, headers={"Accept": "application/json", "User-Agent": USER_AGENT, **(headers or {})}
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read()


# Network faults (OSError covers URLError, timeouts and TLS), broken bodies and malformed payloads.
TRANSIENT = (OSError, ValueError, KeyError, TypeError, http.client.HTTPException)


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


# --- Instrument Selection ---


def nifty200_symbols(cache: Path, symbols_file: str | None) -> set[str]:
    """Nifty 200 symbols from --symbols-file, else from NSE, else from the cached last good download.

    A list with fewer than 150 symbols counts as broken. The cache is written to a temporary file and
    renamed, so it always holds a complete list.
    """
    import csv
    import io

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
        hint = f"cannot get Nifty 200 list ({exc}); pass --symbols-file with a Symbol column"
        raise RuntimeError(hint) from exc


def master_with_cache(broker: HistoryBroker, cache: Path, max_age_sec: float = 0) -> list[Instrument]:
    """The broker's instrument master; a failed download falls back to the last good copy in `cache`.

    A run always downloads it (max_age_sec=0), so a contract listed today is never missed. `search`
    accepts a copy up to a day old.
    """
    fresh = max_age_sec > 0 and cache.exists() and time.time() - cache.stat().st_mtime < max_age_sec
    if not fresh:
        try:
            items = broker.instrument_master()
            if not items:
                raise ValueError("instrument master is empty")
            cache.parent.mkdir(parents=True, exist_ok=True)
            temporary = cache.with_name(cache.name + ".tmp")
            temporary.write_text(json.dumps([dataclasses.asdict(i) for i in items]), encoding="utf-8")
            os.replace(temporary, cache)
            return items
        except (StopRequested, LoginRefused):
            raise
        except Exception as exc:
            if not cache.exists():
                raise SystemExit(f"{broker.label} instrument master unavailable and no cache: {exc}") from exc
            log(f"[instruments] download failed ({exc}); using cached {cache}")
    return [Instrument(**item) for item in json.loads(cache.read_text(encoding="utf-8"))]


def find_indices(master: list[Instrument], wanted) -> tuple[list[Instrument], list[str]]:
    """Indices by token, symbol or name (case-insensitive) on any exchange, in the order asked."""
    table: dict[str, Instrument] = {}
    for inst in master:
        if inst.kind == "INDEX":
            for key in (inst.token, inst.symbol, inst.name):
                if key:
                    table.setdefault(key.upper(), inst)
    found, missing = [], []
    for name in wanted:
        inst = table.get(name.strip().upper())
        (found.append(inst) if inst else missing.append(name))
    return found, missing


def select_instruments(
    broker: HistoryBroker,
    master: list[Instrument],
    groups: list[str],
    symbols: list[str],
    indices: list[str],
    exchange: str,
    limit: int | None,
) -> tuple[list[Instrument], list[str]]:
    """Instruments in download order and the names not found.

    Equities and indices come first, then every derivative by nearest expiry, so a contract about to
    expire is saved before it drops out of the master. `limit` keeps the first N of each group.
    """
    cut = (lambda items: items[:limit]) if limit else (lambda items: items)
    equities = {i.symbol.upper(): i for i in master if i.kind == "EQ" and i.exchange == exchange}
    missing = [s for s in symbols if s.upper() not in equities]
    cash = cut([equities[s.upper()] for s in symbols if s.upper() in equities])
    wanted_indices = list(indices) + (list(broker.default_indices) if "index" in groups else [])
    found, absent = find_indices(master, wanted_indices)
    missing += absent
    cash += cut(found)
    rank = {g: n for n, g in enumerate(GROUPS)}
    order = lambda i: (i.expiry, rank[i.group], i.underlying, i.strike or 0, i.token)
    derivatives = []
    for group in DERIVATIVE_GROUPS:
        if group in groups:
            contracts = [
                i
                for i in master
                if i.derivative and i.exchange in broker.derivative_exchanges and i.group == group
            ]
            derivatives += cut(sorted(contracts, key=order))
    derivatives.sort(key=order)
    unique = list({(i.exchange, i.token, i.expiry): i for i in cash + derivatives}.values())
    return unique, missing


# --- Date Chunks ---


def add_months(day: dt.date, months: int) -> dt.date:
    index = day.year * 12 + day.month - 1 + months
    return dt.date(index // 12, index % 12 + 1, 1)


def chunk_of(day: dt.date, spec: tuple[str, int]) -> tuple[dt.date, dt.date]:
    """The fixed window that contains `day`: n days, or n calendar months, counted from CHUNK_ANCHOR."""
    unit, n = spec
    if unit == "days":
        index = (day - CHUNK_ANCHOR).days // n
        start = CHUNK_ANCHOR + dt.timedelta(days=index * n)
        return start, start + dt.timedelta(days=n - 1)
    if unit == "months":
        months = (day.year - CHUNK_ANCHOR.year) * 12 + day.month - CHUNK_ANCHOR.month
        start = add_months(CHUNK_ANCHOR, (months // n) * n)
        return start, add_months(start, n) - dt.timedelta(days=1)
    raise ValueError(f"chunk unit must be days or months, got {unit!r}")


def chunks_backwards(newest: dt.date, oldest: dt.date, spec: tuple[str, int]):
    """Yield (start, end) windows from the one containing `newest` back to the one containing `oldest`."""
    start, end = chunk_of(newest, spec)
    while end >= oldest:
        yield start, end
        start, end = chunk_of(start - dt.timedelta(days=1), spec)


def spec_days(spec: tuple[str, int]) -> int:
    return spec[1] if spec[0] == "days" else 30 * spec[1]


def ist_seconds(day: dt.date) -> int:
    return int(dt.datetime.combine(day, dt.time(), IST).timestamp())


def ist_date(ts: int) -> dt.date:
    return dt.datetime.fromtimestamp(ts, IST).date()


# --- Storage ---

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS instruments(
    id INTEGER PRIMARY KEY,
    broker TEXT NOT NULL,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    kind TEXT NOT NULL,
    token TEXT NOT NULL,
    expiry TEXT NOT NULL DEFAULT '',
    underlying TEXT,
    strike REAL,
    lot_size INTEGER,
    name TEXT,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    UNIQUE(broker, exchange, token, expiry)
);
CREATE INDEX IF NOT EXISTS idx_instruments_symbol ON instruments(broker, exchange, symbol);
-- One row per candle. The primary key makes a repeated download replace the row, never duplicate it.
CREATE TABLE IF NOT EXISTS candles(
    instrument_id INTEGER NOT NULL,
    timeframe TEXT NOT NULL,
    ts INTEGER NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume INTEGER NOT NULL,
    oi INTEGER NOT NULL,
    fetched_at INTEGER NOT NULL,
    PRIMARY KEY(instrument_id, timeframe, ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS progress(
    instrument_id INTEGER NOT NULL,
    timeframe TEXT NOT NULL,
    chunk_start TEXT NOT NULL,
    chunk_end TEXT NOT NULL,
    rows INTEGER NOT NULL,
    rejected INTEGER NOT NULL,
    complete INTEGER NOT NULL,
    fetched_at REAL NOT NULL,
    PRIMARY KEY(instrument_id, timeframe, chunk_start)
);
CREATE TABLE IF NOT EXISTS errors(
    instrument_id INTEGER,
    timeframe TEXT,
    chunk_start TEXT,
    message TEXT NOT NULL,
    at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS downloads(
    id INTEGER PRIMARY KEY,
    broker TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    started_at REAL NOT NULL,
    finished_at REAL,
    status TEXT NOT NULL,
    instruments INTEGER NOT NULL,
    requests INTEGER NOT NULL DEFAULT 0,
    chunks_saved INTEGER NOT NULL DEFAULT 0,
    chunks_failed INTEGER NOT NULL DEFAULT 0,
    candles_saved INTEGER NOT NULL DEFAULT 0,
    arguments TEXT NOT NULL
);
CREATE VIEW IF NOT EXISTS v_candles AS
    SELECT i.broker, i.exchange, i.symbol, i.kind, i.expiry, c.timeframe,
           datetime(c.ts, 'unixepoch', '+5 hours', '+30 minutes') AS ist, c.ts,
           c.open, c.high, c.low, c.close, c.volume, c.oi,
           datetime(c.fetched_at, 'unixepoch', '+5 hours', '+30 minutes') AS fetched_ist
    FROM candles c JOIN instruments i ON i.id = c.instrument_id;
CREATE VIEW IF NOT EXISTS v_coverage AS
    SELECT i.broker, i.exchange, i.symbol, i.kind, i.expiry, c.timeframe, COUNT(*) AS candles,
           datetime(MIN(c.ts), 'unixepoch', '+5 hours', '+30 minutes') AS first_ist,
           datetime(MAX(c.ts), 'unixepoch', '+5 hours', '+30 minutes') AS last_ist,
           datetime(MAX(c.fetched_at), 'unixepoch', '+5 hours', '+30 minutes') AS last_fetched_ist
    FROM candles c JOIN instruments i ON i.id = c.instrument_id
    GROUP BY c.instrument_id, c.timeframe;
"""


def broker_paths(data_dir: Path, broker: str) -> dict[str, Path]:
    """Every file of one broker lives in its own folder, named after the broker."""
    root = Path(data_dir) / broker
    return {
        "root": root,
        "db": root / f"{broker}_history.db",
        "instruments": root / "instruments.json",
        "nifty200": root / "nifty200.csv",
        "parquet": root / "parquet",
    }


PRICE_SLACK = 0.05  # one NSE tick, rupees (index points for an index)


def valid_candle(c, start_ts: int, end_ts: int) -> tuple | None:
    """(ts, o, h, l, c, volume, oi) as stored types, or None if outside the window or not a sane row."""
    try:
        if isinstance(c[0], bool) or not float(c[0]).is_integer() or any(isinstance(x, bool) for x in c[1:5]):
            return None
        ts = int(float(c[0]))
        o, h, l, cl = (float(x) for x in c[1:5])
        counts = []
        for value in (c[5], c[6] if len(c) > 6 else 0):
            value = 0 if value is None else value
            if isinstance(value, bool):
                return None
            if isinstance(value, int):
                counts.append(value)  # exact, also above 2**53
                continue
            if not float(value).is_integer():
                return None
            counts.append(int(float(value)))
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    v, oi = counts
    if not start_ts <= ts < end_ts or not 0 <= v < 2**63 or not 0 <= oi < 2**63:
        return None  # negative, or too big for SQLite's 64-bit integers
    if not all(math.isfinite(p) and 0 < p < 1e15 for p in (o, h, l, cl)):
        return None  # the same price range as upstox_history.VALID_SQL
    # Brokers round high and low on their own, so a bar can be off by a tick (low 238.52 against an
    # open of 238.50). Such a bar is real and is stored as sent; a wider gap is a broken bar.
    slack = PRICE_SLACK + 1e-9  # 100.10 + 0.05 is 100.14999... in binary floating point
    if h < max(o, cl, l) - slack or l > min(o, cl) + slack:
        return None
    return ts, o, h, l, cl, v, oi


class Store:
    """One broker's SQLite database. It records its broker name and refuses to open for another."""

    def __init__(self, path: Path, broker: str, readonly: bool = False) -> None:
        self.path = Path(path)
        self.broker = broker
        if readonly:
            self.conn = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True, timeout=60)
            try:
                self.conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
            except sqlite3.OperationalError as exc:
                if "readonly" not in str(exc).lower() and "unable to open" not in str(exc).lower():
                    raise
                # Without write access to the folder SQLite cannot create the WAL index (-shm): read
                # the main file as it is. Candles not yet checkpointed into it are not seen.
                self.conn.close()
                uri = self.path.resolve().as_uri() + "?mode=ro&immutable=1"
                self.conn = sqlite3.connect(uri, uri=True, timeout=60)
                print(
                    "note: read without the WAL; data not yet checkpointed into the main file is not counted"
                )
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # A URI connection, so a read-only ATTACH (file:...?mode=ro) works too.
            self.conn = sqlite3.connect(self.path.resolve().as_uri(), uri=True, timeout=60)
        stored = self.meta("broker")
        if stored and stored != broker:
            self.conn.close()
            raise SystemExit(f"{self.path} belongs to broker {stored!r}, not {broker!r}; use its own folder")
        version = self.meta("schema_version")
        if version and version != SCHEMA_VERSION:
            self.conn.close()
            raise SystemExit(f"{self.path} has schema {version}, this program writes {SCHEMA_VERSION}")
        if readonly:
            return
        self.conn.executescript(SCHEMA)
        with self.conn:
            self.conn.execute("INSERT OR IGNORE INTO meta VALUES('broker', ?)", (broker,))
            self.conn.execute("INSERT OR IGNORE INTO meta VALUES('schema_version', ?)", (SCHEMA_VERSION,))

    def meta(self, key: str) -> str | None:
        try:
            row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return None  # a new, empty database
            raise
        return row[0] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO meta VALUES(?, ?)", (key, value))

    def chunk_spec(self, timeframe: str, default: tuple[str, int]) -> tuple[str, int]:
        """Chunk windows used for this timeframe. Fixed at the first run: other windows would make the
        resume miss the chunks already stored."""
        key = f"chunks:{timeframe}"
        stored = self.meta(key)
        if stored is None:
            self.set_meta(key, f"{default[0]}:{default[1]}")
            return default
        unit, n = stored.split(":")
        return unit, int(n)

    def instrument_id(self, inst: Instrument) -> int:
        now = int(time.time())
        with self.conn:
            self.conn.execute(
                "INSERT INTO instruments(broker,exchange,symbol,kind,token,expiry,underlying,strike,lot_size,"
                "name,first_seen,last_seen) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(broker,exchange,token,expiry) DO UPDATE SET symbol=excluded.symbol, "
                "kind=excluded.kind, underlying=excluded.underlying, strike=excluded.strike, "
                "lot_size=excluded.lot_size, name=excluded.name, last_seen=excluded.last_seen",
                (
                    self.broker,
                    inst.exchange,
                    inst.symbol,
                    inst.kind,
                    inst.token,
                    inst.expiry,
                    inst.underlying,
                    inst.strike,
                    inst.lot_size,
                    inst.name,
                    now,
                    now,
                ),
            )
        return self.conn.execute(
            "SELECT id FROM instruments WHERE broker=? AND exchange=? AND token=? AND expiry=?",
            (self.broker, inst.exchange, inst.token, inst.expiry),
        ).fetchone()[0]

    def progress(self, iid: int, timeframe: str, start: dt.date) -> tuple[int, int, float] | None:
        """(rows, complete, fetched_at) of a stored chunk, or None if it was never saved."""
        return self.conn.execute(
            "SELECT rows, complete, fetched_at FROM progress WHERE instrument_id=? AND timeframe=? "
            "AND chunk_start=?",
            (iid, timeframe, start.isoformat()),
        ).fetchone()

    def daily_counts(self, iid: int, start: dt.date, end: dt.date) -> dict[dt.date, tuple[int, int]]:
        """{day: (volume, oi)} of the stored daily candles from `start` to `end`."""
        rows = self.conn.execute(
            "SELECT ts, volume, oi FROM candles "
            "WHERE instrument_id=? AND timeframe='1d' AND ts >= ? AND ts < ?",
            (iid, ist_seconds(start), ist_seconds(end + dt.timedelta(days=1))),
        )
        return {ist_date(ts): (volume, oi) for ts, volume, oi in rows}

    def latest_oi(self, iid: int, timeframes=("1d", "1m")) -> int:
        """The larger open interest of the instrument's newest candle in each of `timeframes` (0 if none).

        One primary-key seek per timeframe. Taking the larger matters after a wrap: the newest minute OI
        can read 0.42 billion while the day's daily OI is 3.9 billion.
        """
        best = 0
        for timeframe in timeframes:
            row = self.conn.execute(
                "SELECT oi FROM candles WHERE instrument_id=? AND timeframe=? ORDER BY ts DESC LIMIT 1",
                (iid, timeframe),
            ).fetchone()
            if row and row[0] > best:
                best = int(row[0])
        return best

    def first_day(self, iid: int, timeframe: str) -> dt.date | None:
        ts = self.conn.execute(
            "SELECT MIN(ts) FROM candles WHERE instrument_id=? AND timeframe=?", (iid, timeframe)
        ).fetchone()[0]
        return ist_date(ts) if ts is not None else None

    def save(
        self,
        iid: int,
        timeframe: str,
        start: dt.date,
        end: dt.date,
        candles: list,
        complete: bool,
        refetch: bool = False,
    ) -> tuple[int, int]:
        """Store a chunk's candles and its progress row in one transaction; return (stored, rejected).

        A crash therefore never leaves a chunk marked as fetched without its candles. Candles outside
        the window or with impossible values are rejected; a repeated timestamp keeps the last copy.
        `refetch` records the chunk as not fetched yet (fetched_at 0), so the next run asks again even
        on the same evening.
        """
        start_ts, end_ts = ist_seconds(start), ist_seconds(end + dt.timedelta(days=1))
        clean: dict[int, tuple] = {}
        rejected = 0
        for raw in candles:
            candle = valid_candle(raw, start_ts, end_ts)
            if candle is None:
                rejected += 1
            else:
                clean[candle[0]] = candle
        now = time.time()
        rows = [(iid, timeframe, *c, int(now)) for c in sorted(clean.values())]
        with self.conn:
            self.conn.executemany(
                "INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(instrument_id,timeframe,ts) "
                "DO UPDATE SET open=excluded.open, high=excluded.high, low=excluded.low, "
                "close=excluded.close, volume=excluded.volume, oi=excluded.oi, "
                "fetched_at=excluded.fetched_at",
                rows,
            )
            self.conn.execute(
                "INSERT OR REPLACE INTO progress VALUES(?,?,?,?,?,?,?,?)",
                (
                    iid,
                    timeframe,
                    start.isoformat(),
                    end.isoformat(),
                    len(rows),
                    rejected,
                    int(complete),
                    0 if refetch else now,
                ),
            )
        return len(rows), rejected

    def error(self, iid: int | None, timeframe: str | None, start: dt.date | None, message: str) -> None:
        with self.conn:
            self.conn.execute(
                "INSERT INTO errors VALUES(?,?,?,?,?)",
                (iid, timeframe, start.isoformat() if start else None, message[:500], time.time()),
            )

    def reopen_gaps(self, timeframe: str, since: dt.date) -> int:
        """Reopen final chunks of equities and indices that miss `timeframe` candles on a trading day.

        A trading day here is a day with a daily candle (with volume, for equities) since `since` and since
        the instrument's first `timeframe` candle, the same rule `stats` counts by: an index launched later
        than the broker's intraday history is not reopened before its launch on every run. The next run
        fetches the reopened chunks once more. Returns the number of reopened chunks.
        """
        days = self.conn.execute(
            """
            SELECT DISTINCT d.instrument_id, date(d.ts,'unixepoch','+5 hours','+30 minutes')
            FROM candles d JOIN instruments i ON i.id = d.instrument_id AND i.kind IN ('EQ','INDEX')
            WHERE d.timeframe='1d' AND (d.volume > 0 OR i.kind = 'INDEX')
              AND d.ts >= MAX(?, (SELECT MIN(f.ts) FROM candles f WHERE f.instrument_id=d.instrument_id
                                  AND f.timeframe=?))
              AND NOT EXISTS (
                SELECT 1 FROM candles m WHERE m.instrument_id=d.instrument_id AND m.timeframe=?
                  AND m.ts >= d.ts AND m.ts < d.ts + 86400)""",
            (ist_seconds(since), timeframe, timeframe),
        ).fetchall()
        reopened = 0
        with self.conn:
            for iid, day in days:
                cur = self.conn.execute(
                    "UPDATE progress SET complete=0, fetched_at=0 WHERE instrument_id=? AND timeframe=? "
                    "AND chunk_start<=? AND chunk_end>=? AND complete=1",
                    (iid, timeframe, day, day),
                )
                reopened += cur.rowcount
        return reopened

    def start_download(self, timeframe: str, instruments: int, arguments: dict) -> int:
        with self.conn:
            # The lock lets only one run in, so a "running" row left behind belongs to a run that was
            # killed (SIGKILL, power cut) before it could record how it ended.
            self.conn.execute("UPDATE downloads SET status='interrupted' WHERE status='running'")
            cur = self.conn.execute(
                "INSERT INTO downloads(broker,timeframe,started_at,status,instruments,arguments) "
                "VALUES(?,?,?,?,?,?)",
                (self.broker, timeframe, time.time(), "running", instruments, json.dumps(arguments)),
            )
        return cur.lastrowid

    def finish_download(self, run_id: int, status: str, counts: dict) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE downloads SET finished_at=?, status=?, requests=?, chunks_saved=?, chunks_failed=?, "
                "candles_saved=? WHERE id=?",
                (
                    time.time(),
                    status,
                    counts["requests"],
                    counts["chunks_saved"],
                    counts["chunks_failed"],
                    counts["candles_saved"],
                    run_id,
                ),
            )

    def close(self) -> None:
        self.conn.close()


# --- Download Loop ---


class InstrumentFailing(Exception):
    """Too many chunks of one instrument failed in a row; the rest of it is left for the next run."""


def candle_days(candles: list) -> set[dt.date]:
    days = set()
    for c in candles:
        try:
            days.add(ist_date(int(c[0])))
        except (TypeError, ValueError, IndexError, OverflowError, OSError):
            pass
    return days


class Downloader:
    """Drives one broker: walks each instrument's chunks back in time and stores them.

    For an intraday timeframe the daily candles come first. They give the instrument's first trading
    day, so no intraday window before it is requested (derivatives, recent listings). The walk then
    goes back one window at a time until EMPTY_DAYS_TO_STOP days in a row brought no candle, or the
    first daily day, the broker's earliest date or --start is reached.

    A window is final once its last trading day is settled (before the newest session whose 15:45 IST
    mark has passed, or that session itself when the answer has candles for it). A final window is
    never requested again; an open one is topped up after the next close.
    """

    def __init__(self, broker: HistoryBroker, store: Store, timeframe: str) -> None:
        if timeframe not in broker.chunks:
            supported = ", ".join(broker.chunks)
            raise SystemExit(f"{broker.label} has no {timeframe!r} history; supported: {supported}")
        self.broker = broker
        self.store = store
        self.timeframe = timeframe
        self.limiter = RateLimiter(broker.rate_limit.with_env(broker.name))
        used = {timeframe, "1d"} & set(broker.chunks)
        self.specs = {tf: store.chunk_spec(tf, broker.chunks[tf]) for tf in used}
        self.relogins = 0
        self.logged_in = False
        self.failures = Failures()
        self.counts = {"requests": 0, "chunks_saved": 0, "chunks_failed": 0, "candles_saved": 0}

    # One request with retries.

    def call(self, function):
        """Run one broker request through the rate limiter, retrying temporary errors and expired logins."""
        last = "unknown"
        for attempt in range(MAX_ATTEMPTS):
            try:
                if not self.logged_in:
                    self.broker.login()
                    self.logged_in = True
                self.limiter.wait()
                self.counts["requests"] += 1
                answer = function()
                self.limiter.speed_up()
                return answer
            except (PermanentError, LoginRefused, StopRequested):
                raise
            except SessionExpired as exc:
                last = f"session expired: {exc}"
                self.relogins += 1
                self.logged_in = False
                if self.relogins > MAX_RELOGINS:
                    raise TooManyFailures(
                        f"the {self.broker.label} session expired {self.relogins} times"
                    ) from exc
                log(f"[login] {self.broker.label} session expired; logging in again")
            except RateLimited as exc:
                last = f"rate limited: {exc}"
                self.limiter.slow_down()
                if attempt + 1 < MAX_ATTEMPTS:
                    wait = min(
                        max(5 * 2**attempt if exc.retry_after is None else exc.retry_after, 0.0),
                        MAX_BACKOFF_SEC,
                    )
                    pace = self.limiter.gap + self.limiter.penalty
                    log(
                        f"[retry] {self.broker.label} rate limited; waiting {wait:.0f}s "
                        f"({attempt + 1}/{MAX_ATTEMPTS}), then {pace:.1f}s between requests"
                    )
                    sleep(wait)
            except Exception as exc:  # TemporaryError, network, parse, failed login: back off and retry
                last = f"{type(exc).__name__}: {exc}"
                if attempt + 1 < MAX_ATTEMPTS:
                    wait = min(MAX_BACKOFF_SEC, 5 * 2**attempt)
                    log(f"[retry] {last[:120]}; waiting {wait:.0f}s ({attempt + 1}/{MAX_ATTEMPTS})")
                    sleep(wait)
            finally:
                touch_progress()
        raise TemporaryError(f"gave up after {MAX_ATTEMPTS} attempts ({last})")

    def failed(self, inst: Instrument, iid: int, timeframe: str, start: dt.date | None, exc) -> None:
        self.store.error(iid, timeframe, start, str(exc))
        log(f"[skip] {inst.exchange}:{inst.symbol} {timeframe} {start}: {str(exc)[:160]}")
        self.counts["chunks_failed"] += 1
        self.failures.failed()

    def adjust(self, inst: Instrument, iid: int, timeframe: str, start: dt.date, end: dt.date, candles):
        """Let the broker correct intraday candles with the stored daily ones (see adjust_intraday)."""
        if timeframe == "1d" or not candles:
            return candles
        return self.broker.adjust_intraday(inst, timeframe, candles, self.store.daily_counts(iid, start, end))

    # One instrument.

    def walk(self, inst: Instrument, iid: int, timeframe: str, lower: dt.date, ctx: dict) -> None:
        expiry = inst.expiry_date
        top = min(ctx["today"], expiry) if expiry else ctx["today"]
        if top < lower:
            return
        cal = ctx["calendar"]
        settled = cal.settled(ctx["now"], expiry)
        spec = self.specs[timeframe]
        empty_needed = max(1, math.ceil(EMPTY_DAYS_TO_STOP / spec_days(spec)))
        empty_run = failed_run = 0
        newest = True
        for natural_start, natural_end in chunks_backwards(top, lower, spec):
            if STOP.is_set():
                raise StopRequested
            is_newest, newest = newest, False
            start, end = max(natural_start, lower), min(natural_end, top)
            stored = self.store.progress(iid, timeframe, start)
            if stored and (stored[1] or stored[2] >= ctx["final_after"]):
                rows = stored[0]  # final, or open but already fetched after the latest close
            else:
                try:
                    candles = self.call(lambda: self.broker.fetch(inst, timeframe, start, end))
                    candles = self.adjust(inst, iid, timeframe, start, end, candles)
                except (PermanentError, TemporaryError) as exc:
                    self.failed(inst, iid, timeframe, start, exc)
                    failed_run += 1
                    if failed_run >= MAX_INSTRUMENT_FAILURES:
                        raise InstrumentFailing(f"{failed_run} chunks in a row failed") from exc
                    continue  # unknown content: neither data nor proof of absence
                failed_run = 0
                last = cal.last_on_or_before(min(natural_end, expiry) if expiry else natural_end)
                final = last < settled or (last == settled and settled in candle_days(candles))
                if not final and timeframe != "1d" and expiry and last == settled == expiry == ctx["today"]:
                    # Expiry evening: keep the historical candles even if the intraday call fails, but
                    # marked as not fetched until it succeeds, so a later run that evening tries again.
                    self.store.save(iid, timeframe, start, end, candles, complete=False, refetch=True)
                    try:
                        extra = self.call(lambda: self.broker.fetch_today(inst, timeframe))
                    except (PermanentError, TemporaryError) as exc:
                        self.failed(inst, iid, timeframe, start, exc)
                        continue
                    if extra is not None:
                        day_start = ist_seconds(settled)
                        extra = self.adjust(inst, iid, timeframe, settled, settled, extra)
                        extra = [c for c in extra if valid_candle(c, day_start, day_start + 86400)]
                        candles = list(candles) + extra
                        # Traded or not, the intraday answer settles the expiry session while the clock is
                        # still on that day. After midnight an empty answer may mean "next day".
                        final = bool(extra) or now_ist().date() == settled
                rows, rejected = self.store.save(iid, timeframe, start, end, candles, complete=final)
                if rejected:
                    self.store.error(iid, timeframe, start, f"{rejected} invalid candles dropped")
                self.counts["chunks_saved"] += 1
                self.counts["candles_saved"] += rows
                self.failures.succeeded()
            if rows:
                empty_run = 0
            elif not is_newest:  # the newest window may just have started; it proves nothing about older ones
                empty_run += 1
                if empty_run >= empty_needed:
                    break  # nothing older at this broker

    def download(self, inst: Instrument, iid: int, ctx: dict, start: dt.date | None) -> None:
        lower = self.broker.earliest_for(inst, self.timeframe)
        if "1d" in self.broker.chunks:
            expiry = inst.expiry_date
            settled = ctx["calendar"].settled(ctx["now"], expiry)
            expiry_evening = expiry is not None and expiry == settled == ctx["today"]
            has_daily = self.store.first_day(iid, "1d") is not None
            latest_oi = self.store.latest_oi(iid, ("1d", self.timeframe)) if inst.derivative else 0
            if self.broker.refresh_daily(inst, has_daily, expiry_evening, latest_oi):
                daily_lower = max(self.broker.earliest_for(inst, "1d"), start or dt.date.min)
                self.walk(inst, iid, "1d", daily_lower, ctx)
            if self.timeframe == "1d":
                return
            first = self.store.first_day(iid, "1d")
            if first is None:
                return  # no daily history (or it failed this run): nothing intraday to ask for
            lower = max(lower, first)
        self.walk(inst, iid, self.timeframe, max(lower, start or dt.date.min), ctx)

    # The whole run.

    def run(
        self,
        instruments: list[Instrument],
        start: dt.date | None,
        arguments: dict,
        now: dt.datetime,
        calendar: Calendar,
    ) -> str:
        """Download every instrument; return the status: done, stopped, low_disk, failing or login_refused.

        `now` is the run's start time. Every instrument uses it, so a run that passes midnight (late
        start, catch-up after a reboot, long back-off) stays on the session it started for.
        """
        ctx = {"now": now, "today": now.date(), "final_after": last_close_ts(now), "calendar": calendar}
        run_id = self.store.start_download(self.timeframe, len(instruments), arguments)
        status = "done"
        started = time.time()
        log(
            f"[start] {self.broker.label} {self.timeframe}: {len(instruments)} instruments; "
            f"database {self.store.path}"
        )
        try:
            for n, inst in enumerate(instruments, 1):
                if free_gb(self.store.path.parent) < arguments.get("min_free_gb", 5.0):
                    log("[stop] low disk space; free some and run again to resume")
                    status = "low_disk"
                    break
                iid = self.store.instrument_id(inst)
                try:
                    self.download(inst, iid, ctx, start)
                except InstrumentFailing as exc:
                    self.store.error(iid, self.timeframe, None, str(exc))
                    log(f"[error] {inst.exchange}:{inst.symbol}: {exc}; left for the next run")
                except (StopRequested, TooManyFailures, LoginRefused):
                    raise
                except Exception as exc:  # one broken instrument must not end a run that lasts days
                    self.store.error(iid, self.timeframe, None, f"{type(exc).__name__}: {exc}")
                    log(f"[error] {inst.exchange}:{inst.symbol}: {type(exc).__name__}: {exc}")
                    # Counted as a failed chunk, so the run does not record a complete sync.
                    self.counts["chunks_failed"] += 1
                    self.failures.failed()
                if n % 25 == 0 or n == len(instruments):
                    elapsed = max(time.time() - started, 1.0)
                    eta = (len(instruments) - n) * elapsed / n / 3600
                    log(
                        f"[{n}/{len(instruments)}] {inst.group:<7} {inst.symbol:<28} "
                        f"requests={self.counts['requests']} candles={self.counts['candles_saved']:,} "
                        f"failed_chunks={self.counts['chunks_failed']} eta={eta:.1f}h"
                    )
        except StopRequested:
            status = "stopped"
            log("[stop] stopped cleanly; run the same command again to resume")
        except TooManyFailures as exc:
            status = "failing"
            log(f"[stop] {exc}: the broker API or network keeps failing; the next run resumes")
        except LoginRefused as exc:
            status = "login_refused"
            log(f"[stop] login refused: {exc}. Fix the credentials in .env, then run again")
        except BaseException:
            status = "failed"  # an unexpected error (disk full, ...): recorded, then raised
            raise
        finally:
            self.store.finish_download(run_id, status, self.counts)
        if status == "done":
            log(
                f"[done] {len(instruments)} instruments; {self.counts['candles_saved']:,} candles saved, "
                f"{self.counts['chunks_failed']} chunks failed (retried next run)"
            )
        return status


EXIT_FOR_STATUS = {
    "done": 0,
    "stopped": 0,
    "low_disk": EXIT_LOW_DISK,
    "failing": EXIT_FAILING,
    "login_refused": EXIT_LOGIN_REFUSED,
}


# --- Stats and Export ---


def print_stats(store: Store, broker_cls: type[HistoryBroker], timeframe: str | None) -> None:
    """Counts per timeframe and kind, chunks still failing, expired contracts with open chunks and gaps."""
    conn = store.conn
    where, args = ("WHERE c.timeframe=?", (timeframe,)) if timeframe else ("", ())
    print(f"broker: {store.broker}   database: {store.path}")
    print("timeframe kind   instruments        candles  first (IST)          last (IST)")
    for row in conn.execute(
        "SELECT c.timeframe, i.kind, COUNT(DISTINCT c.instrument_id), COUNT(*), "
        "datetime(MIN(c.ts),'unixepoch','+5 hours','+30 minutes'), "
        "datetime(MAX(c.ts),'unixepoch','+5 hours','+30 minutes') "
        f"FROM candles c JOIN instruments i ON i.id=c.instrument_id {where} "
        "GROUP BY c.timeframe, i.kind ORDER BY c.timeframe, i.kind",
        args,
    ):
        print(f"{row[0]:<9} {row[1]:<5} {row[2]:>12,} {row[3]:>14,}  {row[4] or '-':<19}  {row[5] or '-'}")
    failing = conn.execute("""
        SELECT COUNT(*) FROM (SELECT DISTINCT e.instrument_id, e.timeframe, e.chunk_start FROM errors e
        WHERE e.chunk_start IS NOT NULL AND e.message NOT LIKE '%invalid candles dropped' AND NOT EXISTS (
            SELECT 1 FROM progress p WHERE p.instrument_id=e.instrument_id AND p.timeframe=e.timeframe
              AND p.chunk_start=e.chunk_start AND p.fetched_at > e.at))""").fetchone()[0]
    rejected = conn.execute("SELECT COALESCE(SUM(rejected),0) FROM progress").fetchone()[0]
    expired_open = conn.execute(
        "SELECT COUNT(DISTINCT i.id) FROM instruments i JOIN progress p ON p.instrument_id=i.id "
        "WHERE i.expiry != '' AND i.expiry < ? AND p.complete=0 AND p.timeframe != '1d'",
        (now_ist().date().isoformat(),),
    ).fetchone()[0]
    print(f"chunks still failing (retried next run): {failing}")
    print(f"invalid candles dropped: {rejected}")
    print(f"expired contracts missing their final days: {expired_open}")
    intraday = [r[0] for r in conn.execute("SELECT DISTINCT timeframe FROM progress WHERE timeframe != '1d'")]
    for tf in intraday:
        if timeframe and tf != timeframe:
            continue
        since = ist_seconds(broker_cls.earliest.get(tf, broker_cls.earliest.get("*", dt.date(2000, 1, 1))))
        gaps = conn.execute(
            """
            SELECT COUNT(*) FROM candles d
            JOIN instruments i ON i.id=d.instrument_id AND i.kind IN ('EQ','INDEX')
            WHERE d.timeframe='1d' AND d.ts >= MAX(?, (SELECT MIN(ts) FROM candles f
                  WHERE f.instrument_id=d.instrument_id AND f.timeframe=?))
              AND (d.volume > 0 OR i.kind='INDEX') AND NOT EXISTS (SELECT 1 FROM candles m
                  WHERE m.instrument_id=d.instrument_id AND m.timeframe=?
                    AND m.ts >= d.ts AND m.ts < d.ts + 86400)""",
            (since, tf, tf),
        ).fetchone()[0]
        hint = "  (run with --refetch-gaps to try them once more)" if gaps else ""
        print(f"equity/index trading days without {tf} data: {gaps}{hint}")
    last = conn.execute(
        "SELECT timeframe, datetime(started_at,'unixepoch','+5 hours','+30 minutes'), status, requests, "
        "candles_saved FROM downloads ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if last:
        tf, started, status, requests, candles = last
        print(f"last run: {tf} from {started} IST, {status}, {requests} requests, {candles:,} candles")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def safe_name(text: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-_&" else "_" for ch in text)


def export_parquet(store: Store, out_dir: Path, timeframe: str, symbols: list[str] | None) -> int:
    """Write one Zstd Parquet file per instrument, verified by row count, plus a SHA-256 manifest.

    Every row carries the broker, exchange, symbol and timeframe, so a file stays identifiable on its
    own. Files are written to a temporary name and renamed only after the check.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    folder = Path(out_dir) / timeframe
    folder.mkdir(parents=True, exist_ok=True)
    instruments = store.conn.execute(
        "SELECT id, exchange, symbol, kind, expiry FROM instruments WHERE broker=?", (store.broker,)
    ).fetchall()
    wanted = {s.upper() for s in symbols} if symbols else None
    manifest_path = folder / "manifest.json"
    manifest = {}
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text())
            if not isinstance(manifest, dict):
                raise ValueError("not a JSON object")
        except (OSError, ValueError) as exc:
            log(f"[export] {manifest_path} is unreadable ({exc}); writing a new one")
            manifest = {}
    written = 0
    for iid, exchange, symbol, kind, expiry in instruments:
        if wanted is not None and symbol.upper() not in wanted:
            continue
        rows = store.conn.execute(
            "SELECT ts, open, high, low, close, volume, oi, fetched_at FROM candles "
            "WHERE instrument_id=? AND timeframe=? ORDER BY ts",
            (iid, timeframe),
        ).fetchall()
        if not rows:
            continue
        ts, o, h, l, c, v, oi, fetched = (list(col) for col in zip(*rows))
        n = len(rows)
        text = lambda value: pa.array([value] * n, pa.string()).dictionary_encode()
        table = pa.table(
            {
                "broker": text(store.broker),
                "exchange": text(exchange),
                "symbol": text(symbol),
                "kind": text(kind),
                "expiry": text(expiry),
                "timeframe": text(timeframe),
                "ts": pa.array(ts, pa.int64()),
                "time_ist": pa.array(ts, pa.int64()).cast(pa.timestamp("s", tz="Asia/Kolkata")),
                "open": pa.array(o, pa.float64()),
                "high": pa.array(h, pa.float64()),
                "low": pa.array(l, pa.float64()),
                "close": pa.array(c, pa.float64()),
                "volume": pa.array(v, pa.int64()),
                "oi": pa.array(oi, pa.int64()),
                "fetched_at": pa.array(fetched, pa.int64()),
            }
        )
        name = f"{safe_name(exchange)}_{safe_name(symbol)}{'_' + expiry if expiry else ''}.parquet"
        owner = manifest.get(name) if isinstance(manifest.get(name), dict) else None
        identity = {"exchange": exchange, "symbol": symbol, "kind": kind, "expiry": expiry}
        if owner and (
            any(owner.get(k) != v for k, v in identity.items())
            or owner.get("instrument_id", iid) != iid  # manifests from before this field: same file
        ):
            # Two symbols that differ only in characters a file name cannot hold ("NIFTY 50" and
            # "NIFTY_50"), or two broker tokens with the same symbol: the second one gets its
            # instrument id, so neither file is overwritten.
            name = name[: -len(".parquet")] + f"__{iid}.parquet"
        target = folder / name
        temporary = folder / (name + ".tmp")
        pq.write_table(table, temporary, compression="zstd", compression_level=6)
        if pq.ParquetFile(temporary).metadata.num_rows != n:
            temporary.unlink(missing_ok=True)
            raise RuntimeError(f"{name}: Parquet row count does not match the database")
        os.replace(temporary, target)
        manifest[name] = {
            "broker": store.broker,
            "instrument_id": iid,
            "exchange": exchange,
            "symbol": symbol,
            "kind": kind,
            "expiry": expiry,
            "timeframe": timeframe,
            "rows": n,
            "first_ts": ts[0],
            "last_ts": ts[-1],
            "size_bytes": target.stat().st_size,
            "sha256": sha256_file(target),
            "exported_at": int(time.time()),
        }
        written += 1
    temporary = manifest_path.with_name("manifest.json.tmp")
    temporary.write_text(json.dumps(manifest, indent=1, sort_keys=True))
    os.replace(temporary, manifest_path)
    log(f"[export] {written} Parquet files in {folder}")
    return written


# --- Systemd Service ---


def systemd_quote(arg: str, command: bool = True) -> str:
    """Quote one unit-file value: `%` doubled, double quotes if it has whitespace, quotes or a backslash.

    `$` is doubled only for command lines (`command=True`, as in ExecStart=), where systemd expands
    variables; other settings such as ReadWritePaths= take it literally.
    """
    if any(c in arg for c in "\n\r\0"):
        # A line break would end the setting and start a new one in the unit file.
        raise SystemExit(f"refusing a unit-file value with a line break: {arg!r}")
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


def service_name(broker_cls: type[HistoryBroker]) -> str:
    return f"{broker_cls.name}-history"


def selection_arguments(args) -> list[str]:
    """The run options of `args` as command-line words, for the service unit and the sync marker."""
    words = ["--timeframe", args.timeframe, "--exchange", args.exchange]
    for flag, values in (("--groups", args.groups), ("--symbols", args.symbols)):
        if values:
            words += [flag, *values]
    for name in args.index:
        words += ["--index", name]
    if args.symbols_file:
        words += ["--symbols-file", str(Path(args.symbols_file).resolve())]
    if args.from_date:
        words += ["--from", args.from_date.isoformat()]
    return words


def sync_key(args) -> str:
    """Meta key of the "synced through session X" marker. The same selection written in another order or
    case gives the same key, and a changed --symbols-file gives a new one."""
    selection = {
        "timeframe": args.timeframe,
        "exchange": args.exchange.upper(),
        "groups": sorted(set(args.groups)),
        "symbols": sorted({s.upper() for s in args.symbols}),
        "index": sorted({i.strip().upper() for i in args.index}),
        "from": args.from_date.isoformat() if args.from_date else None,
    }
    if args.symbols_file:
        selection["symbols_file"] = sha256_file(Path(args.symbols_file))
    return "synced:" + json.dumps(selection, sort_keys=True)


def cmd_install(broker: HistoryBroker, args, paths: dict[str, Path]) -> int:
    """Install a systemd service and nightly timer; the service runs `run` as the non-root --user."""
    if os.geteuid() != 0:
        sys.exit(f"install needs root: sudo python3 {broker.name}_history.py install --user <account> ...")
    if not (args.groups or args.symbols or args.index):
        sys.exit("install needs what to download: --groups, --symbols or --index (the same as for run)")
    try:
        account = pwd.getpwnam(args.user)
    except KeyError:
        sys.exit(f"user {args.user!r} does not exist (create it with: sudo useradd -m {args.user})")
    if account.pw_uid == 0:
        sys.exit("run the downloader as a normal account, not root")
    script = Path(sys.modules[type(broker).__module__].__file__).resolve()
    python = Path(args.python)
    if not python.is_absolute() or not os.access(python, os.X_OK):
        sys.exit(f"--python must be an absolute path to an executable interpreter, got {python}")
    # The service account controls its broker folder and database, so a symlink at either could make
    # root hand it a path it must not own. Symlinks further up belong to the system and are allowed.
    for part in (paths["db"], paths["root"]):
        if os.path.islink(part):
            sys.exit(f"refusing to install: {part} is a symlink; use a real directory for --data-dir")
    root = Path(os.path.realpath(paths["root"]))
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
    root.mkdir(parents=True, exist_ok=True)
    safe_chown(root, account.pw_uid, account.pw_gid)
    os.chmod(root, 0o750)
    db = root / paths["db"].name
    for path in (
        db,
        Path(f"{db}-wal"),
        Path(f"{db}-shm"),
        Path(f"{db}.lock"),
        root / "instruments.json",
        root / "nifty200.csv",
    ):
        if os.path.lexists(path):
            safe_chown(path, account.pw_uid, account.pw_gid)
    words = [
        python,
        "-u",
        script,
        "--data-dir",
        root.parent,
        *broker.service_arguments(),
        "run",
        *selection_arguments(args),
    ]
    exec_start = " ".join(systemd_quote(str(w)) for w in words)
    name = service_name(type(broker))
    unit = f"""[Unit]
Description={broker.label} history downloader (resumable)
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=6h
StartLimitBurst=6

[Service]
Type=simple
User={account.pw_name}
WorkingDirectory={str(root).replace("%", "%%")}
ExecStart={exec_start}
Restart=on-failure
RestartSec=300
# Low disk, another run active or a refused login: retrying would not help.
RestartPreventExitStatus={EXIT_LOW_DISK} {EXIT_LOCKED} {EXIT_LOGIN_REFUSED}
Nice=10
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths={systemd_quote(str(root), command=False)}
"""
    timer = f"""[Unit]
Description=Nightly {broker.label} history top-up

[Timer]
OnCalendar=*-*-* {args.at}:00 Asia/Kolkata
Persistent=true

[Install]
WantedBy=timers.target
"""
    (SYSTEMD_DIR / f"{name}.service").write_text(unit)
    (SYSTEMD_DIR / f"{name}.timer").write_text(timer)
    subprocess.run(["systemctl", "daemon-reload"], check=True)
    subprocess.run(["systemctl", "enable", "--now", f"{name}.timer"], check=True)
    if args.start:
        subprocess.run(["systemctl", "start", "--no-block", f"{name}.service"], check=True)
    print(f"installed {name}.service and nightly {name}.timer ({args.at} IST)")
    print(f"database: {db}")
    print(f"progress: journalctl -u {name} -f      summary: {python} {script} stats")
    return 0


def cmd_uninstall(broker_cls: type[HistoryBroker]) -> int:
    """Stop and remove the service and timer; the data stays in place."""
    if os.geteuid() != 0:
        sys.exit("uninstall needs root")
    name = service_name(broker_cls)
    for unit in (f"{name}.timer", f"{name}.service"):
        subprocess.run(["systemctl", "disable", "--now", unit], check=False)
        (SYSTEMD_DIR / unit).unlink(missing_ok=True)
    subprocess.run(["systemctl", "daemon-reload"], check=False)
    print("service and timer removed; the data was kept")
    return 0


# --- Command Line ---


def parse_day(text: str) -> dt.date:
    try:
        return dt.date.fromisoformat(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"date must be YYYY-MM-DD, got {text!r}") from exc


def parse_hhmm(text: str) -> str:
    try:
        return dt.datetime.strptime(text, "%H:%M").strftime("%H:%M")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"time must be HH:MM, got {text!r}") from exc


def add_selection(parser: argparse.ArgumentParser, broker_cls: type[HistoryBroker]) -> None:
    parser.add_argument(
        "--groups",
        nargs="+",
        choices=GROUPS,
        default=[],
        help="equity = Nifty 200, index = default indices, futures/idxopt/stkopt = all live",
    )
    parser.add_argument("--symbols", nargs="+", default=[], help="equity symbols, e.g. RELIANCE TCS")
    parser.add_argument("--symbols-file", help="CSV with a Symbol column (replaces the Nifty 200 for equity)")
    parser.add_argument("--index", action="append", default=[], help='index, e.g. "NIFTY 200" (repeatable)')
    parser.add_argument("--exchange", default="NSE", help="exchange of --symbols (default NSE)")
    parser.add_argument("--timeframe", default="1m", choices=list(broker_cls.chunks))
    parser.add_argument(
        "--from", dest="from_date", type=parse_day, help="oldest date to fetch (default: all the broker has)"
    )


def build_parser(broker_cls: type[HistoryBroker]) -> tuple[argparse.ArgumentParser, dict]:
    parser = argparse.ArgumentParser(
        prog=f"{broker_cls.name}_history.py",
        description=f"{broker_cls.label} historical candles into history/{broker_cls.name}/ (resumable).",
    )
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR), help=f"default {DEFAULT_DATA_DIR}")
    broker_cls.add_arguments(parser)
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="download or resume")
    add_selection(run, broker_cls)
    run.add_argument("--limit", type=int, help="only the first N instruments of each group (testing)")
    run.add_argument("--min-free-gb", type=float, default=5.0)
    run.add_argument(
        "--refetch-gaps",
        action="store_true",
        help="ask again for equity/index windows that miss trading days",
    )

    stats = sub.add_parser("stats", help="what is stored")
    stats.add_argument("--timeframe", choices=list(broker_cls.chunks))

    export = sub.add_parser("export", help="Parquet copy, one file per instrument")
    export.add_argument("--timeframe", default="1m", choices=list(broker_cls.chunks))
    export.add_argument("--symbols", nargs="+", help="only these symbols")

    search = sub.add_parser("search", help="find instruments in the broker's master")
    search.add_argument("text")
    search.add_argument("--exchange", help="only this exchange")

    install = sub.add_parser("install", help="systemd service plus nightly timer (root)")
    add_selection(install, broker_cls)
    install.add_argument("--user", required=True, help="normal account that will own the data")
    default_python = "/usr/bin/python3" if Path("/usr/bin/python3").exists() else sys.executable
    install.add_argument("--python", default=default_python, help=f"interpreter (default {default_python})")
    install.add_argument("--at", type=parse_hhmm, default="19:00", help="nightly run time, IST")
    install.add_argument("--start", action="store_true", help="start the download now")

    sub.add_parser("uninstall", help="remove the service and timer (root); data stays")
    extra = broker_cls.add_commands(sub)
    return parser, extra


def cmd_run(broker: HistoryBroker, args, paths: dict[str, Path]) -> int:
    STOP.clear()
    if not (args.groups or args.symbols or args.index):
        raise SystemExit("nothing to download: use --groups, --symbols or --index")
    if args.symbols_file and not Path(args.symbols_file).is_file():
        raise SystemExit(f"--symbols-file {args.symbols_file} not found")
    paths["root"].mkdir(parents=True, exist_ok=True)
    if free_gb(paths["root"]) < args.min_free_gb:  # before any network request
        log(f"[stop] only {free_gb(paths['root']):.1f} GB free (minimum {args.min_free_gb})")
        return EXIT_LOW_DISK
    lock = acquire_lock(paths["db"])

    def on_signal(*_):
        # Only async-signal-safe work here: print() could re-enter stdout's lock.
        STOP.set()
        os.write(2, b"[stop] finishing the current request, then exiting\n")

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, on_signal)
    store = None
    try:
        store = Store(paths["db"], broker.name)
        touch_progress()
        start_watchdog()
        holidays = read_holiday_file()
        try:
            holidays |= broker.holidays()
        except (StopRequested, LoginRefused):
            raise
        except Exception as exc:  # weekends only is safe: an unknown holiday just costs a request
            log(f"[calendar] {broker.label} holiday list unavailable ({exc})")
        calendar = Calendar(holidays)
        now = now_ist()  # one reference time for the whole run, so a run past midnight keeps its session
        settled = calendar.settled(now)
        # After a full run without failed chunks the sync marker records the settled session, so a
        # night without a new session (weekend, holiday) ends here without a single request.
        marker = sync_key(args)
        if store.meta(marker) == settled.isoformat() and not args.limit and not args.refetch_gaps:
            log(f"[up-to-date] synced through the {settled} session; nothing new before the next close")
            return 0
        if args.refetch_gaps:
            since = broker.earliest.get(args.timeframe, broker.earliest.get("*", dt.date(2000, 1, 1)))
            reopened = store.reopen_gaps(args.timeframe, since)
            log(f"[gaps] reopened {reopened} windows with missing trading days")
        symbols = [s.upper() for s in args.symbols]
        if "equity" in args.groups:
            symbols += sorted(nifty200_symbols(paths["nifty200"], args.symbols_file))
        symbols = list(dict.fromkeys(symbols))
        master = master_with_cache(broker, paths["instruments"])
        instruments, missing = select_instruments(
            broker, master, args.groups, symbols, args.index, args.exchange.upper(), args.limit
        )
        if missing:
            log(f"[instruments] not found on {broker.label}: {missing}")
        if not instruments:
            raise SystemExit("none of the requested instruments was found")
        counts = {}
        for inst in instruments:
            counts[inst.group] = counts.get(inst.group, 0) + 1
        log(f"[universe] {len(instruments)} instruments {counts}")
        downloader = Downloader(broker, store, args.timeframe)
        arguments = {"selection": selection_arguments(args), "min_free_gb": args.min_free_gb}
        status = downloader.run(instruments, args.from_date, arguments, now, calendar)
        if status == "done" and downloader.counts["chunks_failed"] == 0 and not args.limit:
            store.set_meta(marker, settled.isoformat())
        return EXIT_FOR_STATUS[status]
    except StopRequested:  # stopped while loading the calendar, symbol list or instrument master
        log("[stop] stopped cleanly; run the same command again to resume")
        return 0
    except LoginRefused as exc:
        log(f"[stop] login refused: {exc}. Fix the credentials in .env, then run again")
        return EXIT_LOGIN_REFUSED
    finally:
        STOP.set()
        if store is not None:
            store.close()
        lock.close()


def open_readonly(broker_cls: type[HistoryBroker], paths: dict[str, Path]) -> Store:
    if not paths["db"].exists():
        raise SystemExit(f"{paths['db']} does not exist yet; run the download first")
    return Store(paths["db"], broker_cls.name, readonly=True)


def cmd_search(broker: HistoryBroker, args, paths: dict[str, Path]) -> int:
    STOP.clear()
    text = args.text.upper()
    master = master_with_cache(broker, paths["instruments"], max_age_sec=86400)
    hits = [
        i
        for i in master
        if (not args.exchange or i.exchange == args.exchange.upper())
        and (text in i.symbol.upper() or text in i.name.upper() or text == i.token.upper())
    ]
    for inst in sorted(hits, key=lambda i: (i.kind, i.expiry, i.symbol))[:50]:
        extra = f" expiry={inst.expiry}" if inst.expiry else ""
        line = f"{inst.exchange:<4} {inst.kind:<5} {inst.symbol:<28} token={inst.token:<22} {inst.name}"
        print(line + extra)
    print(f"{len(hits)} matches" + (" (first 50 shown)" if len(hits) > 50 else ""))
    return 0


def main(broker_cls: type[HistoryBroker], argv: list[str] | None = None) -> int:
    """Command line shared by every broker module."""
    # Settings such as <BROKER>_HISTORY_RATE_LIMIT can live in the repository's .env; variables that are
    # already set (shell, systemd) win. The parser is the recorders' Telegram one: standard library only.
    from telegram_notify import load_dotenv_file

    try:
        load_dotenv_file(BASE / ".env")
    except OSError as exc:  # another account's 0600 .env: brokers that need no secrets still run
        print(f"note: {BASE / '.env'} not read ({type(exc).__name__}); using the environment only")
    parser, extra = build_parser(broker_cls)
    args = parser.parse_args(argv)
    paths = broker_paths(Path(args.data_dir), broker_cls.name)
    if args.command in ("stats", "export"):
        store = open_readonly(broker_cls, paths)
        try:
            if args.command == "stats":
                print_stats(store, broker_cls, args.timeframe)
            else:
                export_parquet(store, paths["parquet"], args.timeframe, args.symbols)
        finally:
            store.close()
        return 0
    if args.command == "uninstall":
        return cmd_uninstall(broker_cls)
    broker = broker_cls(args)
    if args.command in extra:
        return extra[args.command](broker, args, paths)
    if args.command == "search":
        return cmd_search(broker, args, paths)
    if args.command == "install":
        return cmd_install(broker, args, paths)
    return cmd_run(broker, args, paths)


# --- Compare Two Brokers ---


def match_key(kind: str, exchange: str, symbol: str, expiry: str, underlying: str, strike) -> tuple:
    """How one instrument is recognised in another broker's database.

    Tokens differ between brokers, so equities match on exchange and symbol, futures on underlying and
    expiry, options also on type and strike. Indices are named differently by each broker and are
    matched by the names given with --index instead.
    """
    if kind == "EQ":
        return ("EQ", exchange, symbol.upper())
    if kind == "FUT":
        return ("FUT", exchange, (underlying or "").upper(), expiry)
    if kind in ("CE", "PE"):
        return (kind, exchange, (underlying or "").upper(), expiry, round(float(strike or 0), 2))
    return ("INDEX", exchange, symbol.upper())


def stored_instruments(store: Store) -> list[tuple]:
    return store.conn.execute(
        "SELECT id, exchange, symbol, kind, expiry, underlying, strike, name, token FROM instruments"
    ).fetchall()


def pair_instruments(a: Store, b: Store, args) -> tuple[list[tuple], list[str]]:
    """[(label, kind, id in a, id in b)] for the selection, and the names found in only one database."""
    rows_a, rows_b = stored_instruments(a), stored_instruments(b)
    pairs, missing = [], []
    for name in args.index:
        wanted = name.strip().upper()
        find = lambda rows: next(
            (
                r
                for r in rows
                if r[3] == "INDEX" and wanted in {str(r[2]).upper(), str(r[7]).upper(), str(r[8]).upper()}
            ),
            None,
        )
        ra, rb = find(rows_a), find(rows_b)
        if ra and rb:
            if not any(p[2:] == (ra[0], rb[0]) for p in pairs):  # two names of one index: compared once
                pairs.append((name.upper(), "INDEX", ra[0], rb[0]))
        else:
            missing.append(name)
    keyed_b = {match_key(r[3], r[1], r[2], r[4], r[5], r[6]): r for r in rows_b if r[3] != "INDEX"}
    symbols = {s.upper() for s in args.symbols}
    groups = set(args.groups)
    seen = set()
    for r in rows_a:
        if r[3] == "INDEX":
            continue
        inst = Instrument(r[1], r[2], r[3], r[8], r[7] or "", r[4], r[5] or "", r[6])
        wanted = (
            r[3] == "EQ" and r[1] == args.exchange.upper() and r[2].upper() in symbols
        ) or inst.group in groups
        if not wanted:
            continue
        key = match_key(r[3], r[1], r[2], r[4], r[5], r[6])
        other = keyed_b.get(key)
        if other is None:
            missing.append(r[2])
        elif key not in seen:
            seen.add(key)
            pairs.append((r[2], r[3], r[0], other[0]))
    found = {p[0].upper() for p in pairs}
    missing += [s for s in sorted(symbols) if s not in found and s not in missing]
    return pairs, missing


def load_candles(store: Store, iid: int, timeframe: str, start_ts: int, end_ts: int) -> dict[int, tuple]:
    rows = store.conn.execute(
        "SELECT ts, open, high, low, close, volume FROM candles WHERE instrument_id=? AND timeframe=? "
        "AND ts >= ? AND ts < ?",
        (iid, timeframe, start_ts, end_ts),
    )
    return {r[0]: r[1:] for r in rows}


def compare_candles(ca: dict, cb: dict, price_tol: float, volume_tol: float) -> tuple[dict, list]:
    """Counts for two candle sets and the differing candles, judged only where both brokers have data.

    Prices match within `price_tol` rupees; volumes within `volume_tol` of the larger one (index
    candles carry no volume at either broker, so 0 and 0 match).
    """
    result = {
        "both": 0,
        "only_a": 0,
        "only_b": 0,
        "price_diff": 0,
        "volume_diff": 0,
        "max_price_diff": 0.0,
        "volume_a": 0,
        "volume_b": 0,
        "first": None,
        "last": None,
    }
    details = []
    if not ca or not cb:
        return result, details  # one broker has nothing here: no common range to judge
    first, last = max(min(ca), min(cb)), min(max(ca), max(cb))
    if first > last:
        return result, details  # no common time range: nothing to judge
    result["first"], result["last"] = first, last
    for ts in sorted(set(ca) | set(cb)):
        if not first <= ts <= last:
            continue  # outside the common range: one broker's history is simply longer
        a, b = ca.get(ts), cb.get(ts)
        if a is None or b is None:
            result["only_b" if a is None else "only_a"] += 1
            details.append((ts, "only_b" if a is None else "only_a", a, b))
            continue
        result["both"] += 1
        result["volume_a"] += a[4]
        result["volume_b"] += b[4]
        gap = max(abs(x - y) for x, y in zip(a[:4], b[:4]))
        result["max_price_diff"] = max(result["max_price_diff"], gap)
        if gap > price_tol + 1e-9:
            result["price_diff"] += 1
            details.append((ts, "price", a, b))
        elif abs(a[4] - b[4]) > volume_tol * max(a[4], b[4]):
            result["volume_diff"] += 1
            details.append((ts, "volume", a, b))
    return result, details


def ist_text(ts: int) -> str:
    return dt.datetime.fromtimestamp(ts, IST).strftime("%Y-%m-%d %H:%M")


def compare_main(argv: list[str]) -> int:
    """`history_common.py compare A B ...`: match the candles two brokers stored for the same instruments."""
    parser = argparse.ArgumentParser(prog="history_common.py compare", description=compare_main.__doc__)
    parser.add_argument("broker_a")
    parser.add_argument("broker_b")
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    parser.add_argument("--timeframe", default="1m", choices=list(TIMEFRAMES))
    parser.add_argument("--symbols", nargs="+", default=[], help="equity symbols, e.g. TCS RELIANCE")
    parser.add_argument("--index", action="append", default=[], help='index name, e.g. "NIFTY 200"')
    parser.add_argument(
        "--groups", nargs="+", choices=GROUPS, default=[], help="every stored instrument of a group"
    )
    parser.add_argument("--exchange", default="NSE")
    parser.add_argument("--from", dest="from_date", type=parse_day)
    parser.add_argument("--to", dest="to_date", type=parse_day)
    parser.add_argument("--price-tolerance", type=float, default=0.05, help="rupees (default one tick, 0.05)")
    parser.add_argument("--volume-tolerance", type=float, default=0.01, help="share of volume (default 0.01)")
    parser.add_argument("--csv", help="write every differing candle to this CSV file")
    args = parser.parse_args(argv)
    if args.broker_a == args.broker_b:
        raise SystemExit("compare two different brokers")
    if not (args.symbols or args.index or args.groups):
        raise SystemExit("nothing to compare: use --symbols, --index or --groups")
    if "index" in args.groups:
        raise SystemExit(
            "brokers name indices differently: give them with --index NAME instead of --groups index"
        )
    for name in ("price_tolerance", "volume_tolerance"):
        value = getattr(args, name)
        if not math.isfinite(value) or value < 0:
            raise SystemExit(f"--{name.replace('_', '-')} must be 0 or more, got {value}")
    stores = []
    for name in (args.broker_a, args.broker_b):
        db = broker_paths(Path(args.data_dir), name)["db"]
        if not db.exists():
            raise SystemExit(f"{db} does not exist; download {name} data first")
        stores.append(Store(db, name, readonly=True))
    a, b = stores
    try:
        start_ts = ist_seconds(args.from_date) if args.from_date else 0
        end_ts = ist_seconds(args.to_date + dt.timedelta(days=1)) if args.to_date else 2**62
        pairs, missing = pair_instruments(a, b, args)
        if missing:
            print(f"not in both databases: {', '.join(missing)}")
        if not pairs:
            raise SystemExit("no instrument is stored by both brokers")
        writer = None
        handle = None
        if args.csv:
            import csv

            handle = open(args.csv, "w", newline="", encoding="utf-8")
            writer = csv.writer(handle)
            fields = ("open", "high", "low", "close", "volume")
            writer.writerow(
                ["symbol", "time_ist", "issue"]
                + [f"{args.broker_a}_{f}" for f in fields]
                + [f"{args.broker_b}_{f}" for f in fields]
            )
        total = {"both": 0, "only_a": 0, "only_b": 0, "price_diff": 0, "volume_diff": 0}
        a_name, b_name = args.broker_a[:9], args.broker_b[:9]
        print(
            f"{args.timeframe} candles, prices within Rs {args.price_tolerance:g}, "
            f"volumes within {args.volume_tolerance:.0%}; only the range both brokers cover is judged"
        )
        print(
            f"{'symbol':<20} {'both':>9} {'only ' + a_name:>15} {'only ' + b_name:>15} {'price':>7} "
            f"{'volume':>7} {'max Rs':>8} {'vol diff':>9}  range (IST)"
        )
        try:
            for label, kind, ia, ib in pairs:
                ca = load_candles(a, ia, args.timeframe, start_ts, end_ts)
                cb = load_candles(b, ib, args.timeframe, start_ts, end_ts)
                result, details = compare_candles(ca, cb, args.price_tolerance, args.volume_tolerance)
                for key in total:
                    total[key] += result[key]
                if result["volume_b"]:
                    vol = f"{(result['volume_a'] - result['volume_b']) / result['volume_b']:+.2%}"
                else:
                    vol = "b=0" if result["volume_a"] else "-"
                span = (
                    f"{ist_text(result['first'])} .. {ist_text(result['last'])}"
                    if result["first"]
                    else "no overlap"
                )
                print(
                    f"{label[:20]:<20} {result['both']:>9,} {result['only_a']:>15,} "
                    f"{result['only_b']:>15,} {result['price_diff']:>7,} {result['volume_diff']:>7,} "
                    f"{result['max_price_diff']:>8.2f} {vol:>9}  {span}"
                )
                if writer:
                    for ts, issue, ra, rb in details:
                        writer.writerow([label, ist_text(ts), issue, *(ra or ("",) * 5), *(rb or ("",) * 5)])
        finally:
            if handle:
                handle.close()
        judged = total["both"] + total["only_a"] + total["only_b"]
        same = total["both"] - total["price_diff"] - total["volume_diff"]
        print(
            f"total: {len(pairs)} instruments, {judged:,} candles judged, {same:,} identical "
            f"({same / judged:.2%})"
            if judged
            else "total: no common candles"
        )
        return 0
    finally:
        for store in stores:
            store.close()


def launch(argv: list[str] | None = None) -> int:
    """`python3 history_common.py --broker angelone run ...`: load angelone_history.py and run it.

    `python3 history_common.py compare angelone upstox ...` matches the data of two brokers instead.
    """
    if argv and argv[0] == "compare":
        return compare_main(argv[1:])
    launcher = argparse.ArgumentParser(add_help=False)
    launcher.add_argument("--broker", required=True, help="module <broker>_history.py, e.g. angelone")
    known, rest = launcher.parse_known_args(argv)
    return main(load_broker(known.broker), rest)


if __name__ == "__main__":
    # Run through the importable module, so the launcher and the broker modules share one
    # HistoryBroker class (this file as __main__ would be a second copy of it).
    import history_common

    sys.exit(history_common.launch(sys.argv[1:]))

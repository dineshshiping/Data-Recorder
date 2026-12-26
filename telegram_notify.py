#!/usr/bin/env python3
"""Telegram messages for one recorder server: daily report, live-feed watch and failure alerts.

Reads local session files only; it never contacts the broker or writes market data. Needs TELEGRAM_BOT_TOKEN
and TELEGRAM_CHAT_ID in .env or the environment; without them nothing is sent and the command exits 0.

    python3 telegram_notify.py test                         # send a test message
    python3 telegram_notify.py report [--date D] [--force]  # day summary; install.sh runs it at 16:00 IST
    python3 telegram_notify.py watch                        # alert once when ticks stop, once on recovery
    python3 telegram_notify.py failed UNIT                  # run by systemd OnFailure= when UNIT fails

Standard library only (Python 3.9+). Messages carry status, counts and times; the bot token is never printed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import http.client
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE = Path(__file__).resolve().parent
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
TELEGRAM_LIMIT = 4000  # below Telegram's 4096-character cap, leaving room for the truncation note
LOGIN_REJECTED_EXIT = 78  # exit code of the Kotak and Angel recorders when the broker refuses the login


# --- Settings ---


def load_dotenv_file(path: Path) -> None:
    """Add KEY=VALUE lines from .env to the environment without overriding variables already set.

    Accepts an `export ` prefix, single- or double-quoted values (taken verbatim up to the closing quote)
    and ` #` inline comments after unquoted values. Values from systemd or the shell win.
    """
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key.startswith("export "):
            key = key[len("export ") :].strip()
        value = value.strip()
        if len(value) >= 2 and value[0] in "'\"" and value[0] in value[1:]:
            value = value[1 : value.index(value[0], 1)]  # text between the quotes, unchanged
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].strip()  # cut a trailing ` # comment`
        os.environ.setdefault(key, value)


class Settings:
    def __init__(self) -> None:
        load_dotenv_file(BASE / ".env")
        env = os.environ
        self.token = env.get("TELEGRAM_BOT_TOKEN", "").strip()
        self.chat_id = env.get("TELEGRAM_CHAT_ID", "").strip()
        self.source = env.get("DATA_SOURCE", "unknown").strip().lower()
        self.recordings = Path(
            env.get("RECORDINGS_DIR", str(BASE / "full_depth_data" / self.source / "recordings"))
        )
        self.prefix = env.get("FILE_PREFIX", f"{self.source}_full_")
        self.eod_db = Path(env.get("EOD_DB_PATH", str(BASE / "data" / "eod.db")))
        self.data_dir = BASE / "data"
        self.market_open = env.get("FULL_DEPTH_MARKET_OPEN", "09:15")
        self.market_close = env.get("FULL_DEPTH_MARKET_CLOSE", "15:30")
        self.stale_sec = float(env.get("TELEGRAM_STALE_SEC", "300"))
        self.host = socket.gethostname()

    @property
    def configured(self) -> bool:
        return bool(self.token and self.chat_id)

    @property
    def token_valid(self) -> bool:
        """True for the BotFather shape `<digits>:<20+ URL-safe chars>`; anything else breaks the API URL."""
        return bool(re.fullmatch(r"\d+:[A-Za-z0-9_-]{20,}", self.token))

    @property
    def label(self) -> str:
        return f"{self.source.upper()} ({self.host})"


# --- Sending ---


def send(settings: Settings, text: str, attempts: int = 3) -> bool:
    """Send one plain-text message and return True on success.

    Network errors and HTTP 5xx are retried with a short pause, HTTP 429 after Telegram's retry_after
    (at most 60 s); any other HTTP error fails at once.
    """
    if len(text) > TELEGRAM_LIMIT:
        text = text[: TELEGRAM_LIMIT - 20] + "\n… (truncated)"
    url = f"https://api.telegram.org/bot{settings.token}/sendMessage"
    body = json.dumps({"chat_id": settings.chat_id, "text": text, "disable_web_page_preview": True}).encode()
    for attempt in range(1, attempts + 1):
        request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                if json.loads(response.read().decode() or "{}").get("ok"):
                    return True
                reason = "Telegram answered ok=false"
        except urllib.error.HTTPError as exc:
            reason = f"HTTP {exc.code}"
            if exc.code == 429:
                if attempt < attempts:
                    try:
                        wait = int(
                            json.loads(exc.read().decode()).get("parameters", {}).get("retry_after", 5)
                        )
                    except (ValueError, AttributeError):
                        wait = 5
                    time.sleep(min(max(wait, 1), 60))
                continue
            if exc.code < 500:
                print(f"[telegram] send failed: {reason} (check TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)")
                return False
        except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError) as exc:
            # The URL contains the bot token, and error messages can repeat it: keep only the type name.
            reason = type(exc).__name__
        if attempt < attempts:
            time.sleep(2 * attempt)
    print(f"[telegram] send failed after {attempts} attempts: {reason}")
    return False


def deliver(settings: Settings, text: str) -> int:
    """Send `text` and return the exit code: 0 when sent or Telegram is not configured, else 1."""
    if not settings.configured:
        print("[telegram] TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID not set; nothing sent")
        return 0
    if not settings.token_valid:
        print("[telegram] TELEGRAM_BOT_TOKEN does not look like a BotFather token; nothing sent")
        return 1
    return 0 if send(settings, text) else 1


# --- Reading Local Data ---


def now_ist() -> dt.datetime:
    return dt.datetime.now(IST)


def is_holiday(settings: Settings, day: dt.date) -> bool:
    """True on a weekend or a date listed in data/nse_holidays.txt, the file the recorders read."""
    if day.weekday() >= 5:
        return True
    path = settings.data_dir / "nse_holidays.txt"
    if not path.is_file():
        return False
    listed = {line.split("#", 1)[0].strip() for line in path.read_text(encoding="utf-8").splitlines()}
    return day.isoformat() in listed


def open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def has_table(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()
        is not None
    )


def hhmmss(ts: float | None) -> str:
    return dt.datetime.fromtimestamp(ts, IST).strftime("%H:%M:%S") if ts else "-"


def session_stats(path: Path) -> dict:
    """Tick, depth, circuit-band and feed-event counts of one session database, opened read-only."""
    conn = open_ro(path)
    try:
        ticks, eligible, first_ts, last_ts = conn.execute(
            "SELECT COUNT(*),COALESCE(SUM(segment IN ('CASH','FUT')),0),MIN(ts),MAX(ts) FROM ticks"
        ).fetchone()
        segments = {
            r[0]: r[1]
            for r in conn.execute("SELECT segment,COUNT(DISTINCT symbol) FROM ticks GROUP BY segment")
        }
        depth = conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0]
        bands = changes = 0
        if has_table(conn, "price_bands"):
            bands, changes = conn.execute(
                "SELECT COUNT(*),COALESCE(SUM(reason='changed'),0) FROM price_bands"
            ).fetchone()
        events = {
            r[0]: (r[1], r[2] or 0.0)
            for r in conn.execute(
                "SELECT event_type,COUNT(*),SUM(gap_sec) FROM feed_events GROUP BY event_type"
            )
        }
        finalized = conn.execute("SELECT COALESCE(MAX(finalized),0) FROM session_meta").fetchone()[0]
    finally:
        conn.close()
    return {
        "ticks": ticks,
        "first_ts": first_ts,
        "last_ts": last_ts,
        "segments": segments,
        "depth": depth,
        "coverage": depth * 100.0 / eligible if eligible else 0.0,
        "bands": bands,
        "band_changes": changes,
        "disconnects": events.get("DISCONNECT", (0, 0))[0],
        "gap_sec": events.get("RECONNECT", (0, 0.0))[1],
        "restarts": events.get("RESTART_GAP", (0, 0))[0],
        "warnings": sum(
            events.get(k, (0, 0))[0] for k in ("FEED_WARNING", "FEED_ERROR", "SUBSCRIPTION_ERROR")
        ),
        "db_finalized": bool(finalized),
    }


def eod_status(settings: Settings) -> str:
    """One line on the newest verified EOD session, or on why there is none."""
    if not settings.eod_db.is_file():
        return "no EOD database yet"
    try:
        conn = open_ro(settings.eod_db)
        try:
            if not has_table(conn, "eod_sessions"):
                return "no verified EOD session yet"
            row = conn.execute(
                "SELECT trade_date,row_count FROM eod_sessions WHERE complete=1 ORDER BY trade_date DESC LIMIT 1"
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return f"EOD database unreadable ({type(exc).__name__})"
    return (
        f"latest {row['trade_date']} ({row['row_count']:,} EQ rows)" if row else "no verified EOD session yet"
    )


def published_manifest(path: Path) -> dict | None:
    """The session's manifest if finalize published it for this file, else None.

    Finalize flags the database first and writes the manifest last, so only a published manifest
    shows that finalize finished.
    """
    try:
        data = json.loads(path.with_suffix(".manifest.json").read_text())
    except (OSError, ValueError):
        return None
    return data if data.get("finalized") and data.get("file") == path.name else None


def manifest_status(path: Path) -> str:
    """Archive line for the report: whether every Parquet file in the published manifest is on disk.

    Each file must still have the size recorded in the manifest; this is a quick check, not a hash check.
    """
    data = published_manifest(path)
    if data is None:
        return "not published"
    parquet = data.get("parquet") or {}
    if not parquet:
        return "PROBLEM: manifest lists no Parquet files"
    missing = []
    for kind, meta in parquet.items():
        artifact = path.parent / Path(str(meta.get("file", ""))).name
        try:
            if artifact.stat().st_size != int(meta.get("size_bytes", -1)):
                missing.append(kind)
        except (OSError, ValueError, TypeError):
            missing.append(kind)
    if missing:
        return f"PROBLEM: {', '.join(sorted(missing))} Parquet missing or changed"
    return f"{len(parquet)} Parquet files, SHA-256 manifest written"


# --- Commands ---


def build_report(settings: Settings, day: dt.date) -> str | None:
    """Report text for `day`, or None for a weekend or holiday without a recording.

    The day counts as finalized only when its manifest is published and all its Parquet files check out.
    """
    db = settings.recordings / f"{settings.prefix}{day.isoformat()}.db"
    manifest = db.with_suffix(".manifest.json")
    if not db.is_file():
        if manifest.is_file():
            return f"✅ {settings.label} {day}: session archived; {manifest_status(db)}"
        if is_holiday(settings, day):
            return None
        return f"❌ {settings.label} {day}: no recording file today. Check the recorder service."
    try:
        st = session_stats(db)
    except sqlite3.Error as exc:
        return f"❌ {settings.label} {day}: session file unreadable ({type(exc).__name__})"
    archive = manifest_status(db)
    published = published_manifest(db) is not None and not archive.startswith("PROBLEM")
    problems = st["disconnects"] or st["restarts"] or st["warnings"]
    icon = "❌" if not published else ("⚠️" if problems else "✅")
    seg = ", ".join(f"{k} {v}" for k, v in sorted(st["segments"].items())) or "none"
    lines = [
        f"{icon} {settings.label} {day}: {'finalized' if published else 'NOT finalized'}",
        f"Ticks: {st['ticks']:,} (symbols: {seg})",
        f"Depth: {st['depth']:,} (coverage {st['coverage']:.1f}%)",
        f"Time: {hhmmss(st['first_ts'])} - {hhmmss(st['last_ts'])} IST",
        f"Circuit bands: {st['bands']:,} rows ({st['band_changes']:,} changes)",
        f"Feed: {st['disconnects']} disconnects ({st['gap_sec']:.0f} s gap), "
        f"{st['restarts']} restarts, {st['warnings']} warnings",
        f"Archive: {archive}",
        f"EOD: {eod_status(settings)}",
    ]
    try:
        free = shutil.disk_usage(settings.recordings).free / 1024**3
        lines.append(f"Disk free: {free:.0f} GB")
    except OSError:
        pass
    return "\n".join(lines)


def report_day(settings: Settings, current: dt.datetime) -> dt.date:
    """Session to report: today from 15:50 on (finalize runs at 15:45), before that the previous trading day.

    A report timer that catches up the next morning therefore reports the session it missed.
    """
    day = current.date()
    if current.strftime("%H:%M") >= "15:50":
        return day
    day -= dt.timedelta(days=1)
    while is_holiday(settings, day):
        day -= dt.timedelta(days=1)
    return day


def cmd_report(settings: Settings, day: dt.date | None, force: bool) -> int:
    day = day or report_day(settings, now_ist())
    text = build_report(settings, day)
    if text is None:
        if not force:
            print(f"[telegram] {day} is a weekend/holiday without a recording; nothing sent")
            return 0
        text = f"ℹ️ {settings.label} {day}: market holiday, nothing recorded"
    return deliver(settings, text)


def _state_path(settings: Settings) -> Path:
    return settings.data_dir / f"telegram_{settings.source}_state.json"


def _load_state(settings: Settings) -> dict:
    try:
        return json.loads(_state_path(settings).read_text())
    except (OSError, ValueError):
        return {}


def _save_state(settings: Settings, state: dict) -> None:
    """Write the state through a temporary file and rename it, so a crash never leaves half a file."""
    path = _state_path(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state))
    os.replace(tmp, path)


def last_tick_ts(db: Path) -> float | None:
    conn = open_ro(db)
    try:
        row = conn.execute("SELECT ts FROM ticks ORDER BY id DESC LIMIT 1").fetchone()
    finally:
        conn.close()
    return float(row[0]) if row else None


def cmd_watch(settings: Settings, current: dt.datetime | None = None) -> int:
    """In market hours, alert once when no tick arrived for TELEGRAM_STALE_SEC and once on recovery.

    The alert flag lives in a per-source state file and resets each day.
    """
    if not settings.configured:
        return 0  # state file untouched, so the first alert after Telegram is set up still goes out
    current = current or now_ist()
    day = current.date()
    hm = current.strftime("%H:%M")
    # Start watching five minutes after the open, once the recorder has logged in and received ticks.
    start = (
        dt.datetime.combine(day, dt.time.fromisoformat(settings.market_open)) + dt.timedelta(minutes=5)
    ).strftime("%H:%M")
    if is_holiday(settings, day) or not (start <= hm < settings.market_close):
        return 0
    db = settings.recordings / f"{settings.prefix}{day.isoformat()}.db"
    try:
        last = last_tick_ts(db) if db.is_file() else None
    except sqlite3.Error:
        last = None
    age = current.timestamp() - last if last else None
    silent = age is None or age > settings.stale_sec
    state = _load_state(settings)
    if state.get("date") != day.isoformat():
        state = {"date": day.isoformat(), "alert": False}
    code = 0
    if silent and not state["alert"]:
        detail = (
            "no ticks recorded yet today"
            if last is None
            else f"last tick {hhmmss(last)} IST ({age / 60:.0f} min ago)"
        )
        code = deliver(settings, f"⚠️ {settings.label}: live feed silent; {detail}")
        # Flag the alert only once it was delivered, so a failed send is tried again on the next run.
        state["alert"] = code == 0
    elif not silent and state["alert"]:
        code = deliver(
            settings, f"✅ {settings.label}: live feed recording again (last tick {hhmmss(last)} IST)"
        )
        state["alert"] = code != 0  # keep the flag until the recovery message is delivered
    _save_state(settings, state)
    return code


def unit_status(unit: str) -> dict:
    """The unit's Result and ExecMainStatus from systemctl; {} when systemctl cannot be run."""
    try:
        out = subprocess.run(
            ["systemctl", "show", unit, "--property=Result,ExecMainStatus"],
            capture_output=True,
            text=True,
            timeout=10,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    return dict(line.split("=", 1) for line in out.splitlines() if "=" in line)


def build_failure(settings: Settings, unit: str, status: dict) -> str:
    """Alert text for a failed unit, with the next step for a refused login (exit 78) or start-limit-hit."""
    result, code = status.get("Result", "unknown"), status.get("ExecMainStatus", "?")
    lines = [f"❌ {settings.label}: {unit} failed (result {result}, exit status {code})"]
    if code == str(LOGIN_REJECTED_EXIT):
        lines.append("The broker refused the login. Fix the credentials in .env, then run:")
        lines.append(f"sudo systemctl start {unit}")
    elif result == "start-limit-hit":
        lines.append("systemd stopped restarting it for now. After fixing the cause, run:")
        lines.append(f"sudo systemctl reset-failed {unit} && sudo systemctl start {unit}")
    elif unit.endswith("-eod.service"):
        lines.append(
            "The NSE file may not be published yet; the EOD job runs again at 20:15 IST and next day."
        )
    lines.append(f"Details: journalctl -u {unit} -n 50")
    return "\n".join(lines)


def cmd_failed(settings: Settings, unit: str) -> int:
    return deliver(settings, build_failure(settings, unit, unit_status(unit)))


def cmd_test(settings: Settings) -> int:
    return deliver(
        settings, f"✅ {settings.label}: Telegram updates are working ({now_ist():%Y-%m-%d %H:%M} IST)"
    )


# --- Command Line ---


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("test")
    report = sub.add_parser("report")
    report.add_argument("--date", type=dt.date.fromisoformat)
    report.add_argument("--force", action="store_true", help="also send on a holiday")
    sub.add_parser("watch")
    failed = sub.add_parser("failed")
    failed.add_argument("unit")
    args = parser.parse_args(argv)
    settings = Settings()
    if args.cmd == "test":
        return cmd_test(settings)
    if args.cmd == "report":
        return cmd_report(settings, args.date, args.force)
    if args.cmd == "watch":
        return cmd_watch(settings)
    return cmd_failed(settings, args.unit)


if __name__ == "__main__":
    sys.exit(main())

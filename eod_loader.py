#!/usr/bin/env python3
"""Sync official NSE EOD OHLCV + deliverable quantity/percentage into data/sniper_core.db."""
from __future__ import annotations

import argparse
import datetime as dt
import os
import time

import requests

import config
import db
import scrip_master

URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{:%d%m%Y}.csv"


def num(v, cast=float):
    try: return cast(float(v))
    except (TypeError, ValueError): return None


def parse_date(value, fallback):
    for fmt in ("%d-%b-%Y", "%Y-%m-%d"):
        try: return dt.datetime.strptime((value or "").strip().title(), fmt).date().isoformat()
        except ValueError: pass
    return fallback.isoformat()


def fetch_day(day, symbols):
    r = requests.get(URL.format(day), headers=scrip_master.UA, timeout=20)
    if r.status_code == 404: return None
    r.raise_for_status()
    rows = scrip_master._read_csv(r.content.decode("utf-8-sig", "replace"))
    if not rows or "SYMBOL" not in rows[0] or "DELIV_QTY" not in rows[0]:
        raise ValueError(f"unexpected NSE bhavcopy for {day}")
    return [(
        x["SYMBOL"], parse_date(x.get("DATE1"), day), num(x["OPEN_PRICE"]), num(x["HIGH_PRICE"]),
        num(x["LOW_PRICE"]), num(x["CLOSE_PRICE"]), num(x["TTL_TRD_QNTY"], int),
        num(x["DELIV_QTY"], int), num(x["DELIV_PER"]),
    ) for x in rows if x.get("SERIES") == "EQ" and x.get("SYMBOL") in symbols]


def sync_eod(sessions_needed=21):
    symbols = set(scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv")))
    conn = db.init_core_db(config.CORE_DB_PATH)
    today = dt.datetime.now(config.IST).date(); fatal_today = None; saved = 0
    holiday_file = os.path.join(config.DATA_DIR, "nse_holidays.txt")
    holidays = set()
    if os.path.exists(holiday_file):
        with open(holiday_file, encoding="utf-8") as f:
            holidays = {x.strip() for x in f if x.strip() and not x.lstrip().startswith("#")}
    retry_sec = float(os.getenv("EOD_RETRY_SEC", "30"))
    try:
        have = {r[0] for r in conn.execute("SELECT DISTINCT trade_date FROM eod_bhavcopy")}
        sessions, day = set(), today
        for _ in range(max(45, sessions_needed * 2 + 15)):
            if len(sessions) >= sessions_needed: break
            if day.weekday() < 5:
                iso = day.isoformat()
                if iso in have:
                    sessions.add(iso)
                else:
                    try:
                        rows = fetch_day(day, symbols)
                        if rows is None and day == today and iso not in holidays:
                            for attempt in range(2):
                                print(f"[EOD] today's file missing; retry {attempt+1}/2 in {retry_sec:.0f}s")
                                time.sleep(retry_sec)
                                rows = fetch_day(day, symbols)
                                if rows is not None: break
                            if rows is None:
                                fatal_today = RuntimeError(f"today's bhavcopy still missing after retries ({iso}); add date to {holiday_file} only if it is an official holiday")
                        if rows:
                            actual = rows[0][1]; sessions.add(actual)
                            if actual not in have:
                                saved += db.save_eod_rows(conn, rows); have.add(actual)
                                print(f"[EOD] {actual} saved {len(rows)} symbols")
                            else: print(f"[EOD] {day} returned cached {actual} (holiday), skipped")
                        else: print(f"[EOD] {day} no bhavcopy (holiday / not published)")
                    except Exception as e:
                        print(f"[EOD] {day} FAILED: {e}")
                        if day == today: fatal_today = e
                    time.sleep(1)
            day -= dt.timedelta(days=1)
        dates = [r[0] for r in conn.execute(
            "SELECT DISTINCT trade_date FROM eod_bhavcopy ORDER BY trade_date DESC LIMIT ?", (sessions_needed,))]
        latest = dates[0] if dates else None
        age = (today - dt.date.fromisoformat(latest)).days if latest else 9999
        print(f"[EOD] New rows {saved} | sessions {len(dates)}/{sessions_needed} | latest {latest or '-'} | age {age} days")
        if len(dates) < sessions_needed: raise RuntimeError(f"only {len(dates)} EOD sessions available; need {sessions_needed}")
        if age > 5: raise RuntimeError(f"EOD database is stale: latest {latest} ({age} days old)")
        if fatal_today: raise RuntimeError(f"today's EOD download failed: {fatal_today}")
        return len(dates)
    finally: conn.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sessions", type=int, default=21, help="sessions to ensure; use 500 for a long backfill")
    a = p.parse_args(); sync_eod(a.sessions)


if __name__ == "__main__": main()

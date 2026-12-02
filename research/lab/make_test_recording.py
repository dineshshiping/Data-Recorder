"""Builds Kotak-format test recordings (ticks table) from Yahoo 1-minute bars, to check
research/orb_sell replay/live without a real Kotak day. Yahoo keeps 1-minute data for ~7 days only.
Run from research/lab:  python make_test_recording.py 2026-12-01 [2026-12-02 ...]   -> rec/ticks_<date>.db"""
import csv
import datetime as dt
import os
import sqlite3
import sys

import yfinance as yf

days = sys.argv[1:] or [str(dt.date.today() - dt.timedelta(days=1))]
syms = [r["Symbol"] for r in csv.DictReader(open("n200.csv", encoding="utf-8-sig"))]
os.makedirs("rec", exist_ok=True)
data = {}
for k in range(0, len(syms), 50):
    d = yf.download([s + ".NS" for s in syms[k:k + 50]], period="7d", interval="1m", progress=False,
                    group_by="ticker", auto_adjust=False, threads=True)
    for s in syms[k:k + 50]:
        if s + ".NS" in d.columns.get_level_values(0):
            x = d[s + ".NS"].dropna(subset=["Close"])
            x.index = x.index.tz_convert("Asia/Kolkata")
            data[s] = x
for day in days:
    D = dt.date.fromisoformat(day)
    path = f"rec/ticks_{day}.db"
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.executescript("CREATE TABLE ticks(id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, segment TEXT, symbol TEXT, "
                    "ltp REAL, cum_vol INTEGER, atp REAL, best_bid REAL, best_ask REAL, oi INTEGER, prev_close REAL, "
                    "day_high REAL, day_low REAL); CREATE INDEX i ON ticks(ts);")
    rows = []
    for s, x in data.items():
        prev, today = x[x.index.date < D], x[x.index.date == D]
        if prev.empty or today.empty:
            continue
        pc, cum = float(prev.Close.iloc[-1]), 50000
        rows.append((today.index[0].timestamp() - 400, "CASH", s, pc, cum, 0, 0, 0, 0, pc, 0, 0))  # pre-open tick
        for ts, r in today.iterrows():
            v = int(r.Volume or 0)
            path_px = (r.Open, r.Low, r.High, r.Close) if r.Close >= r.Open else (r.Open, r.High, r.Low, r.Close)
            for j, px in enumerate(path_px):  # 4 ticks per minute: open, low/high, high/low, close
                cum += v // 4 if j < 3 else v - 3 * (v // 4)
                rows.append((ts.timestamp() + 2 + j * 15, "CASH", s, float(px), cum, 0, float(px) - 0.05,
                             float(px) + 0.05, 0, pc, 0, 0))
    rows.sort(key=lambda r: r[0])
    c.executemany("INSERT INTO ticks(ts,segment,symbol,ltp,cum_vol,atp,best_bid,best_ask,oi,prev_close,day_high,"
                  "day_low) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    c.commit()
    print(day, f"{len(rows):,} ticks")

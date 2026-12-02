"""Step 1: download Nifty 200 list (NSE) and ~60 sessions of Yahoo 5-minute bars -> n200.csv, bars5m.pkl
Run from research/lab:  python download.py"""
import csv
import datetime as dt
import urllib.request

import pandas as pd
import yfinance as yf

URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
req = urllib.request.Request(URL, headers={"User-Agent": "Mozilla/5.0"})
open("n200.csv", "wb").write(urllib.request.urlopen(req, timeout=20).read())
syms = [r["Symbol"] for r in csv.DictReader(open("n200.csv", encoding="utf-8-sig"))]
tick = [s + ".NS" for s in syms] + ["^NSEI"]
frames = []
for i in range(0, len(tick), 50):
    d = yf.download(tick[i:i + 50], period="60d", interval="5m", progress=False, group_by="ticker",
                    auto_adjust=False, threads=True)
    for t in tick[i:i + 50]:
        if t not in d.columns.get_level_values(0):
            continue
        x = d[t].dropna(subset=["Open", "High", "Low", "Close"]).copy()
        if x.empty:
            continue
        x["sym"] = "NIFTY" if t == "^NSEI" else t[:-3]
        frames.append(x[["sym", "Open", "High", "Low", "Close", "Volume"]])
df = pd.concat(frames)
df.index = df.index.tz_convert("Asia/Kolkata")
today = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))).date()
df = df[df.index.date < today]  # drop today's unfinished session
df.to_pickle("bars5m.pkl")
print("symbols", df.sym.nunique(), "bars", len(df), "days", len(set(df.index.date)), min(df.index.date), max(df.index.date))

# Yahoo: 10 years daily (adjusted) + ~2 years 60-minute bars for Nifty 200 + ^NSEI
import csv, sys
import pandas as pd
import yfinance as yf

syms = [r["Symbol"] for r in csv.DictReader(open("n200.csv", encoding="utf-8-sig"))]
tick = [s + ".NS" for s in syms] + ["^NSEI"]


def grab(interval, period, out):
    frames = []
    for i in range(0, len(tick), 40):
        d = yf.download(tick[i:i + 40], period=period, interval=interval, progress=False, group_by="ticker",
                        auto_adjust=True, threads=True)
        for t in tick[i:i + 40]:
            if t not in d.columns.get_level_values(0):
                continue
            x = d[t].dropna(subset=["Open", "High", "Low", "Close"]).copy()
            if x.empty:
                continue
            x["sym"] = "NIFTY" if t == "^NSEI" else t[:-3]
            frames.append(x[["sym", "Open", "High", "Low", "Close", "Volume"]])
    df = pd.concat(frames)
    if df.index.tz is not None:
        df.index = df.index.tz_convert("Asia/Kolkata")
    df.to_pickle(out)
    print(out, df.sym.nunique(), "symbols", len(df), "rows", df.index.min(), "->", df.index.max())


if "daily" in sys.argv:
    grab("1d", "10y", "daily10y.pkl")
if "hourly" in sys.argv:
    grab("60m", "730d", "hourly2y.pkl")

# Daily research engine (Yahoo adjusted, 10 years). Signals at day-t close. All returns in %.
# A = 2017-2021 (choose), B = 2022..2024-06 (confirm), C = 2024-07..2026-12 (final, untouched until the end)
import numpy as np
import pandas as pd

raw = pd.read_pickle("daily10y.pkl").rename(columns=str.lower)
raw.index = pd.to_datetime(raw.index).tz_localize(None).normalize()
raw = raw.reset_index().rename(columns={"index": "date", "Date": "date"})
raw = raw[raw.volume.notna()].sort_values(["sym", "date"]).reset_index(drop=True)
nifty = raw[raw.sym == "NIFTY"].set_index("date")
d = raw[raw.sym != "NIFTY"].copy().reset_index(drop=True)
g = d.groupby("sym")
for k in ("open", "high", "low", "close", "volume"):
    for h in (1, 2, 3, 5, 10, 20):
        if k in ("open", "close") or (k != "volume" and h == 1):
            d[f"{k}_f{h}"] = g[k].shift(-h)
d["pc"] = g.close.shift(1)
d["ret1"] = d.close / d.pc - 1
for n in (2, 5, 10, 20, 60, 120, 252):
    d[f"ret{n}"] = d.close / g.close.shift(n) - 1
for n in (5, 10, 20, 50, 200):
    d[f"ma{n}"] = g.close.transform(lambda s, n=n: s.rolling(n, min_periods=int(n * 0.8)).mean())
d["hi252"] = g.high.transform(lambda s: s.rolling(252, min_periods=200).max())
d["vol20"] = g.volume.transform(lambda s: s.shift(1).rolling(20, min_periods=15).mean())
d["vr"] = d.volume / d.vol20
d["rng"] = d.high - d.low
d["nr7"] = d.rng <= g.rng.transform(lambda s: s.rolling(7).min())
d["clv"] = ((d.close - d.low) / d.rng.replace(0, np.nan)).fillna(0.5)
d["sd60"] = g.ret1.transform(lambda s: s.rolling(60, min_periods=40).std())
d["gap"] = d.open / d.pc - 1
dn = d.close.diff()
up_, dn_ = dn.clip(lower=0), (-dn).clip(lower=0)
same = d.sym.eq(d.sym.shift(1))
up_, dn_ = up_.where(same, np.nan), dn_.where(same, np.nan)
rs = up_.groupby(d.sym).transform(lambda s: s.ewm(alpha=0.5, adjust=False).mean()) / \
     dn_.groupby(d.sym).transform(lambda s: s.ewm(alpha=0.5, adjust=False).mean()).replace(0, np.nan)
d["rsi2"] = 100 - 100 / (1 + rs)
d["liquid"] = (d.close * d.vol20) >= 5e7            # >= Rs 5 crore average daily turnover
n = nifty.copy()
n["n_ret1"] = n.close.pct_change()
n["n_ma50"], n["n_ma200"] = n.close.rolling(50).mean(), n.close.rolling(200).mean()
n["n_up50"], n["n_up200"] = n.close > n.n_ma50, n.close > n.n_ma200
d = d.merge(n[["n_ret1", "n_up50", "n_up200"]], left_on="date", right_index=True, how="left")
d["period"] = np.where(d.date < "2022-01-01", "A", np.where(d.date < "2024-07-01", "B", "C"))
d = d[d.date >= "2017-01-01"].reset_index(drop=True)

# forward returns for each holding style (from day-t close signal)
for h in (1, 3, 5, 10, 20):
    d[f"o{h}"] = (d[f"close_f{h}"] / d.open_f1 - 1) * 100            # buy next open, sell close of day t+h
for h in (1, 3, 5):
    d[f"c{h}"] = (d[f"close_f{h}"] / d.close - 1) * 100              # buy today's close (BTST style)
d["night"] = (d.open_f1 / d.close - 1) * 100                         # close -> next open
d["intra"] = (d.close_f1 / d.open_f1 - 1) * 100                      # next day open -> close
HOLDS = ["o1", "o3", "o5", "o10", "o20", "c1", "c3", "c5", "night", "intra"]
# market-relative: minus the average liquid stock over the same window (removes market drift)
for k in HOLDS:
    d[k + "_x"] = d[k] - d[d.liquid].groupby("date")[k].transform("mean").reindex(d.index)
d.to_pickle("dlab.pkl")
print(d.shape, d.date.min().date(), d.date.max().date(), "| A/B/C rows:", d.period.value_counts().to_dict())

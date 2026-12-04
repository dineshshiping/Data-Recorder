# Large daily rule search with a strict A -> B -> C protocol and per-date clustering.
import itertools
import numpy as np
import pandas as pd

d = pd.read_pickle("dlab.pkl")
d = d[d.liquid & d.open_f1.notna()].reset_index(drop=True)
g = d.groupby("sym")
d["hh20"] = g.high.transform(lambda s: s.shift(1).rolling(20).max())
for k in ("ret1", "ret5", "ret20", "ret252", "vr", "sd60"):
    d[f"rk_{k}"] = d.groupby("date")[k].rank(pct=True)
d["dn3"] = (g.ret1.transform(lambda s: (s < 0).astype(int).rolling(3).sum()) == 3)
ym = d.date.dt.to_period("M")
last_day = d.groupby(ym).date.transform("max")
first_days = d.groupby(ym).date.transform(lambda s: s.isin(sorted(s.unique())[:3]))
d["tom"] = (d.date == last_day) | first_days
d["dow"] = d.date.dt.dayofweek

S = {  # name -> (mask, side)  side: +1 long, -1 short
    "momentum 12m top 10%, above 200DMA": (d.rk_ret252 >= 0.9) & (d.close > d.ma200),
    "momentum 1m top 10%": d.rk_ret20 >= 0.9,
    "near 52-week high (>=98%)": d.close >= 0.98 * d.hi252,
    "20-day high breakout, vol 1.5x": (d.close > d.hh20) & (d.vr >= 1.5),
    "trend stack close>50>200DMA": (d.close > d.ma50) & (d.ma50 > d.ma200),
    "NR7 inside uptrend": d.nr7 & (d.close > d.ma50),
    "RSI2 < 10 above 200DMA": (d.rsi2 < 10) & (d.close > d.ma200),
    "RSI2 < 5 above 200DMA": (d.rsi2 < 5) & (d.close > d.ma200),
    "RSI2 < 10 any trend": d.rsi2 < 10,
    "5-day loser bottom 10%": d.rk_ret5 <= 0.1,
    "5-day loser bottom 10%, above 200DMA": (d.rk_ret5 <= 0.1) & (d.close > d.ma200),
    "1-day drop >= 3%, above 50DMA": (d.ret1 <= -0.03) & (d.close > d.ma50),
    "1-day drop >= 3%, any": d.ret1 <= -0.03,
    "3 red days above 50DMA": d.dn3 & (d.close > d.ma50),
    "1-day loser bottom 5% of Nifty200": d.rk_ret1 <= 0.05,
    "1-day winner top 5% of Nifty200": d.rk_ret1 >= 0.95,
    "big up day >= 4% on 3x volume": (d.ret1 >= 0.04) & (d.vr >= 3),
    "volume 3x + close at high (CLV>=0.8)": (d.vr >= 3) & (d.clv >= 0.8),
    "volume 3x + close at low (CLV<=0.2)": (d.vr >= 3) & (d.clv <= 0.2),
    "low volatility top 20% quiet + above 200DMA": (d.rk_sd60 <= 0.2) & (d.close > d.ma200),
    "turn of month (last + first 3 days)": d.tom,
    "Monday": d.dow == 0,
    "Friday": d.dow == 4,
    "market down day <= -1% (Nifty), stock above 200DMA": (d.n_ret1 <= -0.01) & (d.close > d.ma200),
    "everything (control)": pd.Series(True, index=d.index),
}
REGIMES = {"any": True, "Nifty>200DMA": d.n_up200 == True, "Nifty<200DMA": d.n_up200 == False}
COST = {"o1": .30, "o3": .30, "o5": .30, "o10": .30, "o20": .30, "c1": .30, "c3": .30, "c5": .30, "night": .30, "intra": .05}


def by_date_stats(x, col):
    """mean per trade, and t-stat of the per-date average (trades on one day are not independent)."""
    if len(x) == 0:
        return np.nan, np.nan, 0, 0
    per = x.groupby("date")[col].mean()
    t = per.mean() / (per.std(ddof=1) / np.sqrt(len(per))) if len(per) > 2 and per.std() > 0 else np.nan
    return x[col].mean(), t, len(x), len(per)


rows = []
for (sn, sm), (rn, rm), hold, side in itertools.product(S.items(), REGIMES.items(), COST, (1, -1)):
    if side == -1 and sn == "everything (control)":
        pass
    m = sm & rm
    x = d.loc[m, ["date", "period", hold, hold + "_x"]].dropna()
    if len(x) < 200:
        continue
    cost = COST[hold] if side == 1 else (0.05 if hold == "intra" else 0.10)   # shorts overnight = stock futures
    x["net"] = side * x[hold] - cost
    x["rel"] = side * x[hold + "_x"]
    r = dict(signal=sn, regime=rn, hold=hold, side="BUY" if side == 1 else "SELL(fut)")
    for p in "ABC":
        y = x[x.period == p]
        r[f"{p}_net"], r[f"{p}_t"], r[f"{p}_n"], r[f"{p}_days"] = by_date_stats(y, "net")
        r[f"{p}_rel"], r[f"{p}_relt"], _, _ = by_date_stats(y, "rel")
    rows.append(r)
res = pd.DataFrame(rows)
res.to_pickle("dsearch.pkl")
print("configs tested:", len(res))

# Per-stock rules: does a rule that worked for a stock in A (2017-21) keep working for THAT stock in B and C?
import numpy as np
import pandas as pd

d = pd.read_pickle("dlab.pkl")
d = d[d.liquid & d.open_f1.notna()].reset_index(drop=True)
g = d.groupby("sym")
d["hh20"] = g.high.transform(lambda s: s.shift(1).rolling(20).max())
d["ll20"] = g.low.transform(lambda s: s.shift(1).rolling(20).min())
d["rk1"] = d.groupby("date").ret1.rank(pct=True)
d["rk5"] = d.groupby("date").ret5.rank(pct=True)
d["dn3"] = g.ret1.transform(lambda s: (s < 0).astype(int).rolling(3).sum()) == 3
d["up3"] = g.ret1.transform(lambda s: (s > 0).astype(int).rolling(3).sum()) == 3

SIG = {
    "drop>=2%": d.ret1 <= -0.02, "rise>=2%": d.ret1 >= 0.02,
    "3 red days": d.dn3, "3 green days": d.up3,
    "RSI2<10": d.rsi2 < 10, "RSI2>90": d.rsi2 > 90,
    "20d high break": d.close > d.hh20, "20d low break": d.close < d.ll20,
    "close>50DMA cross": (d.close > d.ma50) & (g.close.shift(1) < g.ma50.shift(1)),
    "close<50DMA cross": (d.close < d.ma50) & (g.close.shift(1) > g.ma50.shift(1)),
    "vol 2x up day": (d.vr >= 2) & (d.ret1 > 0), "vol 2x down day": (d.vr >= 2) & (d.ret1 < 0),
    "NR7": d.nr7, "gap up >1%": d.gap > 0.01, "gap down >1%": d.gap < -0.01,
    "top 10% day": d.rk1 >= 0.9, "bottom 10% day": d.rk1 <= 0.1,
    "5d loser 10%": d.rk5 <= 0.1, "5d winner 10%": d.rk5 >= 0.9,
}
HOLD = ["o1", "o5", "night", "intra"]
COST = {"o1": .30, "o5": .30, "night": .30, "intra": .05}

rows = []
for sn, m in SIG.items():
    for h in HOLD:
        for side in (1, -1):
            if side == -1 and h != "intra":
                continue                                       # overnight shorts not possible in cash
            x = d.loc[m, ["sym", "period", h + "_x", h]].dropna()
            x["ex"] = side * x[h + "_x"]                       # excess vs average stock, same window
            x["net"] = side * x[h] - COST[h]
            agg = x.groupby(["sym", "period"]).agg(n=("ex", "size"), ex=("ex", "mean"), net=("net", "mean")).reset_index()
            agg["rule"] = f"{'BUY' if side == 1 else 'SELL'} {sn} [{h}]"
            rows.append(agg)
P = pd.concat(rows)
W = P.pivot_table(index=["sym", "rule"], columns="period", values=["n", "ex", "net"])
W.columns = [f"{a}_{b}" for a, b in W.columns]
W = W.reset_index()
print("stock x rule pairs:", len(W), "| stocks", W.sym.nunique(), "| rules", W.rule.nunique())
W.to_pickle("perstock.pkl")

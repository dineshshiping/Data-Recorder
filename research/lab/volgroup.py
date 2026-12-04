# Rules by volatility group (low / mid / high, decided from each stock's 60-day volatility at the time, no lookahead)
import numpy as np
import pandas as pd

W = None
d = pd.read_pickle("dlab.pkl")
d = d[d.liquid & d.open_f1.notna()].reset_index(drop=True)
g = d.groupby("sym")
pr = d.groupby("date").sd60.rank(pct=True)
d["vg"] = pd.cut(pr, [0, 1 / 3, 2 / 3, 1.0], labels=["low vol", "mid vol", "high vol"], include_lowest=True)
d["hh20"] = g.high.transform(lambda s: s.shift(1).rolling(20).max())
d["ll20"] = g.low.transform(lambda s: s.shift(1).rolling(20).min())
d["rk1"] = d.groupby("date").ret1.rank(pct=True)
d["rk5"] = d.groupby("date").ret5.rank(pct=True)
d["dn3"] = g.ret1.transform(lambda s: (s < 0).astype(int).rolling(3).sum()) == 3
SIG = {
    "BUY drop>=2%": d.ret1 <= -0.02, "BUY rise>=2%": d.ret1 >= 0.02, "BUY 3 red days": d.dn3,
    "BUY RSI2<10": d.rsi2 < 10, "BUY 20d high break": d.close > d.hh20, "BUY 20d low break": d.close < d.ll20,
    "BUY vol 2x up day": (d.vr >= 2) & (d.ret1 > 0), "BUY NR7": d.nr7, "BUY top 10% day": d.rk1 >= 0.9,
    "BUY bottom 10% day": d.rk1 <= 0.1, "BUY 5d loser 10%": d.rk5 <= 0.1, "BUY 5d winner 10%": d.rk5 >= 0.9,
}
rows = []
for sn, m in SIG.items():
    for h in ("o1", "o5", "night"):
        for vg in ("low vol", "mid vol", "high vol"):
            x = d[m & (d.vg == vg)][["date", "period", h + "_x"]].dropna()
            r = dict(rule=f"{sn} [{h}]", group=vg)
            for p in "ABC":
                y = x[x.period == p]
                per = y.groupby("date")[h + "_x"].mean()
                r[p] = y[h + "_x"].mean()
                r[p + "_t"] = per.mean() / (per.std() / np.sqrt(len(per))) if len(per) > 20 else np.nan
                r[p + "_n"] = len(y)
            rows.append(r)
R = pd.DataFrame(rows)
print(f"rule x group combos: {len(R)}")
a = R[(R.A > 0) & (R.A_t > 2.5)]
ab = a[(a.B > 0) & (a.B_t > 2)]
print(f"pass A (excess t>2.5): {len(a)} | pass A and B: {len(ab)} | of those C excess > 0: {int((ab.C > 0).sum())}, C t>2: {int((ab.C_t > 2).sum())}")
pd.set_option("display.width", 220)
print(ab.sort_values("A_t", ascending=False)[["rule", "group", "A", "A_t", "B", "B_t", "C", "C_t", "C_n"]].round(3).to_string(index=False))

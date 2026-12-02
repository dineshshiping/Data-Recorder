# Multi-angle robustness tests for: ORB-15m LOW break SELL + stock day change < 0, exit 15:15.
import csv
import numpy as np
import pandas as pd
import lab
from lab import df, S, stats, TRAIN, TEST

c, a, v = df.close, df.atr, df.vwap
H, L, O, C, HM = S.h, S.l, S.o, S.c, S.hm
VW = v.to_numpy(float)
SYM, DATE = df.sym.to_numpy(), df.date.to_numpy()
G = df.groupby(["sym", "date"])
ORL = {k: G.low.transform(lambda s, k=k: s.iloc[:k].min()) for k in (2, 3, 6)}    # 10 / 15 / 30 min range
ORH = {k: G.high.transform(lambda s, k=k: s.iloc[:k].max()) for k in (2, 3, 6)}
FIRST_HM = {2: 925, 3: 930, 6: 945}


def first_per_day(mask):
    rows = df.index[mask]
    return rows[~df.loc[rows, ["sym", "date"]].duplicated().to_numpy()]


def short_sim(idx, risk, exit_hm=1515, be_after=None, vwap_exit=False, delay=0, cost=0.0005, buy=False):
    out = []
    sgn = 1.0 if buy else -1.0
    for i, rk in zip(idx, risk):
        j0 = i + 1 + delay
        j1 = S.day_end[i]
        if j0 > j1 or HM[j0] >= exit_hm - 5 or not (rk > 0):
            continue
        e = O[j0]; sl = e - sgn * rk; px = None
        for j in range(j0, j1 + 1):
            if HM[j] >= exit_hm:
                px = O[j]; break
            hit = (L[j] <= sl) if buy else (H[j] >= sl)
            if hit:
                px = (min(sl, O[j]) if buy else max(sl, O[j])); break
            fav = ((H[j] - e) if buy else (e - L[j])) / rk
            if be_after is not None and fav >= be_after:
                sl = (max(sl, e) if buy else min(sl, e))
            if vwap_exit and ((C[j] < VW[j]) if buy else (C[j] > VW[j])) and j + 1 <= j1:
                px = O[j + 1]; break
            px = C[j]
        out.append((i, sgn * (px - e) / rk - cost * e / rk))
    t = pd.DataFrame(out, columns=["row", "R"])
    for k in ("date", "sym", "dt", "hm", "rvol", "rs15", "day_chg", "close", "atr"):
        t[k] = df[k].to_numpy()[t.row]
    return t


def orb_sell(k=3, end=1100, rvol=1.5, clv=0.4, extra=True, stop=1.2, **kw):
    m = (df.hm >= FIRST_HM[k]) & (df.hm <= end) & (c < ORL[k]) & (df.rvol >= rvol) & (df.clv <= clv) & (df.day_chg < 0) & extra
    idx = first_per_day(m)
    risk = np.clip(stop * a, 0.0035 * c, 0.0125 * c).to_numpy()[idx]
    return short_sim(idx, risk, **kw)


def orb_buy(k=3, end=1100, rvol=1.5, clv=0.6, stop=1.2):   # mirror rule, for the symmetry check
    m = (df.hm >= FIRST_HM[k]) & (df.hm <= end) & (c > ORH[k]) & (df.rvol >= rvol) & (df.clv >= clv) & (df.day_chg > 0)
    idx = first_per_day(m)
    return short_sim(idx, np.clip(stop * a, 0.0035 * c, 0.0125 * c).to_numpy()[idx], buy=True)


def tt(t):
    s1, s2 = stats(t[t.date.isin(TRAIN)]), stats(t[t.date.isin(TEST)])
    return f"TRAIN n={s1['n']:5} avgR={s1['avgR']:+.3f} PF={s1['PF']:.2f} | TEST n={s2['n']:4} avgR={s2['avgR']:+.3f} PF={s2['PF']:.2f}"


def all_(t):
    s = stats(t)
    return f"n={s['n']:5} win={s['win']:5}% avgR={s['avgR']:+.3f} PF={s['PF']:.2f}"


BASE = orb_sell()

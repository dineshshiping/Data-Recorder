# Intraday simulator with BUY/SELL per trade and optional time-stop (exit if MFE < ts_min R after ts_bars bars).
import numpy as np
import pandas as pd
from multi import df, S, stats, TRAIN, TEST

H, L, O, C, HM = S.h, S.l, S.o, S.c, S.hm


def sim(idx, buy, risk, exit_hm=1515, cost=0.0005, ts_bars=None, ts_min=0.5):
    out = []
    for i, b, rk in zip(idx, buy, risk):
        j0, j1 = i + 1, S.day_end[i]
        if j0 > j1 or HM[j0] >= exit_hm - 5 or not (rk > 0):
            continue
        e = O[j0]
        sl = e - rk if b else e + rk
        px, mfe = None, 0.0
        for j in range(j0, j1 + 1):
            if HM[j] >= exit_hm:
                px = O[j]; break
            if (L[j] <= sl) if b else (H[j] >= sl):
                px = min(sl, O[j]) if b else max(sl, O[j]); break
            mfe = max(mfe, ((H[j] - e) if b else (e - L[j])) / rk)
            px = C[j]
            if ts_bars and (j - j0 + 1) == ts_bars and mfe < ts_min and j + 1 <= j1:
                px = O[j + 1]; break
        r = ((px - e) if b else (e - px)) / rk - cost * e / rk
        out.append((i, bool(b), r))
    t = pd.DataFrame(out, columns=["row", "buy", "R"])
    for k in ("date", "sym", "dt", "hm", "rvol", "close", "atr"):
        t[k] = df[k].to_numpy()[t.row]
    return t


def wo_best3(t):
    d = t.groupby("date").R.sum().sort_values()
    return round(d.iloc[:-3].sum(), 1) if len(d) > 3 else float("nan")


def line(name, t):
    a, b = stats(t[t.date.isin(TRAIN)]), stats(t[t.date.isin(TEST)])
    s = stats(t)
    print(f"  {name:46} all n={s['n']:5} win={s['win']:5}% avgR={s['avgR']:+.3f} | train {a['avgR']:+.3f} | "
          f"test {b['avgR']:+.3f} (n={b['n']}) | w/o best3 days {wo_best3(t):+.1f}R")

# SELL-only research. Same data / split / costs as lab.py. Adds a VWAP exit: leave when a 5m bar closes above VWAP.
import itertools
import numpy as np
import pandas as pd
import lab
import sim
from lab import df, S, stats, TRAIN, TEST, RISK, first_per_day

c, o, a, v = df.close, df.open, df.atr, df.vwap
VW = v.to_numpy(float)
win = (df.hm >= 925) & (df.hm <= 1455)
ok_ext = (((c - v) / a).abs() <= 2.2) & (df.day_chg.abs() <= 3.5)

SIG = {
    "ORB_15M_LOW_BREAK": (df.hm >= 930) & (df.hm <= 1100) & (c < lab.orl) & (df.rvol >= 1.5) & (df.clv <= 0.4),
    "EXPLOSIVE_DOWN": lab.SIG["EXPLOSIVE"][1],
    "ABSORPTION_TOP": lab.SIG["ABSORPTION"][1],
    "VWAP_REJECT": lab.SIG["VWAP_PULLBACK"][1],           # down day, rally into falling VWAP, bar closes weak
    "STRETCH_UP_FADE": lab.SIG["STRETCH_FADE"][1],         # 2.5 ATR above VWAP, bar closes weak
}
FILT = {
    "none": True,
    "nifty_day_down": df.n_day < 0,
    "nifty_15m_down": df.n_chg15 <= 0,
    "weak_vs_nifty": df.rs15 <= -0.5,
    "below_falling_vwap": (c < v) & (df.vwap_slope < 0),
    "stock_day_down": df.day_chg < 0,
    "nifty_down+weak": (df.n_day < 0) & (df.rs15 <= -0.5),
    "nifty_down+below_vwap": (df.n_day < 0) & (c < v) & (df.vwap_slope < 0),
}


def run_sell(mask, exit_kind, stop_mult=1.2):
    idx = first_per_day(mask)
    risk = np.clip(stop_mult * a, 0.0035 * c, 0.0125 * c).to_numpy()[idx]
    if exit_kind == "vwap":
        t = vwap_exit(idx, risk)
    else:
        t = S.run(idx, np.zeros(len(idx), bool), risk, exit_kind)
    for k in ("date", "dt", "sym", "rs15", "rvol", "hm"):
        t[k] = df[k].to_numpy()[t.row]
    return t


def vwap_exit(idx, risk):
    """Short at next open; stop as usual; exit at next bar open after a bar CLOSES above VWAP; else 15:15."""
    out = []
    for i, rk in zip(idx, risk):
        j0, j1 = i + 1, S.day_end[i]
        if j0 > j1 or S.hm[j0] > 1510 or not (rk > 0):
            continue
        e = S.o[j0]; sl = e + rk; px = None
        for j in range(j0, j1 + 1):
            if S.hm[j] >= 1515:
                px = S.o[j]; break
            if S.h[j] >= sl:
                px = max(sl, S.o[j]); break
            if S.c[j] > VW[j] and j + 1 <= j1:
                px = S.o[j + 1]; break
            px = S.c[j]
        out.append((i, False, (e - px) / rk - sim.COST * e / rk))
    return pd.DataFrame(out, columns=["row", "buy", "R"])


def concentration(t):
    d = t.groupby("date").R.sum().sort_values()
    return dict(days=len(d), pos_days=int((d > 0).sum()), without_best3=round(d.iloc[:-3].sum(), 1), worst_day=round(d.iloc[0], 1))


if __name__ == "__main__":
    rows = []
    for (sn, sm), (fn, fm), ex in itertools.product(SIG.items(), FILT.items(), (1.0, 2.0, 3.0, None, "vwap")):
        t = run_sell(sm & fm, ex)
        tr, te = t[t.date.isin(TRAIN)], t[t.date.isin(TEST)]
        rows.append(dict(signal=sn, filter=fn, exit={None: "15:15", "vwap": "VWAP"}.get(ex, f"{ex}R"),
                         **{f"tr_{k}": x for k, x in stats(tr).items()}, **{f"te_{k}": x for k, x in stats(te).items()},
                         te_wo_best3=concentration(te)["without_best3"] if len(te) else np.nan))
    pd.DataFrame(rows).to_pickle("sell_grid.pkl")
    print("configs", len(rows))

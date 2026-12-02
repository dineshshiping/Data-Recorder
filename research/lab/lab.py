# Rule research on 59 days of Yahoo 5-minute bars. Train = first 40 sessions, Test = last 19 (incl. 1 Dec).
import itertools
import numpy as np
import pandas as pd
from sim import Sim

df = pd.read_pickle("feat.pkl")
df = df.dropna(subset=["atr", "vwap", "rvol", "prev_close", "dh_prev", "dl_prev", "n_chg15", "n_day", "chg15"])
df = df.reset_index(drop=True)
S = Sim(df)
D = S.dates
TRAIN, TEST = set(D[:40]), set(D[40:])
c, o, a, v = df.close, df.open, df.atr, df.vwap
win = (df.hm >= 925) & (df.hm <= 1455)
ext = ((c - v) / a).abs()
ok_ext = (ext <= 2.2) & (df.day_chg.abs() <= 3.5)
RISK = np.clip(1.2 * a, 0.0035 * c, 0.0125 * c)

orh = df.groupby(["sym", "date"]).high.transform(lambda s: s.iloc[:3].max())
orl = df.groupby(["sym", "date"]).low.transform(lambda s: s.iloc[:3].min())

SIG = {  # name -> (buy mask, sell mask)
    "EXPLOSIVE": (win & ok_ext & (df.rvol >= 2.5) & (c - o >= 1.2 * a) & (df.clv >= 0.75) & (c >= df.dh_prev * 0.9995) & (c > v),
                  win & ok_ext & (df.rvol >= 2.5) & (o - c >= 1.2 * a) & (df.clv <= 0.25) & (c <= df.dl_prev * 1.0005) & (c < v)),
    "ABSORPTION": (win & ok_ext & (df.rvol >= 2.5) & (df.low_wick >= 0.65) & (df.clv >= 0.65) & (df.low <= df.dl_prev + 0.35 * a),
                   win & ok_ext & (df.rvol >= 2.5) & (df.up_wick >= 0.65) & (df.clv <= 0.35) & (df.high >= df.dh_prev - 0.35 * a)),
    "ORB_15M": ((df.hm >= 930) & (df.hm <= 1100) & (c > orh) & (df.rvol >= 1.5) & (df.clv >= 0.6),
                (df.hm >= 930) & (df.hm <= 1100) & (c < orl) & (df.rvol >= 1.5) & (df.clv <= 0.4)),
    "VWAP_PULLBACK": (win & (df.hm >= 1000) & (df.day_chg >= 0.5) & (df.vwap_slope > 0) & (df.low <= v * 1.001) & (c > v) & (df.clv >= 0.6),
                      win & (df.hm >= 1000) & (df.day_chg <= -0.5) & (df.vwap_slope < 0) & (df.high >= v * 0.999) & (c < v) & (df.clv <= 0.4)),
    "STRETCH_FADE": (win & ((v - c) / a >= 2.5) & (df.clv >= 0.6),   # far below VWAP, bar turns up -> BUY
                     win & ((c - v) / a >= 2.5) & (df.clv <= 0.4)),
}
FILT = {
    "none": (True, True),
    "vwap_slope": (df.vwap_slope > 0, df.vwap_slope < 0),
    "nifty_day": (df.n_day > 0, df.n_day < 0),
    "nifty_15m": (df.n_chg15 >= 0, df.n_chg15 <= 0),
    "vwap+nifty": ((df.vwap_slope > 0) & (df.n_day > 0), (df.vwap_slope < 0) & (df.n_day < 0)),
    "rs_vs_nifty": (df.rs15 >= 0.5, df.rs15 <= -0.5),
}


def first_per_day(mask):
    rows = df.index[mask]
    sub = df.loc[rows, ["sym", "date"]]
    return rows[~sub.duplicated().to_numpy()]


def stats(t):
    if len(t) == 0:
        return dict(n=0, win=np.nan, avgR=np.nan, PF=np.nan, totR=0.0)
    w, l = t.R[t.R > 0].sum(), -t.R[t.R <= 0].sum()
    return dict(n=len(t), win=round((t.R > 0).mean() * 100, 1), avgR=round(t.R.mean(), 3),
                PF=round(w / l, 2) if l > 0 else np.inf, totR=round(t.R.sum(), 1))


def run(sig, filt, tgt, fade=False):
    bm, sm = SIG[sig]
    fb, fs = FILT[filt]
    bm, sm = bm & fb, sm & fs
    rb, rs = first_per_day(bm), first_per_day(sm)
    idx = np.r_[rb, rs]
    buy = np.r_[np.ones(len(rb), bool), np.zeros(len(rs), bool)]
    if fade:
        buy = ~buy
    t = S.run(idx, buy, RISK.to_numpy()[idx], tgt)
    t["date"] = df.date.to_numpy()[t.row]
    t["dt"] = df.dt.to_numpy()[t.row]
    return t


def cap5(t):  # portfolio view: only the first 5 signals of each day (like DAILY_MAX_ALERTS)
    return t.sort_values("dt").groupby("date").head(5)


if __name__ == "__main__":
    rows = []
    for sig, filt, tgt, fade in itertools.product(SIG, FILT, (1.0, 1.5, 2.0, None), (False, True)):
        t = run(sig, filt, tgt, fade)
        tr, te = t[t.date.isin(TRAIN)], t[t.date.isin(TEST)]
        s1, s2 = stats(tr), stats(te)
        rows.append(dict(signal=sig + (" (FADE)" if fade else ""), filter=filt, target=tgt or "15:15",
                         **{f"tr_{k}": v for k, v in s1.items()}, **{f"te_{k}": v for k, v in s2.items()},
                         cap5_te_avgR=stats(cap5(te))["avgR"]))
    res = pd.DataFrame(rows)
    res.to_pickle("grid.pkl")
    print("configs:", len(res))

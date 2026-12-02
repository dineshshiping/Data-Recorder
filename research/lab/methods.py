# 10 different SELL methods, same data / split / simulator / checks.
import csv
import numpy as np
import pandas as pd
from multi import df, S, short_sim, stats, TRAIN, TEST, first_per_day, ORL

c, o, a, v, hm = df.close, df.open, df.atr, df.vwap, df.hm
RISK = np.clip(1.2 * a, 0.0035 * c, 0.0125 * c).to_numpy()
raw = pd.read_pickle("feat.pkl")
key = pd.MultiIndex.from_arrays([df.sym, df.date])

op = raw[raw.hm == 915].set_index(["sym", "date"])
df["gap"] = ((op.open / op.prev_close - 1) * 100).reindex(key).to_numpy()
day = raw.groupby(["sym", "date"]).agg(dl=("low", "min")).reset_index().sort_values(["sym", "date"])
day["pdl"] = day.groupby("sym").dl.shift(1)
df["pdl"] = day.set_index(["sym", "date"]).pdl.reindex(key).to_numpy()
f15 = raw[raw.hm <= 925].groupby(["sym", "date"]).agg(o15=("open", "first"), c15=("close", "last"),
                                                      h15=("high", "max"), l15=("low", "min"))
red = (f15.c15 < f15.o15) & ((f15.c15 - f15.l15) <= 0.25 * (f15.h15 - f15.l15))
df["red_drive"] = red.reindex(key).fillna(False).to_numpy().astype(bool)
ind = {r["Symbol"]: r["Industry"] for r in csv.DictReader(open("n200.csv"))}
df["sector"] = df.sym.map(ind)
df["sec_chg"] = df.groupby(["sector", "dt"]).day_chg.transform("mean")
G = [df.sym, df.date]
prev_above = ((c > v).astype(int).groupby(G).shift(1) == 1)

ORB = (hm >= 930) & (hm <= 1100) & (c < ORL[3]) & (df.rvol >= 1.5) & (df.clv <= 0.4) & (df.day_chg < 0)
M = {
    "1 ORB SELL (base)": ORB,
    "2 ORB SELL 09:30-10:00, no big gap-down": ORB & (hm <= 1000) & (df.gap >= -0.5),
    "3 Gap-up fade (gap >1%, ORB low break)": (hm >= 930) & (hm <= 1100) & (c < ORL[3]) & (df.gap > 1.0) & (df.clv <= 0.4),
    "4 Prev-day LOW break": (hm >= 930) & (hm <= 1430) & (c < df.pdl) & (df.dl_prev >= df.pdl) & (df.rvol >= 1.5) & (df.clv <= 0.4),
    "5 First close below VWAP (after above)": (hm >= 1000) & (hm <= 1400) & (c < v) & prev_above & (df.rvol >= 1.5) & (df.clv <= 0.3) & (df.day_chg < 0),
    "6 Afternoon day-low break 13:00-14:30": (hm >= 1300) & (hm <= 1430) & (c < df.dl_prev) & (df.rvol >= 1.5) & (df.clv <= 0.4),
    "7 Red opening drive, sell 09:35": (hm == 930) & df.red_drive & (df.day_chg < 0),
    "8 ORB SELL + sector also down": ORB & (df.sec_chg < 0),
    "9 ORB SELL + weaker than Nifty": ORB & (df.rs15 <= -0.3),
}


def weakest5_at_10():
    """10 Cross-section: at 10:00 sell the 5 stocks weakest vs Nifty (day change) that are below VWAP."""
    x = df[(hm == 955) & (c < v)].copy()
    x["rel"] = x.day_chg - x.n_day
    return np.sort(x.sort_values("rel").groupby("date").head(5).index.to_numpy())


def control(mask_window):
    rng = np.random.default_rng(5)
    pool = df[mask_window]
    pick = pool.groupby(["sym", "date"]).sample(1, random_state=int(rng.integers(1e9))).index.to_numpy()
    return short_sim(pick, RISK[pick])


def wo_best3(t):
    d = t.groupby("date").R.sum().sort_values()
    return round(d.iloc[:-3].sum(), 1) if len(d) > 3 else np.nan


def row(name, idx, ctl=None):
    t = short_sim(idx, RISK[idx])
    t2 = short_sim(idx, RISK[idx], cost=0.001)
    tr, te = t[t.date.isin(TRAIN)], t[t.date.isin(TEST)]
    s1, s2 = stats(tr), stats(te)
    out = dict(method=name, tr_n=s1["n"], tr_avgR=s1["avgR"], te_n=s2["n"], te_avgR=s2["avgR"], te_PF=s2["PF"],
               win=stats(t)["win"], all_wo_best3=wo_best3(t), cost010_all=stats(t2)["avgR"],
               cost010_te=stats(t2[t2.date.isin(TEST)])["avgR"])
    if ctl is not None:
        out["control_all"] = stats(ctl)["avgR"]
    return out


if __name__ == "__main__":
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 20)
    rows = []
    for name, m in M.items():
        idx = first_per_day(m)
        win = m.copy()
        rows.append(row(name, idx))
        print("done", name, flush=True)
    rows.append(row("10 Weakest 5 vs Nifty at 10:00", weakest5_at_10()))
    r = pd.DataFrame(rows)
    ctl_morning = control((hm >= 930) & (hm <= 1100) & (df.day_chg < 0))
    print("\nCONTROL random SELL 09:30-11:00 on a red stock: avgR", stats(ctl_morning)["avgR"],
          "| train", stats(ctl_morning[ctl_morning.date.isin(TRAIN)])["avgR"], "| test", stats(ctl_morning[ctl_morning.date.isin(TEST)])["avgR"])
    print(r.to_string(index=False))
    r.to_pickle("methods.pkl")

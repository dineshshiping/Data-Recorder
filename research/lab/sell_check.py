import numpy as np
import pandas as pd
import lab
import sim
from lab import df, S, stats, TRAIN, TEST
from sell import SIG, FILT, run_sell, concentration

c, a = df.close, df.atr


def show(name, t):
    tr, te = t[t.date.isin(TRAIN)], t[t.date.isin(TEST)]
    s1, s2 = stats(tr), stats(te)
    print(f"{name:44} TRAIN n={s1['n']:5} win={s1['win']:5} avgR={s1['avgR']:+.3f} PF={s1['PF']:.2f} | "
          f"TEST n={s2['n']:4} win={s2['win']:5} avgR={s2['avgR']:+.3f} PF={s2['PF']:.2f} | test w/o best3 {concentration(te)['without_best3'] if len(te) else '-'}")


ORB = SIG["ORB_15M_LOW_BREAK"]
for fn in ("none", "stock_day_down", "nifty_day_down"):
    print(f"\n######## ORB 15m LOW BREAK SELL, filter = {fn}, exit 15:15")
    m = ORB & FILT[fn]
    t = run_sell(m, None)
    show("base (stop 1.2 ATR, cost 0.05%)", t)
    # control: random SELL bar in the same window, same filter, same exits
    rng = np.random.default_rng(11)
    pool = df[(df.hm >= 930) & (df.hm <= 1100) & (FILT[fn] if fn != "none" else True)]
    ctl = []
    for k in range(3):
        pick = pool.groupby(["sym", "date"]).sample(1, random_state=int(rng.integers(1e9))).index.to_numpy()
        x = S.run(pick, np.zeros(len(pick), bool), np.clip(1.2 * a, 0.0035 * c, 0.0125 * c).to_numpy()[pick], None)
        x["date"] = df.date.to_numpy()[x.row]
        ctl.append((stats(x[x.date.isin(TRAIN)])["avgR"], stats(x[x.date.isin(TEST)])["avgR"]))
    print(f"{'CONTROL random SELL 09:30-11:00 (3 runs)':44} train avgR {[float(p[0]) for p in ctl]} | test avgR {[float(p[1]) for p in ctl]}")
    sim.COST = 0.001; show("cost 0.10% (double)", run_sell(m, None)); sim.COST = 0.0005
    for sm in (0.8, 1.6, 2.0):
        show(f"stop {sm} ATR", run_sell(m, None, stop_mult=sm))
    show("window 09:30-10:00", run_sell(m & (df.hm <= 1000), None))
    show("window 10:05-11:00", run_sell(m & (df.hm > 1000), None))
    t["month"] = pd.to_datetime(t.date).dt.strftime("%Y-%m")
    print("   by month:", {mo: (s["n"], s["avgR"]) for mo, g in t.groupby("month") for s in [stats(g)]})
    print("   1 Dec:", stats(t[t.date == pd.Timestamp("2026-12-01").date()]))

    # market regime (known only after the day): Nifty closed up vs down that day
    n = df.groupby("date").n_day.last()
    t["nifty_closed"] = np.where(t.date.map(n) > 0, "UP day", "DOWN day")
    print("   by Nifty day close:", {k: (s["n"], s["avgR"]) for k, g in t.groupby("nifty_closed") for s in [stats(g)]})
    per_sym = t.groupby("sym").R.sum().sort_values()
    print(f"   symbols traded {len(per_sym)} | top 10 symbols give {per_sym.tail(10).sum():.1f}R of total {per_sym.sum():.1f}R")
    # only 5 trades per day: picking rule decided on TRAIN, then applied to TEST
    t["rs_neg"] = -t.rs15
    for key, nm in (("dt", "earliest"), ("rvol", "highest RVOL"), ("rs_neg", "weakest vs Nifty")):
        pick = (t.sort_values("dt").groupby("date").head(5) if key == "dt"
                else t.sort_values(key, ascending=False).groupby("date").head(5))
        show(f"   5/day by {nm}", pick)

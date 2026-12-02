import numpy as np
import pandas as pd
import lab
import sim
from lab import df, S, SIG, FILT, first_per_day, stats, TRAIN, TEST

c, a = df.close, df.atr


def run_orb(stop_mult=1.2, tgt=None, cost=0.0005, filt="nifty_day", start=930, end=1100, rvol=1.5):
    sim.COST = cost
    orh = lab.orh; orl = lab.orl
    base_b = (df.hm >= start) & (df.hm <= end) & (c > orh) & (df.rvol >= rvol) & (df.clv >= 0.6)
    base_s = (df.hm >= start) & (df.hm <= end) & (c < orl) & (df.rvol >= rvol) & (df.clv <= 0.4)
    fb, fs = FILT[filt]
    rb, rs = first_per_day(base_b & fb), first_per_day(base_s & fs)
    idx = np.r_[rb, rs]
    buy = np.r_[np.ones(len(rb), bool), np.zeros(len(rs), bool)]
    risk = np.clip(stop_mult * a, 0.0035 * c, 0.0125 * c).to_numpy()[idx]
    t = S.run(idx, buy, risk, tgt)
    for k in ("date", "dt", "sym", "rvol", "rs15", "hm"):
        t[k] = df[k].to_numpy()[t.row]
    sim.COST = 0.0005
    return t


def line(name, t):
    a, b = t[t.date.isin(TRAIN)], t[t.date.isin(TEST)]
    print(f"{name:42} | TRAIN {stats(a)} | TEST {stats(b)}")


t = run_orb()
print("== ORB 15m + Nifty day direction, stop 1.2 ATR, exit 15:15, cost 0.05%")
line("base", t)
t["month"] = pd.to_datetime(t.date).dt.strftime("%Y-%m")
for m, g in t.groupby("month"):
    print(f"   month {m}: {stats(g)}")
line("BUY only", t[t.buy]); line("SELL only", t[~t.buy])
for sm in (0.8, 1.0, 1.6, 2.0):
    line(f"stop {sm} ATR", run_orb(stop_mult=sm))
for tg in (1.0, 2.0, 3.0):
    line(f"target {tg}R (else 15:15)", run_orb(tgt=tg))
line("cost 0.10% (double)", run_orb(cost=0.001))
line("window 09:30-10:00 only", run_orb(end=1000))
line("rvol >= 2.5", run_orb(rvol=2.5))
line("no Nifty filter", run_orb(filt="none"))

te = t[t.date.isin(TEST)]
day = te.groupby("date").R.sum().sort_values()
print("\n== TEST days:", len(day), "| positive days", (day > 0).sum(), "| best 3 days", day.tail(3).round(1).to_dict())
print("   TEST total R", round(day.sum(), 1), "| without best 3 days", round(day.iloc[:-3].sum(), 1),
      "| worst day", round(day.iloc[0], 1))
print("   1 Dec:", stats(te[te.date == pd.Timestamp("2026-12-01").date()]))

print("\n== only 5 trades per day (like DAILY_MAX_ALERTS), how they are picked:")
for name, key, asc in (("earliest (ties random)", "dt", True), ("highest RVOL", "rvol", False),
                       ("strongest RS vs Nifty", "rs_abs", False)):
    x = t.copy(); x["rs_abs"] = x.rs15.abs()
    x = x.sort_values(["dt", key] if key != "dt" else ["dt", "sym"], ascending=[True, asc] if key != "dt" else True)
    pick = x.sort_values([key] if key != "dt" else ["dt"], ascending=asc).groupby("date").head(5) if key != "dt" \
        else x.groupby("date").head(5)
    line(f"   top5/day by {name}", pick)

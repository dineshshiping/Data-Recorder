# Part 1: Gemini's suggestions tested on ORB SELL (09:30-09:45 range, 09:45-11:00, stock red, RVOL>=1.5, CLV<=0.4)
import numpy as np
import pandas as pd
from multi import df, ORL, first_per_day
from sim2 import sim, line

c, a, hm = df.close, df.atr, df.hm
m = (hm >= 930) & (hm <= 1100) & (c < ORL[3]) & (df.rvol >= 1.5) & (df.clv <= 0.4) & (df.day_chg < 0)
idx = first_per_day(m)
sell = np.zeros(len(idx), bool)


def risk(mult=1.2, lo=0.0035, hi=0.0125):
    return np.clip(mult * a, lo * c, hi * c).to_numpy()[idx]


print("[1A] TIME-STOP: exit if not +X R in favour within N minutes")
line("base (no time-stop)", sim(idx, sell, risk()))
for bars in (3, 4, 6):
    for x in (0.3, 0.5):
        line(f"time-stop {bars * 5} min, need +{x}R", sim(idx, sell, risk(), ts_bars=bars, ts_min=x))

print("\n[1B] BIGGER STOP when costs are realistic (0.12% per trade)")
for mult, lo in ((1.2, 0.0035), (1.2, 0.007), (1.6, 0.007), (2.0, 0.007), (2.0, 0.01), (2.5, 0.01)):
    t = sim(idx, sell, risk(mult, lo, max(lo, 0.0125) if lo < 0.0125 else 0.02), cost=0.0012)
    line(f"stop {mult} ATR, min {lo * 100:.1f}%, cost 0.12%", t)
print("  (same stops at cost 0.05%)")
for mult, lo in ((1.2, 0.0035), (2.0, 0.007)):
    line(f"stop {mult} ATR, min {lo * 100:.1f}%, cost 0.05%", sim(idx, sell, risk(mult, lo)))

print("\n[1C] NIFTY REGIME FILTER")
n = pd.read_pickle("bars5m.pkl")
n = n[n.sym == "NIFTY"].copy()
n["date"], n["hm"] = n.index.date, n.index.hour * 100 + n.index.minute
or45 = n[n.hm <= 955].groupby("date").agg(hi=("High", "max"), lo=("Low", "min"), op=("Open", "first"))
or30 = n[n.hm <= 940].groupby("date").agg(hi=("High", "max"), lo=("Low", "min"), op=("Open", "first"))
or45["w"] = (or45.hi - or45.lo) / or45.op * 100
or30["w"] = (or30.hi - or30.lo) / or30.op * 100
ncl = n.set_index(["date", "hm"]).Close
base = sim(idx, sell, risk())
base["n_w45"] = base.date.map(or45.w)
base["n_w30"] = base.date.map(or30.w)
base["n_now"] = [ncl.get((d, h), np.nan) for d, h in zip(base.date, base.hm)]
base["n_in45"] = (base.n_now <= base.date.map(or45.hi)) & (base.n_now >= base.date.map(or45.lo))
base["n_below30"] = base.n_now < base.date.map(or30.lo)
med45, med30 = or45.w.median(), or30.w.median()
print(f"  Nifty first-45-min range: median {med45:.2f}% | first-30-min: median {med30:.2f}%")
aft = base[base.hm >= 1000]
line("signals after 10:00 (all)", aft)
line("  ... Nifty 45m range NARROW (<median) -> Gemini: skip", aft[aft.n_w45 < med45])
line("  ... Nifty 45m range WIDE", aft[aft.n_w45 >= med45])
line("  ... Nifty still INSIDE its 45m range at signal", aft[aft.n_in45])
line("  ... Nifty OUTSIDE its 45m range at signal", aft[~aft.n_in45])
line("all signals: Nifty 30m range NARROW (<median)", base[base.n_w30 < med30])
line("all signals: Nifty 30m range WIDE", base[base.n_w30 >= med30])
line("all signals: Nifty below its 30m low (SELL with market)", base[base.n_below30])
line("all signals: Nifty not below its 30m low", base[~base.n_below30])

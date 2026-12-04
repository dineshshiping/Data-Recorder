# Overnight effect: buy the day's strongest stocks near the close, sell at the next open.
import numpy as np
import pandas as pd

d = pd.read_pickle("dlab.pkl")
d = d[d.liquid & d.open_f1.notna()].copy()
d["rk1"] = d.groupby("date").ret1.rank(pct=True)
d["year"] = d.date.dt.year
avg_night = d.groupby("date").night.transform("mean")


def show(name, m, cost):
    x = d[m]
    per = x.groupby("date").night.mean()
    t = per.mean() / (per.std() / np.sqrt(len(per)))
    yrs = x.groupby("year").night.mean() - cost
    print(f"  {name:50} n={len(x):6} gross {x.night.mean():+.3f}% | excess vs avg stock {(x.night - avg_night[m]).mean():+.3f}% "
          f"| t={t:+.1f} | net@{cost:.2f}% {x.night.mean() - cost:+.3f}% | years net>0: {int((yrs > 0).sum())}/{len(yrs)} | "
          f"worst night {x.night.min():+.1f}%")


print("[N1] 10 years daily (Yahoo, close -> next open)")
for cost in (0.30, 0.08):
    show("ALL liquid stocks (market overnight drift)", d.rk1.notna(), cost)
    show("top 5% gainers of the day", d.rk1 >= 0.95, cost)
    show("top 10% gainers", d.rk1 >= 0.90, cost)
    show("top 5% gainers, volume >= 2x", (d.rk1 >= 0.95) & (d.vr >= 2), cost)
    show("top 5% gainers, Nifty > 200DMA", (d.rk1 >= 0.95) & (d.n_up200 == True), cost)
    show("bottom 5% losers", d.rk1 <= 0.05, cost)
    print()
x = d[d.rk1 >= 0.95]
print("  top 5% gainers by year (gross %):", {int(k): round(v, 3) for k, v in x.groupby("year").night.mean().items()})
print("  all stocks by year (gross %):    ", {int(k): round(v, 3) for k, v in d.groupby("year").night.mean().items()})

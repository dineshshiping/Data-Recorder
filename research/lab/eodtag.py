# Does our engine's EOD tag (eod_loader.load_eod_context, +10 score bonus) predict the NEXT day's intraday move?
import numpy as np
import pandas as pd
from swing import d, SPLIT

g = d.groupby("sym")
med = g.dqa.transform(lambda s: s.rolling(20, min_periods=5).median())          # median incl. that day (like eod_loader)
ratio = d.dqa / med.replace(0, np.nan)
hits = (ratio >= 1.4).astype(int).groupby(d.sym).transform(lambda s: s.rolling(3, min_periods=1).sum())
cnt = d.dqa.notna().astype(int).groupby(d.sym).transform(lambda s: s.rolling(20, min_periods=1).sum())
spike = (cnt >= 5) & ((ratio >= 1.5) | (hits >= 2))
rng = d.ha - d.la
clv = np.where(rng < np.maximum(0.05, d.ca * 0.0005), 0.5, (d.ca - d.la) / rng.replace(0, np.nan))
d["tag"] = np.where(spike & (clv >= 0.65), "EOD_ACCUMULATION", np.where(spike & (clv <= 0.35), "EOD_DISTRIBUTION", "EOD_NEUTRAL"))
d["tag_next"] = g.tag.shift(1)                                                   # tag from yesterday's bhavcopy, used today
d["oc"] = (d.ca / d.oa - 1) * 100                                                # today's open -> close
d["oc_x"] = d.oc - d.groupby("date").oc.transform("mean")                        # vs all Nifty 200 stocks that day
x = d[d.tag_next.notna() & (d.date > d.date.min() + pd.Timedelta(days=40))]
print("next-day intraday (open -> close), gross, % ; 'vs all' = minus the average stock that day")
for tag in ("EOD_ACCUMULATION", "EOD_NEUTRAL", "EOD_DISTRIBUTION"):
    t = x[x.tag_next == tag]
    for nm, part in (("all", t), ("train", t[t.date < SPLIT]), ("test", t[t.date >= SPLIT])):
        print(f"  {tag:17} {nm:5} n={len(part):6} open->close {part.oc.mean():+.3f}% | vs all {part.oc_x.mean():+.3f}% | "
              f"up days {(part.oc > 0).mean() * 100:4.1f}%")
acc, dist = x[x.tag_next == "EOD_ACCUMULATION"], x[x.tag_next == "EOD_DISTRIBUTION"]
print(f"\n  BUY EOD_ACCUMULATION at open, sell at close, cost 0.05%: avg {acc.oc.mean() - 0.05:+.3f}%")
print(f"  SELL EOD_DISTRIBUTION at open, cover at close, cost 0.05%: avg {-dist.oc.mean() - 0.05:+.3f}%")

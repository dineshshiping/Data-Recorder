# Part 2: "Stocks in Play" = gap 1.5%..4% (either side) + heavy opening volume. Intraday, 5-minute Yahoo bars.
import numpy as np
import pandas as pd
from multi import df, first_per_day, ORL, ORH
from sim2 import sim, line

raw = pd.read_pickle("feat.pkl")
key = pd.MultiIndex.from_arrays([df.sym, df.date])
op = raw[raw.hm == 915].set_index(["sym", "date"])
gap = ((op.open / op.prev_close - 1) * 100)
f15 = raw[raw.hm <= 925].groupby(["sym", "date"]).agg(h15=("high", "max"), l15=("low", "min"), v15=("volume", "sum"),
                                                      m15=("slot_med", "sum"))
f15["orv"] = f15.v15 / f15.m15.replace(0, np.nan)
df["gap"] = gap.reindex(key).to_numpy()
df["h15"], df["l15"], df["orv"] = (f15[k].reindex(key).to_numpy() for k in ("h15", "l15", "orv"))
c, a, v, hm = df.close, df.atr, df.vwap, df.hm

SIP_UP = df.gap.between(1.5, 4.0) & (df.orv >= 2.0)
SIP_DN = df.gap.between(-4.0, -1.5) & (df.orv >= 2.0)
days = df[SIP_UP | SIP_DN].drop_duplicates(["sym", "date"])
print(f"Stocks in Play: {len(days)} stock-days over {df.date.nunique()} days "
      f"(avg {len(days) / df.date.nunique():.1f}/day; gap-up {int(SIP_UP[days.index].sum())}, gap-down {int(SIP_DN[days.index].sum())})")


def go(name, buy_mask, sell_mask, **kw):
    rb, rs = first_per_day(buy_mask), first_per_day(sell_mask)
    idx = np.r_[rb, rs]
    buy = np.r_[np.ones(len(rb), bool), np.zeros(len(rs), bool)]
    lo = kw.pop("min_stop", 0.0035)
    risk = np.clip(kw.pop("stop", 1.2) * a, lo * c, max(lo, 0.0125) * c).to_numpy()[idx]
    t = sim(idx, buy, risk, **kw)
    line(name, t)
    return t


W = (hm >= 930) & (hm <= 1100)
P = {
    "P1 gap-and-go: break of 09:15-09:30 range in gap dir": (W & SIP_UP & (c > df.h15) & (c > v), W & SIP_DN & (c < df.l15) & (c < v)),
    "P2 break of 09:30-09:45 range in gap dir": ((hm >= 945) & (hm <= 1100) & SIP_UP & (c > ORH[3]) & (df.clv >= 0.6),
                                                (hm >= 945) & (hm <= 1100) & SIP_DN & (c < ORL[3]) & (df.clv <= 0.4)),
    "P3 VWAP-hold pullback in gap dir (09:45-11:30)": ((hm >= 945) & (hm <= 1130) & SIP_UP & (df.low <= v * 1.001) & (c > v) & (df.clv >= 0.6),
                                                      (hm >= 945) & (hm <= 1130) & SIP_DN & (df.high >= v * 0.999) & (c < v) & (df.clv <= 0.4)),
    "P4 gap FADE: break of 09:15-09:30 range AGAINST gap": (W & SIP_DN & (c > df.h15) & (c > v), W & SIP_UP & (c < df.l15) & (c < v)),
    "P5 plain: enter 09:30 in gap direction, hold": ((hm == 930) & SIP_UP, (hm == 930) & SIP_DN),
}
CTRL = ((hm == 930), (hm == 930) & False)
print("\n[2A] cost 0.05%, stop 1.2 ATR (min 0.35%), exit 15:15")
res = {k: go(k, b, s) for k, (b, s) in P.items()}
print("\n[2B] same, BUY side and SELL side separately")
for k, t in res.items():
    line(k[:24] + " BUY only", t[t.buy]); line(k[:24] + " SELL only", t[~t.buy])
print("\n[2C] realistic cost 0.12%, bigger stop 2 ATR (min 0.7%)")
for k, (b, s) in P.items():
    go(k + " (0.12%, 2ATR)", b, s, cost=0.0012, stop=2.0, min_stop=0.007)
print("\n[2D] control: every stock at 09:30 (BUY) and every gap stock that is NOT in play")
go("all stocks BUY 09:30 hold", (hm == 930), (hm == 930) & False)
go("gap 1.5-4% but opening volume < 2x, gap dir", (hm == 930) & df.gap.between(1.5, 4) & (df.orv < 2), (hm == 930) & df.gap.between(-4, -1.5) & (df.orv < 2))

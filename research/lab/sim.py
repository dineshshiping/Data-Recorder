# Trade simulator: signal at bar close, entry next bar open, stop / target on later bars,
# stop wins if both touch in the same bar (conservative), time exit at 15:15, cost 0.05% of price per trade.
import numpy as np
import pandas as pd

COST = 0.0005


class Sim:
    def __init__(self, df):
        self.df = df.reset_index(drop=True)
        d = self.df
        self.o, self.h, self.l, self.c = (d[k].to_numpy(float) for k in ("open", "high", "low", "close"))
        self.hm = d.hm.to_numpy()
        key = (d.sym + "|" + d.date.astype(str)).to_numpy()
        change = np.r_[True, key[1:] != key[:-1]]
        gid = np.cumsum(change) - 1
        last = np.r_[np.flatnonzero(change)[1:] - 1, len(d) - 1]
        self.day_end = last[gid]
        self.dates = sorted(set(d.date))

    def run(self, idx, buy, risk, tgt_r):
        """idx: signal rows; buy: bool array; risk: price distance to stop; tgt_r: target in R (None = time exit)."""
        out = []
        for i, b, rk in zip(idx, buy, risk):
            j0, j1 = i + 1, self.day_end[i]
            if j0 > j1 or self.hm[j0] > 1510 or not (rk > 0):
                continue
            e = self.o[j0]
            sl = e - rk if b else e + rk
            tp = (e + tgt_r * rk if b else e - tgt_r * rk) if tgt_r else None
            px = None
            for j in range(j0, j1 + 1):
                if self.hm[j] >= 1515:
                    px = self.o[j]; break
                if b:
                    if self.l[j] <= sl: px = min(sl, self.o[j]); break
                    if tp is not None and self.h[j] >= tp: px = max(tp, self.o[j]); break
                else:
                    if self.h[j] >= sl: px = max(sl, self.o[j]); break
                    if tp is not None and self.l[j] <= tp: px = min(tp, self.o[j]); break
                px = self.c[j]
            r = ((px - e) if b else (e - px)) / rk - COST * e / rk
            out.append((i, b, r))
        return pd.DataFrame(out, columns=["row", "buy", "R"])

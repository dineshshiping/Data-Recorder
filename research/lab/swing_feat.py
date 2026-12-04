# Daily features from NSE sec_bhavdata_full (EQ, Nifty 200). Prices adjusted for splits/bonus using PREV_CLOSE.
import glob
import numpy as np
import pandas as pd

rows = []
for f in sorted(glob.glob("bhav/*.csv")):
    d = pd.read_csv(f)
    if len(d):
        rows.append(d)
df = pd.concat(rows)
df["date"] = pd.to_datetime(df.DATE1.str.strip(), format="%d-%b-%Y")
num = ["PREV_CLOSE", "OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE", "CLOSE_PRICE", "TTL_TRD_QNTY", "DELIV_QTY", "DELIV_PER", "TURNOVER_LACS"]
for c in num:
    df[c] = pd.to_numeric(df[c].astype(str).str.strip().replace("-", np.nan), errors="coerce")
df = df.drop_duplicates(["SYMBOL", "date"]).sort_values(["SYMBOL", "date"]).reset_index(drop=True)
df = df.rename(columns={"SYMBOL": "sym", "OPEN_PRICE": "o", "HIGH_PRICE": "h", "LOW_PRICE": "l", "CLOSE_PRICE": "c",
                        "PREV_CLOSE": "pc", "TTL_TRD_QNTY": "vol", "DELIV_QTY": "dq", "DELIV_PER": "dp", "TURNOVER_LACS": "to"})
g = df.groupby("sym")
# NSE PREV_CLOSE is NOT adjusted on an ex-date. Split/bonus = one-day ratio c/pc outside 0.6..1.45 (natural moves
# of that size do not happen in Nifty 200); factor = open/prev_close of that day.
raw = df.c / df.pc
ca_day = (raw < 0.6) | (raw > 1.45)
from fractions import Fraction
def _snap(x):  # 10:1 split -> 0.1, 1:1 bonus -> 0.5, 1:2 bonus -> 2/3 ... (keeps the real ex-date gap)
    f = float(Fraction(x).limit_denominator(10))
    return f if abs(f / x - 1) < 0.06 else x
fac = (df.o / df.pc).where(ca_day, 1.0).fillna(1.0).map(_snap)
adj = fac.groupby(df.sym).transform(lambda s: s[::-1].cumprod()[::-1].shift(-1).fillna(1.0))
for k in ("o", "h", "l", "c"):
    df[k + "a"] = df[k] * adj
df["pca"] = df.pc * adj * fac.where(~ca_day, 1.0)   # adjusted previous close (same scale as today)
df.loc[ca_day, "pca"] = df.loc[ca_day, "pc"] * adj[ca_day] * fac[ca_day]
df["dqa"] = df.dq / adj                                 # shares adjust the other way
df["vola"] = df.vol / adj
g = df.groupby("sym")
df["ret"] = df.c / (df.pc * fac) - 1                    # NSE previous close handles missing sessions
tr = np.maximum(df.ha - df.la, np.maximum((df.ha - g.ca.shift(1)).abs(), (df.la - g.ca.shift(1)).abs()))
df["atr"] = tr.groupby(df.sym).transform(lambda s: s.rolling(14, min_periods=10).mean())
df["atr_pct"] = df.atr / df.ca * 100
df["hh10"] = g.ha.transform(lambda s: s.shift(1).rolling(10).max())
df["ll10"] = g.la.transform(lambda s: s.shift(1).rolling(10).min())
df["hh20"] = g.ha.transform(lambda s: s.shift(1).rolling(20).max())
df["rng10"] = (df.hh10 - df.ll10) / df.ca * 100
df["rng10_rank"] = g.rng10.transform(lambda s: s.rolling(120, min_periods=60).rank(pct=True))
df["dq_med20"] = g.dqa.transform(lambda s: s.shift(1).rolling(20, min_periods=15).median())
df["dratio"] = df.dqa / df.dq_med20
df["dratio5"] = g.dratio.transform(lambda s: s.rolling(5).mean())
df["vratio"] = df.vola / g.vola.transform(lambda s: s.shift(1).rolling(20, min_periods=15).median())
df["clv"] = ((df.ca - df.la) / (df.ha - df.la).replace(0, np.nan)).fillna(0.5)
df["ma50"] = g.ca.transform(lambda s: s.rolling(50).mean())
df["dn3"] = g.ret.transform(lambda s: (s < 0).astype(int).rolling(3).sum()) == 3
df["to_med"] = g.to.transform(lambda s: s.rolling(20, min_periods=10).median())
# market proxy = equal-weight Nifty 200 daily return
mkt = df.groupby("date").ret.mean().rename("mret")
df = df.merge(mkt, on="date", how="left")
m = mkt.to_frame()
m["midx"] = (1 + m.mret.fillna(0)).cumprod()
m["mma20"] = m.midx.rolling(20).mean()
df = df.merge(m[["midx", "mma20"]], on="date", how="left")
df.to_pickle("swing.pkl")
print(df.shape, df.date.min().date(), df.date.max().date(), df.sym.nunique(), "symbols",
      "| corporate-action days fixed:", int(ca_day.sum()))

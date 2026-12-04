# Hourly intraday research (Yahoo 60m, ~3 years). Bars start 09:15,10:15,...,14:15 (+ short 15:15 bar).
import numpy as np
import pandas as pd

h = pd.read_pickle("hourly2y.pkl").rename(columns=str.lower)
h["date"], h["hm"] = h.index.date, h.index.hour * 100 + h.index.minute
# previous close from the hourly data itself (daily Yahoo closes are dividend-adjusted and would fake gaps)
lastbar = h.sort_index().groupby(["sym", "date"]).close.last().rename("pc_h").reset_index()
lastbar["pc_h"] = lastbar.groupby("sym").pc_h.shift(1)
h = h[h.hm.isin([915, 1015, 1115, 1215, 1315, 1415])].reset_index(drop=False)
dd = pd.read_pickle("daily10y.pkl").rename(columns=str.lower)
dd.index = pd.to_datetime(dd.index).tz_localize(None).normalize()
dd = dd.reset_index().rename(columns={"index": "date", "Date": "date"})
dd["date"] = dd.date.dt.date
dd = dd.sort_values(["sym", "date"])
dd["pc"] = dd.groupby("sym").close.shift(1)
dd["atr_d"] = (dd.high - dd.low).groupby(dd.sym).transform(lambda s: s.shift(1).rolling(14, min_periods=10).mean())
dd["vol20"] = dd.groupby("sym").volume.transform(lambda s: s.shift(1).rolling(20, min_periods=15).mean())
wide = {}
for k in ("open", "high", "low", "close", "volume"):
    wide[k] = h.pivot_table(index=["sym", "date"], columns="hm", values=k)
day = pd.concat({k: v for k, v in wide.items()}, axis=1)
day.columns = [f"{a}_{b}" for a, b in day.columns]
day = day.reset_index().merge(dd[["sym", "date", "pc", "atr_d", "vol20", "close"]].rename(columns={"close": "dclose"}),
                              on=["sym", "date"], how="left")
day = day.merge(lastbar, on=["sym", "date"], how="left")
day["atr_d"] = day.atr_d / day.pc              # as a fraction of price (scale-free), then switch pc to hourly close
day["pc"] = day.pc_h
day["atr_d"] = day.atr_d * day.pc
day = day.dropna(subset=["open_915", "close_1415", "pc", "atr_d"])
nif = day[day.sym == "NIFTY"].set_index("date")
st = day[day.sym != "NIFTY"].copy()
for c in ("open_915", "high_915", "low_915", "close_915", "close_1015", "open_1415", "close_1315", "low_1015", "high_1015"):
    st["n_" + c] = st.date.map(nif[c])
st["n_pc"] = st.date.map(nif.pc)
dates = sorted(st.date.unique())
cut1, cut2 = dates[len(dates) // 2], dates[3 * len(dates) // 4]
st["period"] = np.where(st.date < cut1, "A", np.where(st.date < cut2, "B", "C"))
st["liquid"] = (st.pc * st.vol20) >= 5e7
st = st[st.liquid]
print("stock-days", len(st), "| days", len(dates), dates[0], "->", dates[-1], "| A <", cut1, "| C >=", cut2)
st.to_pickle("hday.pkl")

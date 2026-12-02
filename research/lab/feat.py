# Features on 5-minute bars, no lookahead: everything known at the CLOSE of bar t; trades enter at bar t+1 OPEN.
import numpy as np
import pandas as pd


def build():
    df = pd.read_pickle("bars5m.pkl").rename(columns=str.lower)
    df = df[df.volume.notna()]
    df["date"] = df.index.date
    df["hm"] = df.index.hour * 100 + df.index.minute
    df = df.reset_index().rename(columns={"Datetime": "dt", "index": "dt"})
    df = df.sort_values(["sym", "dt"]).reset_index(drop=True)
    g = df.groupby(["sym", "date"], sort=False)
    tp = (df.high + df.low + df.close) / 3.0
    df["pv"] = tp * df.volume
    df["vwap"] = g.pv.cumsum() / g.volume.cumsum().replace(0, np.nan)
    df["vwap_prev"] = g.vwap.shift(1)
    df["vwap_slope"] = (df.vwap - df.vwap_prev) / df.vwap_prev * 100.0
    df["dh_prev"] = g.high.cummax().groupby([df.sym, df.date]).shift(1)   # day high before this bar
    df["dl_prev"] = g.low.cummin().groupby([df.sym, df.date]).shift(1)
    df["day_open"] = g.open.transform("first")
    gs = df.groupby("sym", sort=False)
    df["prev_close"] = gs.close.shift(1).where(df.hm == 915)
    df["prev_close"] = df.groupby(["sym", "date"]).prev_close.transform("first")
    pc = gs.close.shift(1)
    tr = np.maximum(df.high - df.low, np.maximum((df.high - pc).abs(), (df.low - pc).abs()))
    df["atr"] = tr.groupby(df.sym).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean().shift(0))
    rng = (df.high - df.low).replace(0, np.nan)
    df["clv"] = ((df.close - df.low) / rng).fillna(0.5)
    df["low_wick"] = (np.minimum(df.open, df.close) - df.low) / rng
    df["up_wick"] = (df.high - np.maximum(df.open, df.close)) / rng
    # RVOL: volume vs median of the same time slot over the previous 10 sessions (strictly prior days)
    slot = df.pivot_table(index=["sym", "date"], columns="hm", values="volume")
    med = slot.groupby(level=0).transform(lambda x: x.shift(1).rolling(10, min_periods=5).median())
    med = med.stack().rename("slot_med").reset_index()
    df = df.merge(med, on=["sym", "date", "hm"], how="left")
    df["rvol"] = df.volume / df.slot_med.replace(0, np.nan)
    df["day_chg"] = (df.close - df.prev_close) / df.prev_close * 100.0
    return df


def add_nifty(df):
    n = df[df.sym == "NIFTY"][["dt", "close", "prev_close"]].rename(columns={"close": "n_close", "prev_close": "n_pc"})
    n = n.sort_values("dt")
    n["n_chg15"] = (n.n_close / n.n_close.shift(3) - 1) * 100.0        # last 3 bars = 15 minutes
    n["n_day"] = (n.n_close / n.n_pc - 1) * 100.0
    df = df[df.sym != "NIFTY"].merge(n[["dt", "n_chg15", "n_day"]], on="dt", how="left")
    s15 = df.groupby(["sym", "date"]).close.shift(3)
    df["chg15"] = (df.close / s15 - 1) * 100.0
    df["rs15"] = df.chg15 - df.n_chg15
    return df


if __name__ == "__main__":
    df = add_nifty(build())
    df.to_pickle("feat.pkl")
    print(df.shape, df[["rvol", "atr", "vwap", "n_chg15"]].describe().loc[["count", "mean", "50%"]].round(3))

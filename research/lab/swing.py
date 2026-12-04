# Swing / BTST research on NSE daily data with delivery. Signals at day-t close; costs per round trip.
import numpy as np
import pandas as pd

d = pd.read_pickle("swing.pkl").sort_values(["sym", "date"]).reset_index(drop=True)
d["AVG_PRICE"] = pd.to_numeric(d.AVG_PRICE, errors="coerce")
d["vwap_a"] = d.AVG_PRICE * (d.ca / d.c)
O, H, L, C = (d[k].to_numpy(float) for k in ("oa", "ha", "la", "ca"))
ATR = d.atr.to_numpy(float)
MIDX = d.midx.to_numpy(float)
DATE = d.date.to_numpy()
sym = d.sym.to_numpy()
last = np.r_[np.flatnonzero(sym[1:] != sym[:-1]), len(d) - 1]
END = np.repeat(last, np.diff(np.r_[-1, last]))          # last row of this symbol
SPLIT = pd.Timestamp("2025-11-15")
TRAIN = d.date < SPLIT


def trades(mask, hold=3, entry="open", stop=None, cost=0.003):
    """One position per stock at a time. Returns DataFrame with net % return and market-relative %."""
    out, busy_until = [], {}
    for i in np.flatnonzero(mask.to_numpy()):
        s = sym[i]
        if busy_until.get(s, -1) >= i:
            continue
        j0 = i + 1                                          # first day after the signal
        jx = i + hold                                       # exit at close of this day
        if jx > END[i] or (entry == "open" and j0 > END[i]):
            continue
        e = C[i] if entry == "close" else O[j0]
        sl = e - stop * ATR[i] if stop else None
        px, xj = C[jx], jx
        if sl is not None:
            for j in range(j0, jx + 1):
                if L[j] <= sl:                                  # gap below the stop -> fill at the open
                    px, xj = min(sl, O[j]), j
                    break
        r = (px / e - 1) - cost
        mret = MIDX[xj] / MIDX[i] - 1                       # equal-weight Nifty 200 over the same days
        out.append((i, DATE[i], s, r * 100, (r - mret) * 100, xj))
        busy_until[s] = xj
    return pd.DataFrame(out, columns=["row", "date", "sym", "ret", "rel", "xrow"])


def st(t, col="ret"):
    if len(t) == 0:
        return "n=0"
    w = t[col][t[col] > 0].sum(); l = -t[col][t[col] <= 0].sum()
    return f"n={len(t):5} win={(t[col] > 0).mean() * 100:5.1f}% avg={t[col].mean():+.2f}% PF={w / l if l else np.inf:4.2f}"


def report(name, t):
    tr, te = t[t.date < SPLIT], t[t.date >= SPLIT]
    mo = t.groupby(pd.to_datetime(t.date).dt.to_period("M")).ret.sum().sort_values()
    print(f"  {name:44} ALL {st(t)} | vs mkt {t.rel.mean():+.2f}% | TRAIN avg {tr.ret.mean():+.2f}% | "
          f"TEST avg {te.ret.mean():+.2f}% (n={len(te)}) | w/o best 2 months {mo.iloc[:-2].sum() / max(1, len(t)):+.2f}%/trade")


ok = (d.to_med >= 500) & d.atr.notna() & d.dq_med20.notna() & d.rng10_rank.notna() & d.ma50.notna()   # liquid, warmed up
up_mkt = d.midx > d.mma20
METHODS = {
    "M1 Delivery accumulation + tight range BREAKOUT": ok & (d.rng10_rank <= 0.3) & (d.dratio5 >= 1.3) & (d.ca > d.hh10) & (d.clv >= 0.6) & (d.ca > d.vwap_a),
    "M2 Tight range breakout (no delivery rule)": ok & (d.rng10_rank <= 0.3) & (d.ca > d.hh10) & (d.clv >= 0.6) & (d.ca > d.vwap_a),
    "M3 20-day high breakout + volume 1.5x": ok & (d.ca > d.hh20) & (d.vratio >= 1.5) & (d.clv >= 0.6),
    "M4 Delivery spike >=1.5x + strong close (EOD_ACCUM)": ok & (d.dratio >= 1.5) & (d.clv >= 0.65) & (d.ret > 0),
    "M5 Delivery spike >=2.5x (any close)": ok & (d.dratio >= 2.5),
    "M6 Uptrend pullback (3 red days) + delivery 1.2x": ok & (d.ca > d.ma50) & d.dn3 & (d.dratio >= 1.2),
    "M7 Uptrend pullback (3 red days), no delivery": ok & (d.ca > d.ma50) & d.dn3,
    "M8 Delivery accumulation (5d avg 1.5x) above 50DMA": ok & (d.dratio5 >= 1.5) & (d.ca > d.ma50) & (d.clv >= 0.5),
}
CONTROL = ok

if __name__ == "__main__":
    print(f"data {d.date.min().date()} .. {d.date.max().date()} | train < {SPLIT.date()} | cost 0.30% round trip")
    print("\n[S1] CONTROL: buy every liquid stock-day (= market drift), same holds")
    for hold in (1, 3, 5):
        report(f"control hold {hold}d (next open)", trades(CONTROL, hold))
    print("\n[S2] METHODS, entry next-day open, hold 3 days, no stop")
    for k, m in METHODS.items():
        report(k, trades(m, 3))
    print("\n[S3] METHODS, BTST style: buy at signal-day close, hold 1 / 2 days")
    for k, m in METHODS.items():
        for h in (1, 2):
            report(f"{k[:36]} close->{h}d", trades(m, h, entry="close"))

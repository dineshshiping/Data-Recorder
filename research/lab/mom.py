# Momentum portfolio: rebalance every N trading days, hold top-K by 12-month return (skip last month), equal weight.
import numpy as np
import pandas as pd

d = pd.read_pickle("dlab.pkl")
d = d[d.liquid].copy()
px = d.pivot(index="date", columns="sym", values="close").sort_index()
op = d.pivot(index="date", columns="sym", values="open").sort_index()
ma200 = d.pivot(index="date", columns="sym", values="ma200").sort_index()
nif = pd.read_pickle("daily10y.pkl")
nif = nif[nif.sym == "NIFTY"].Close
nif.index = pd.to_datetime(nif.index).tz_localize(None).normalize()
nif = nif.reindex(px.index).ffill()
nup = nif > nif.rolling(200).mean()
dates = px.index


def run(K=10, every=21, look=252, skip=21, cost=0.003, regime=True, trend=True, start="2017-01-01"):
    eq, hold, curve = 1.0, [], []
    idx = [i for i in range(len(dates)) if dates[i] >= pd.Timestamp(start)]
    reb = idx[::every]
    for a, b in zip(reb, reb[1:] + [len(dates) - 1]):
        t = dates[a]
        score = px.iloc[a - skip] / px.iloc[a - look] - 1 if a - look >= 0 else None
        new = []
        if score is not None and (not regime or nup.iloc[a]):
            ok = score.dropna()
            if trend:
                ok = ok[(px.iloc[a] > ma200.iloc[a]).reindex(ok.index).fillna(False)]
            new = list(ok.sort_values(ascending=False).index[:K])
        turn = len(set(new) ^ set(hold)) / max(1, K)                 # fraction of the book that changes (one side)
        eq *= 1 - cost * turn / 2 * 2 / 2                            # cost applied on traded value (buy+sell ~ cost each)
        if new and a + 1 < len(dates):                               # trade at next day's open, hold to next rebalance open
            e, x = op.iloc[a + 1][new], op.iloc[min(b + 1, len(dates) - 1)][new]
            r = (x / e - 1).fillna(0).mean()
        else:
            r = 0.0
        eq *= 1 + r
        curve.append((t, eq))
        hold = new
    c = pd.Series(dict(curve))
    return c


def bench(start="2017-01-01"):
    e = px[px.index >= start]
    r = e.pct_change().mean(axis=1).fillna(0)
    return (1 + r).cumprod(), (nif[nif.index >= start] / nif[nif.index >= start].iloc[0])


def summ(c, name):
    yrs = (c.index[-1] - c.index[0]).days / 365.25
    cagr = c.iloc[-1] ** (1 / yrs) - 1
    dd = (c / c.cummax() - 1).min()
    per = {}
    for p, (s, e) in {"A 2017-21": ("2017", "2021-12-31"), "B 2022-24H1": ("2022", "2024-06-30"), "C 2024H2-26": ("2024-07", "2026-12-31")}.items():
        x = c[(c.index >= s) & (c.index <= e)]
        if len(x) > 1:
            yy = (x.index[-1] - x.index[0]).days / 365.25
            per[p] = f"{((x.iloc[-1] / x.iloc[0]) ** (1 / yy) - 1) * 100:+.1f}%/yr"
    print(f"  {name:52} CAGR {cagr * 100:+6.1f}% | max drawdown {dd * 100:6.1f}% | " + " | ".join(f"{k} {v}" for k, v in per.items()))


if __name__ == "__main__":
    ew, nf = bench()
    print("BENCHMARKS (no costs)")
    summ(ew, "equal-weight Nifty 200 (today's members), buy & hold")
    summ(nf, "Nifty 50 index, buy & hold")
    print("\nMOMENTUM, top 10, monthly (21 days), 12m-1m, above 200DMA, only when Nifty > 200DMA, cost 0.30%")
    summ(run(), "base")
    print("\nVARIANTS")
    for kw, nm in ((dict(K=5), "top 5"), (dict(K=20), "top 20"), (dict(K=30), "top 30"), (dict(every=10), "rebalance every 2 weeks"),
                   (dict(every=63), "rebalance every 3 months"), (dict(look=126), "6-month momentum"), (dict(skip=1), "no 1-month skip"),
                   (dict(regime=False), "no Nifty 200DMA filter"), (dict(trend=False), "no stock 200DMA filter"),
                   (dict(cost=0.006), "cost doubled 0.60%"), (dict(regime=False, trend=False), "pure momentum (no filters)")):
        summ(run(**kw), kw.__repr__() + " " + nm)
    print("\nCONTROL: random 10 stocks each month (5 seeds), same costs & filters")
    rng = np.random.default_rng(3)
    orig = pd.Series.sort_values
    for k in range(5):
        noise = pd.Series(rng.random(px.shape[1]), index=px.columns)
        pd.Series.sort_values = lambda self, ascending=True, **kw2: orig(noise.reindex(self.index), ascending=ascending)
        summ(run(), f"random pick seed {k}")
        pd.Series.sort_values = orig

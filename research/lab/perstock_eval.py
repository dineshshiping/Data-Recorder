import numpy as np
import pandas as pd

W = pd.read_pickle("perstock.pkl")
MIN = 15
ok = W[(W.n_A >= MIN) & (W.n_B >= 5) & (W.n_C >= 5)].copy()
print(f"pairs with >= {MIN} trades in A and some in B, C: {len(ok)} ({ok.sym.nunique()} stocks)")

print("\n[P1] PERSISTENCE: if a rule beat the average stock for a stock in A, does it still beat it in B / C?")
for a, b in (("A", "B"), ("A", "C"), ("B", "C")):
    r = ok[[f"ex_{a}", f"ex_{b}"]].corr(method="spearman").iloc[0, 1]
    print(f"  rank correlation of per-stock excess {a} -> {b}: {r:+.3f}   (0 = no memory, 1 = perfect)")
q = pd.qcut(ok.ex_A, 5, labels=["A worst 20%", "2", "3", "4", "A best 20%"])
print("\n  pairs grouped by A result -> average excess (%/trade) later:")
print(ok.groupby(q, observed=True)[["ex_A", "ex_B", "ex_C"]].mean().round(3).to_string())


def pick(df, by, k=1, min_t=None):
    """per stock: the k rules with the highest `by` in period A (optionally require a t-like strength)."""
    x = df.copy()
    if min_t is not None:
        x = x[x.ex_A * np.sqrt(x.n_A) / 2.0 >= min_t]          # crude t: daily excess sd ~2%
    return x.sort_values(by, ascending=False).groupby("sym").head(k)


def show(name, sel):
    w = lambda s, n: (s * n).sum() / n.sum()
    print(f"  {name:54} pairs {len(sel):5} | A ex {w(sel.ex_A, sel.n_A):+.3f}% | B ex {w(sel.ex_B, sel.n_B):+.3f}% "
          f"net {w(sel.net_B, sel.n_B):+.3f}% | C ex {w(sel.ex_C, sel.n_C):+.3f}% net {w(sel.net_C, sel.n_C):+.3f}%")


print("\n[P2] TRADING IT: choose per stock on A, trade those exact rules in B and C (excess vs avg stock, net after cost)")
show("each stock's BEST rule in A", pick(ok, "ex_A", 1))
show("each stock's best 3 rules in A", pick(ok, "ex_A", 3))
show("best rule, only if strong in A (t>=2)", pick(ok, "ex_A", 1, min_t=2))
show("best rule, only if strong in A (t>=3)", pick(ok, "ex_A", 1, min_t=3))
glob = ok.groupby("rule").apply(lambda x: (x.ex_A * x.n_A).sum() / x.n_A.sum(), include_groups=False).sort_values()
best_global = glob.index[-1]
show(f"SAME rule for all stocks (best overall in A): {best_global[:20]}", ok[ok.rule == best_global])
rng = np.random.default_rng(0)
rand = [ok.groupby("sym").sample(1, random_state=int(rng.integers(1e9))) for _ in range(20)]
rb = np.mean([(r.ex_B * r.n_B).sum() / r.n_B.sum() for r in rand]); rc = np.mean([(r.ex_C * r.n_C).sum() / r.n_C.sum() for r in rand])
print(f"  {'CONTROL: random rule per stock (20 runs)':54} B ex {rb:+.3f}% | C ex {rc:+.3f}%")
show("each stock's WORST rule in A (should be bad later if memory)", ok.sort_values("ex_A").groupby("sym").head(1))

print("\n[P3] stock 'personality': trending vs mean-reverting (lag-1 daily autocorrelation) - does it stay?")
d = pd.read_pickle("dlab.pkl")
d = d[d.liquid]
ac = d.groupby(["sym", "period"]).ret1.apply(lambda s: s.autocorr(1)).unstack()
print("  rank correlation of autocorrelation A->B", round(ac.A.rank().corr(ac.B.rank()), 3), "| A->C", round(ac.A.rank().corr(ac.C.rank()), 3), "| B->C", round(ac.B.rank().corr(ac.C.rank()), 3))
vol = d.groupby(["sym", "period"]).ret1.std().unstack()
print("  (for comparison) volatility A->C rank correlation", round(vol.A.rank().corr(vol.C.rank()), 3), " <- this is a trait that really persists")

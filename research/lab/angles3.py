from multi import *

t = pd.read_pickle("base_trades.pkl")
rng = np.random.default_rng(2026)

print("[A8] BOOTSTRAP (resample whole DAYS, 5000 times): how sure is the edge?")
for nm, x in (("all 54 days", t), ("test 14 days", t[t.date.isin(TEST)])):
    days = x.groupby("date").R.agg(["sum", "size"])
    s, n = days["sum"].to_numpy(), days["size"].to_numpy()
    boot = []
    for _ in range(5000):
        k = rng.integers(0, len(s), len(s))
        boot.append(s[k].sum() / n[k].sum())
    boot = np.array(boot)
    print(f"   {nm:13} avgR {x.R.mean():+.3f} | 90% range {np.percentile(boot, 5):+.3f} .. {np.percentile(boot, 95):+.3f} | chance avgR <= 0: {(boot <= 0).mean() * 100:.1f}%")

print("\n[A9] ACCOUNT VIEW: 5 trades per day (highest RVOL first), 1R = fixed rupee risk per trade")
p = t.sort_values("rvol", ascending=False).groupby("date").head(5).sort_values("dt")
day = p.groupby("date").R.sum()
eq = day.cumsum()
dd = (eq - eq.cummax()).min()
streak = mx = 0
for r in p.R:
    streak = streak + 1 if r <= 0 else 0
    mx = max(mx, streak)
print(f"   trades {len(p)} | total {day.sum():+.1f}R over {len(day)} days | avg/day {day.mean():+.2f}R | plus days {(day > 0).mean() * 100:.0f}%")
print(f"   worst day {day.min():+.1f}R | best day {day.max():+.1f}R | max drawdown {dd:+.1f}R | longest losing streak {mx} trades")
print("   example: risk Rs 1,000 per trade -> total Rs", f"{day.sum() * 1000:,.0f}", "| max drawdown Rs", f"{dd * 1000:,.0f}")
mc = []
r = p.R.to_numpy()
for _ in range(5000):
    x = rng.permutation(r).cumsum()
    mc.append((x - np.maximum.accumulate(x)).min())
print(f"   shuffled order (5000 runs): drawdown median {np.median(mc):+.1f}R, bad case (5%) {np.percentile(mc, 5):+.1f}R")

print("\n[A10] MIRROR RULE: ORB high break BUY + stock up on the day (same exits)")
b = orb_buy()
print("   BUY ", tt(b))
print("   SELL", tt(t))

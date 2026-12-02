from multi import *

t = BASE.copy()
print("BASE", all_(t))

print("\n[A5] STOCK GROUPS (all 54 days)")
t["price_grp"] = pd.cut(t.close, [0, 500, 2000, 1e9], labels=["<500", "500-2000", ">2000"])
t["atr_pct"] = t.atr / t.close * 100
t["vol_grp"] = pd.qcut(t.atr_pct, 3, labels=["low volatility", "mid volatility", "high volatility"])
turn = (df.close * df.volume).groupby([df.sym, df.date]).sum().groupby(level=0).median()
t["liq_grp"] = pd.qcut(t.sym.map(turn), 3, labels=["least liquid", "mid liquid", "most liquid"])
ind = {r["Symbol"]: r["Industry"] for r in csv.DictReader(open("n200.csv"))}
t["sector"] = t.sym.map(ind)
for col in ("price_grp", "vol_grp", "liq_grp"):
    for k, g in t.groupby(col, observed=True):
        print(f"   {col:9} {str(k):16} {all_(g)}")
sec = t.groupby("sector").agg(n=("R", "size"), avgR=("R", "mean")).query("n >= 60").sort_values("avgR")
print("   sectors (n>=60), worst 3:", {k: round(x, 2) for k, x in sec.avgR.head(3).items()},
      "| best 3:", {k: round(x, 2) for k, x in sec.avgR.tail(3).items()}, f"| positive {int((sec.avgR > 0).sum())} of {len(sec)}")
per = t.groupby("sym").R.sum().sort_values()
print(f"   remove the 10 best stocks: {all_(t[~t.sym.isin(per.tail(10).index)])} | remove 20 best: {all_(t[~t.sym.isin(per.tail(20).index)])}")

print("\n[A6] MARKET STATE KNOWN AT 09:30 (usable live)")
n = df[df.hm == 925][["date", "n_day"]].drop_duplicates("date").set_index("date").n_day   # Nifty vs prev close at 09:30
t["nifty_0930"] = t.date.map(n)
for nm, m in (("Nifty below prev close at 09:30", t.nifty_0930 < 0), ("Nifty above prev close at 09:30", t.nifty_0930 >= 0),
              ("Nifty gap < -0.3%", t.nifty_0930 < -0.3), ("Nifty flat -0.3..+0.3", t.nifty_0930.between(-0.3, 0.3)),
              ("Nifty gap > +0.3%", t.nifty_0930 > 0.3)):
    print(f"   {nm:34} {all_(t[m])}  (train {stats(t[m & t.date.isin(TRAIN)])['avgR']:+.3f} | test {stats(t[m & t.date.isin(TEST)])['avgR']:+.3f})")
for nm, m in (("stock gap down at open (<-0.5%)", t.sym.notna()),):
    pass
op = df[df.hm == 915].set_index(["sym", "date"])
gap = (op.open / op.prev_close - 1) * 100
t["gap"] = [gap.get((s, d), np.nan) for s, d in zip(t.sym, t.date)]
for nm, m in (("stock gapped DOWN > 0.5%", t.gap < -0.5), ("stock gap -0.5..+0.5%", t.gap.between(-0.5, 0.5)), ("stock gapped UP > 0.5%", t.gap > 0.5)):
    print(f"   {nm:34} {all_(t[m])}")

print("\n[A7] DAY OF WEEK")
t["dow"] = pd.to_datetime(t.date).dt.day_name()
for k in ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday"):
    print(f"   {k:10} {all_(t[t.dow == k])}")
t.to_pickle("base_trades.pkl")

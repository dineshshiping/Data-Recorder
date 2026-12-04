from swing import *

m = d.drop_duplicates("date").set_index("date").midx
print(f"equal-weight Nifty 200 over the period: {(m.iloc[-1] / m.iloc[0] - 1) * 100:+.1f}% | train half "
      f"{(m[m.index < SPLIT].iloc[-1] / m.iloc[0] - 1) * 100:+.1f}% | test half {(m.iloc[-1] / m[m.index < SPLIT].iloc[-1] - 1) * 100:+.1f}%")

print("\n[S4] GROSS (cost 0) vs control: is there ANY edge before costs? (entry next open)")
for hold in (3, 5, 10, 20):
    base = trades(CONTROL, hold, cost=0).ret.mean()
    cells = [f"control {base:+.2f}%"]
    for k in ("M1", "M3", "M4", "M5", "M7", "M8"):
        mk = next(v for kk, v in METHODS.items() if kk.startswith(k))
        cells.append(f"{k} {trades(mk, hold, cost=0).ret.mean() - base:+.2f}")
    print(f"  hold {hold:2}d: " + " | ".join(cells) + "   (methods shown as difference vs control)")

print("\n[S5] Longer holds with 2 ATR stop, cost 0.30%, only when market above its 20-day average")
for k in ("M1", "M3", "M4", "M7"):
    mk = next((kk, v) for kk, v in METHODS.items() if kk.startswith(k))
    for hold in (5, 10):
        report(f"{k} hold {hold}d stop 2ATR, all days", trades(mk[1], hold, stop=2.0))
        report(f"{k} hold {hold}d stop 2ATR, market up only", trades(mk[1] & up_mkt, hold, stop=2.0))
report("control hold 10d stop 2ATR, market up only", trades(CONTROL & up_mkt, 10, stop=2.0))

print("\n[S6] Short-term reversal (buy the day's biggest losers, mean reversion), hold 1-3 days")
for thr in (-3, -5):
    for hold in (1, 3):
        report(f"ret <= {thr}% & above 50DMA, hold {hold}d", trades(ok & (d.ret * 100 <= thr) & (d.ca > d.ma50), hold))
        report(f"ret <= {thr}%, any trend, hold {hold}d", trades(ok & (d.ret * 100 <= thr), hold))

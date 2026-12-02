from multi import *

print("BASE ORB SELL (15m range, 09:30-11:00, RVOL>=1.5, CLV<=0.4, stock down, stop 1.2 ATR, exit 15:15)")
print("   ", tt(BASE))

print("\n[A1] PARAMETER GRID (avg R, TRAIN | TEST): is it a broad plateau or a lucky spike?")
for k in (2, 3, 6):
    for end in (1000, 1100, 1200):
        cells = []
        for rv in (1.0, 1.5, 2.0, 2.5):
            t = orb_sell(k=k, end=end, rvol=rv)
            s1, s2 = stats(t[t.date.isin(TRAIN)]), stats(t[t.date.isin(TEST)])
            cells.append(f"rvol{rv}: {s1['avgR']:+.2f}|{s2['avgR']:+.2f}")
        print(f"   range {k * 5:2}m end {end}: " + "  ".join(cells))
for cl in (0.3, 0.5, 1.0):
    print(f"   CLV <= {cl}: ", tt(orb_sell(clv=cl)))

print("\n[A2] WALK-FORWARD: each ~2-week block on its own")
dates = lab.D
for i in range(0, len(dates), 9):
    blk = set(dates[i:i + 9])
    t = BASE[BASE.date.isin(blk)]
    print(f"   {min(blk)} .. {max(blk)}: {all_(t)} | totR {t.R.sum():+.1f}")

print("\n[A3] EXECUTION: late entry and slippage")
print("   entry 1 bar late (5 min)      ", tt(orb_sell(delay=1)))
print("   entry 2 bars late (10 min)    ", tt(orb_sell(delay=2)))
print("   extra slippage +0.05% (0.10%) ", tt(orb_sell(cost=0.001)))
print("   extra slippage +0.10% (0.15%) ", tt(orb_sell(cost=0.0015)))

print("\n[A4] EXITS")
for nm, kw in (("exit 13:30", dict(exit_hm=1330)), ("exit 14:30", dict(exit_hm=1430)), ("exit 15:15 (base)", {}),
               ("stop to entry after +1R", dict(be_after=1.0)), ("stop to entry after +2R", dict(be_after=2.0)),
               ("exit when 5m close > VWAP", dict(vwap_exit=True))):
    print(f"   {nm:30}", tt(orb_sell(**kw)))
for st in (0.8, 1.6, 2.5):
    print(f"   stop {st} ATR{'':21}", tt(orb_sell(stop=st)))

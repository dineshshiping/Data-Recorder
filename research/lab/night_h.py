# Same overnight effect with a REALISTIC entry: last traded price before 15:30 (hourly data, ~3 years),
# signal = return from previous close to that price (known at 15:25), exit next day's 09:15 open.
import numpy as np
import pandas as pd

h = pd.read_pickle("hourly2y.pkl").rename(columns=str.lower)
h["date"] = h.index.date
last = h.groupby(["sym", "date"]).close.last().rename("lp")          # ~15:29 last price (15:15 bar close)
first = h.groupby(["sym", "date"]).open.first().rename("op")         # 09:15 open
x = pd.concat([last, first], axis=1).reset_index().sort_values(["sym", "date"])
g = x.groupby("sym")
x["pc"] = g.lp.shift(1)
x["next_op"] = g.op.shift(-1)
x["ret_day"] = x.lp / x.pc - 1
x["night"] = (x.next_op / x.lp - 1) * 100
x = x[(x.sym != "NIFTY") & x.night.notna() & x.ret_day.notna()]
x = x[x.night.abs() < 25]
x["rk"] = x.groupby("date").ret_day.rank(pct=True)
dates = sorted(x.date.unique())
x["half"] = np.where(x.date < dates[len(dates) // 2], "first half", "second half")
avg = x.groupby("date").night.transform("mean")
for nm, m in (("all stocks", x.rk.notna()), ("top 5% gainers", x.rk >= 0.95), ("top 10% gainers", x.rk >= 0.9),
              ("bottom 5% losers", x.rk <= 0.05)):
    y = x[m]
    per = y.groupby("date").night.mean()
    t = per.mean() / (per.std() / np.sqrt(len(per)))
    halves = {k: round(v, 3) for k, v in y.groupby("half").night.mean().items()}
    print(f"  {nm:18} n={len(y):6} gross {y.night.mean():+.3f}% excess {(y.night - avg[m]).mean():+.3f}% t={t:+.1f} | "
          f"net@0.08% {y.night.mean() - 0.08:+.3f}% net@0.30% {y.night.mean() - 0.30:+.3f}% | halves {halves} | "
          f"nights won {(y.night > 0).mean() * 100:.0f}%")

# Hourly intraday tests on ~3 years (A = first half, B = next quarter, C = last quarter). Exit 15:15 (close of 14:15 bar).
import numpy as np
import pandas as pd

st = pd.read_pickle("hday.pkl").reset_index(drop=True)
BARS = [915, 1015, 1115, 1215, 1315, 1415]


def trade(mask, side, entry_hm, stop_frac=None, cost=0.05):
    """side +1 long / -1 short, enter at the OPEN of bar entry_hm, exit at 14:15-bar close. stop_frac = stop distance /
    entry price (array or float); stop checked on later bar highs/lows (stop wins)."""
    x = st[mask].copy()
    e = x[f"open_{entry_hm}"]
    px = x["close_1415"].copy()
    if stop_frac is not None:
        sf = stop_frac[mask] if isinstance(stop_frac, pd.Series) else stop_frac
        sl = e * (1 - side * sf)
        hit = pd.Series(False, index=x.index)
        for b in [b for b in BARS if b >= entry_hm]:
            lvl = x[f"low_{b}"] if side == 1 else x[f"high_{b}"]
            now = (~hit) & ((lvl <= sl) if side == 1 else (lvl >= sl))
            px[now] = sl[now]
            hit |= now
    x["net"] = side * (px / e - 1) * 100 - cost
    x["gross"] = side * (px / e - 1) * 100
    avg = (st["close_1415"] / st[f"open_{entry_hm}"] - 1).groupby(st.date).mean() * 100     # average stock, same window
    x["rel"] = x.gross - side * x.date.map(avg)
    return x


def stat(x, col):
    if len(x) < 30:
        return f"n={len(x):5} (too few)"
    per = x.groupby("date")[col].mean()
    t = per.mean() / (per.std(ddof=1) / np.sqrt(len(per))) if len(per) > 2 else np.nan
    return f"{x[col].mean():+.3f}% t={t:+.1f} n={len(x):5}"


def show(name, x):
    parts = [f"{p}: net {stat(x[x.period == p], 'net')}" for p in "ABC"]
    print(f"  {name:58} | " + " | ".join(parts) + f" | ALL excess {x.rel.mean():+.3f}%")


ATRF = (0.6 * st.atr_d / st.pc).clip(0.0035, 0.0125)          # stop ~0.6 daily ATR, 0.35%..1.25%
red_1015 = st.close_1015 < st.pc
green_1015 = st.close_1015 > st.pc
brk_low = st.close_1015 < st.low_915                          # stock broke its first-hour low during 10:15-11:15
brk_high = st.close_1015 > st.high_915
n_brk_low = st.n_close_1015 < st.n_low_915                     # Nifty broke ITS first-hour low
n_brk_high = st.n_close_1015 > st.n_high_915
chg_1015 = st.close_1015 / st.pc - 1
rk = chg_1015.groupby(st.date).rank(pct=True)
fh = st.close_915 / st.open_915 - 1                            # first-hour return
fhr = fh.groupby(st.date).rank(pct=True)
gap = st.open_915 / st.pc - 1
pm = st.open_1415 / st.pc - 1                                  # return until 14:15
pmr = pm.groupby(st.date).rank(pct=True)
n_pm = st.n_open_1415 / st.n_pc - 1


if __name__ == "__main__":
    print("[H1] HOURLY ORB SELL: stock red & breaks its 1st-hour low by 11:15 -> SELL 11:15, stop ~0.6 ATR, exit 15:15")
    show("all such stocks", trade(red_1015 & brk_low, -1, 1115, ATRF))
    show("  ... only when NIFTY also broke its 1st-hour low", trade(red_1015 & brk_low & n_brk_low, -1, 1115, ATRF))
    show("  ... when Nifty did NOT break its 1st-hour low", trade(red_1015 & brk_low & ~n_brk_low, -1, 1115, ATRF))
    show("  ... Nifty broke low, cost 0.12%", trade(red_1015 & brk_low & n_brk_low, -1, 1115, ATRF, cost=0.12))
    show("  ... Nifty broke low, NO stop", trade(red_1015 & brk_low & n_brk_low, -1, 1115, None))
    show("CONTROL: ANY stock SELL 11:15 when Nifty broke its low", trade(n_brk_low, -1, 1115, ATRF))
    show("weakest 10% stocks SELL 11:15 when Nifty broke its low", trade(n_brk_low & (rk <= 0.1), -1, 1115, ATRF))
    print("\n[H1b] MIRROR BUY: stock green & breaks 1st-hour high, Nifty broke its 1st-hour high")
    show("BUY all such", trade(green_1015 & brk_high, 1, 1115, ATRF))
    show("BUY ... with Nifty above its 1st-hour high", trade(green_1015 & brk_high & n_brk_high, 1, 1115, ATRF))
    show("CONTROL: ANY stock BUY when Nifty broke its high", trade(n_brk_high, 1, 1115, ATRF))
    show("strongest 10% BUY when Nifty broke its high", trade(n_brk_high & (rk >= 0.9), 1, 1115, ATRF))

    print("\n[H2] LAST-HOUR MOMENTUM (14:15-15:15) following the day's move so far")
    show("Nifty up so far (>+0.3%): BUY all stocks last hour", trade(n_pm > 0.003, 1, 1415))
    show("Nifty down so far (<-0.3%): SELL all stocks last hour", trade(n_pm < -0.003, -1, 1415))
    show("stock top 10% so far: BUY last hour", trade(pmr >= 0.9, 1, 1415))
    show("stock bottom 10% so far: SELL last hour", trade(pmr <= 0.1, -1, 1415))
    show("stock bottom 10% so far: BUY last hour (reversal)", trade(pmr <= 0.1, 1, 1415))

    print("\n[H3] FIRST-HOUR REVERSAL / CONTINUATION (enter 10:15, exit 15:15)")
    show("first-hour losers bottom 5%: BUY 10:15", trade(fhr <= 0.05, 1, 1015, ATRF))
    show("first-hour losers bottom 5%: SELL 10:15", trade(fhr <= 0.05, -1, 1015, ATRF))
    show("first-hour winners top 5%: SELL 10:15", trade(fhr >= 0.95, -1, 1015, ATRF))
    show("first-hour winners top 5%: BUY 10:15", trade(fhr >= 0.95, 1, 1015, ATRF))

    print("\n[H4] GAPS (enter 10:15)")
    show("gap down >2%, first hour green: BUY", trade((gap < -0.02) & (st.close_915 > st.open_915), 1, 1015, ATRF))
    show("gap down >2%, first hour red: SELL", trade((gap < -0.02) & (st.close_915 < st.open_915), -1, 1015, ATRF))
    show("gap up >2%, first hour red: SELL", trade((gap > 0.02) & (st.close_915 < st.open_915), -1, 1015, ATRF))
    show("gap up >2%, first hour green: BUY", trade((gap > 0.02) & (st.close_915 > st.open_915), 1, 1015, ATRF))

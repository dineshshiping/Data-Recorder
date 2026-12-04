"""Momentum portfolio - PAPER tracker (research only, places no orders, separate from the sniper engine).

Rule (10-year Yahoo test, see research/momentum/README.md):
  * universe: Nifty 200 (data/nifty200.csv), average daily turnover >= Rs 5 crore
  * score = return from 252 to 21 trading days ago ("12 months, skip the last month")
  * keep only stocks above their 200-day average; hold nothing while Nifty 50 is below its 200-day average
  * buy the top 10 in equal amounts; rebalance every 21 trading days (about monthly)

  python research/momentum/momentum.py picks [--telegram]   today's top 10 (run after 15:30 on rebalance day)
  python research/momentum/momentum.py track [--telegram]   log today's picks + score all earlier paper picks
  python research/momentum/momentum.py backtest             10-year backtest (survivorship bias: today's list)
Needs: pip install yfinance pandas
"""
import argparse
import csv
import datetime as dt
import os
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
LOG = os.path.join(HERE, "paper_picks.csv")
TOP_K, LOOK, SKIP, EVERY, COST = 10, 252, 21, 21, 0.003
MIN_TURNOVER = 5e7


def symbols():
    path = os.path.join(REPO, "data", "nifty200.csv")
    if not os.path.exists(path):
        sys.path.insert(0, REPO)
        import scrip_master
        return scrip_master.load_nifty200_symbols(path)
    with open(path, encoding="utf-8-sig", newline="") as f:
        return sorted({r["Symbol"] for r in csv.DictReader(f) if r.get("Symbol")})


def load(period):
    import yfinance as yf
    syms = symbols()
    tick = [s + ".NS" for s in syms] + ["^NSEI"]
    close, opn, vol = {}, {}, {}
    for i in range(0, len(tick), 40):
        d = yf.download(tick[i:i + 40], period=period, interval="1d", progress=False, group_by="ticker",
                        auto_adjust=True, threads=True)
        for t in tick[i:i + 40]:
            if t not in d.columns.get_level_values(0):
                continue
            x = d[t].dropna(subset=["Close"])
            k = "NIFTY" if t == "^NSEI" else t[:-3]
            close[k], opn[k], vol[k] = x.Close, x.Open, x.Volume
    c, o, v = (pd.DataFrame(z).sort_index() for z in (close, opn, vol))
    c.index = o.index = v.index = pd.to_datetime(c.index).tz_localize(None)
    return c, o, v


def picks_at(c, v, i):
    """Top-K symbols using data up to and including row i (a closing price). Empty list = stay in cash."""
    if i < LOOK:
        return [], "not enough history"
    nifty = c["NIFTY"]
    if not nifty.iloc[i] > nifty.iloc[i - 199:i + 1].mean():
        return [], "Nifty 50 below its 200-day average -> stay in cash"
    st = c.drop(columns="NIFTY")
    score = st.iloc[i - SKIP] / st.iloc[i - LOOK] - 1
    ma200 = st.iloc[i - 199:i + 1].mean()
    turnover = (st * v.drop(columns="NIFTY")).iloc[i - 19:i + 1].mean()
    ok = score[(st.iloc[i] > ma200) & (turnover >= MIN_TURNOVER)].dropna()
    return list(ok.sort_values(ascending=False).index[:TOP_K]), "ok"


def telegram(text):
    try:
        import requests
        from dotenv import load_dotenv
        load_dotenv(os.path.join(REPO, ".env"))
        tok, chat = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(), os.getenv("TELEGRAM_CHAT_ID", "").strip()
        if tok and chat:
            requests.post(f"https://api.telegram.org/bot{tok}/sendMessage", data={"chat_id": chat, "text": text}, timeout=10)
    except Exception as e:
        print("telegram failed:", e)


def cmd_picks(a, send=True):
    c, o, v = load("2y")
    i = len(c) - 1
    p, why = picks_at(c, v, i)
    day = c.index[i].date()
    if p:
        st = c.drop(columns="NIFTY")
        sc = st.iloc[i - SKIP] / st.iloc[i - LOOK] - 1
        lines = [f"{k + 1:2}. {s:12} 12-1m {sc[s] * 100:+.0f}% | close {st.iloc[i][s]:.2f}" for k, s in enumerate(p)]
    else:
        lines = [why]
    msg = f"PAPER MOMENTUM top {TOP_K} ({day}, data close)\n" + "\n".join(lines) + "\nBuy equal amounts at next open; hold ~1 month."
    print(msg)
    if a.telegram and send:
        telegram(msg)
    return day, p, c, o, msg


def cmd_track(a):
    """Add today's picks (once per ~21 trading days) and score every earlier batch: next open -> latest close."""
    day, p, c, o, msg = cmd_picks(a, send=False)
    rows = []
    if os.path.exists(LOG):
        with open(LOG, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    batches = sorted({r["date"] for r in rows})
    due = True
    if batches:
        last = pd.Timestamp(batches[-1])
        due = int((c.index > last).sum()) >= EVERY
    if due:
        new = rows + [{"date": str(day), "symbol": s} for s in (p or ["CASH"])]
        with open(LOG, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["date", "symbol"])
            w.writeheader()
            w.writerows(new)
        rows = new
        print(f"\nlogged batch {day} to {LOG}")
        if a.telegram:
            telegram(msg)
    else:
        print(f"\nnot a rebalance day yet (last batch {batches[-1]}, needs {EVERY} trading days)")
    print("\nPAPER RESULT per batch (bought at the next open after the batch date, valued at the latest close, cost 0.30%):")
    out = []
    for b in sorted({r["date"] for r in rows}):
        syms = [r["symbol"] for r in rows if r["date"] == b and r["symbol"] != "CASH"]
        after = c.index[c.index > pd.Timestamp(b)]
        if not syms or len(after) == 0:
            print(f"  {b}: {'cash' if not syms else 'waiting for next open'}")
            continue
        e = o.loc[after[0], syms]
        x = c.iloc[-1][syms]
        r = ((x / e - 1).mean() - COST) * 100
        n = (c["NIFTY"].iloc[-1] / o.loc[after[0], "NIFTY"] - 1) * 100
        out.append(f"{b}: {r:+.2f}% vs Nifty {n:+.2f}%")
        print(f"  {b}: portfolio {r:+.2f}% | Nifty 50 {n:+.2f}% | {', '.join(syms)}")
    if a.telegram and out and due:
        telegram("PAPER MOMENTUM results\n" + "\n".join(out[-6:]))


def cmd_backtest(a):
    c, o, v = load("10y")
    eq, curve = 1.0, []
    held = []
    for i in range(LOOK, len(c) - 1, EVERY):
        p, _ = picks_at(c, v, i)
        j = min(i + EVERY, len(c) - 1)
        turn = len(set(p) ^ set(held)) / TOP_K
        eq *= 1 - COST * turn / 2
        if p:
            e, x = o.iloc[i + 1][p], o.iloc[min(j + 1, len(c) - 1)][p]
            eq *= 1 + (x / e - 1).fillna(0).mean()
        held = p
        curve.append((c.index[j], eq))
    s = pd.Series(dict(curve))
    nif = c["NIFTY"].loc[s.index[0]:] / c["NIFTY"].loc[s.index[0]]
    yrs = (s.index[-1] - s.index[0]).days / 365.25
    dd = (s / s.cummax() - 1).min()
    print(f"momentum top {TOP_K}: {s.index[0].date()} .. {s.index[-1].date()} | CAGR {(s.iloc[-1] ** (1 / yrs) - 1) * 100:+.1f}% "
          f"| max drawdown {dd * 100:.1f}% | Nifty 50 CAGR {(nif.iloc[-1] ** (1 / yrs) - 1) * 100:+.1f}%")
    for y in sorted(set(s.index.year)):
        x = s[s.index.year == y]
        prev = s[s.index.year < y]
        start = prev.iloc[-1] if len(prev) else 1.0
        print(f"  {y}: {(x.iloc[-1] / start - 1) * 100:+6.1f}%")
    print("NOTE: today's Nifty 200 members only (survivorship bias) -> real results would be lower.")


def main():
    p = argparse.ArgumentParser(description="Momentum portfolio paper tracker (no orders)")
    sub = p.add_subparsers(dest="cmd", required=True)
    for n in ("picks", "track"):
        s = sub.add_parser(n)
        s.add_argument("--telegram", action="store_true")
    sub.add_parser("backtest")
    a = p.parse_args()
    {"picks": cmd_picks, "track": cmd_track, "backtest": cmd_backtest}[a.cmd](a)


if __name__ == "__main__":
    main()

"""ORB SELL - research / paper-trading tool (separate from the sniper engine; changes nothing in it).

Rule (tested on 54 sessions of Nifty 200 5-minute data, see research/orb_sell/README.md):
  * range = low of the 09:30, 09:35, 09:40 candles (first 15 minutes 09:15-09:30 are skipped)
  * a 5-minute candle starting 09:45..11:00 CLOSES below that low
  * the stock is below its previous close (day change < 0)
  * candle volume >= 1.5 x the median volume of the same 5-min slot over the previous 10 sessions
  * candle closes in its lower part: CLV = (close - low) / (high - low) <= 0.4
  * only the first such candle per stock per day
  * SELL at the next candle's open; stop = entry + 1.2 x ATR(14, 5m) clipped to 0.35%..1.25% of price
  * no fixed target; exit at 15:15 (or at the stop)
  --focus : only candles 09:45..10:00 and skip stocks that opened > 0.5% gap-down
  --range 915 : classic range 09:15-09:30 instead (tested weaker, kept for comparison)

Usage (from the Data-Recorder folder, venv on):
  pip install yfinance pandas                     (once)
  python research/orb_sell/orb_sell.py backtest            Yahoo 5-min data, about 60 sessions
  python research/orb_sell/orb_sell.py replay --db recordings/ticks_2026-12-03.db
  python research/orb_sell/orb_sell.py live [--telegram]   paper alerts from today's recording (record_today.py or main.py LIVE)
This is NOT an order system. Alerts are for paper trading only.
"""
import argparse
import csv
import datetime as dt
import glob
import os
import sqlite3
import statistics
import sys
import time

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
HERE = os.path.dirname(os.path.abspath(__file__))


def _find_repo(start):
    """Data-Recorder root = first parent folder that has config.py (data/, recordings/, .env live there)."""
    d = start
    while True:
        if os.path.exists(os.path.join(d, "config.py")):
            return d
        up = os.path.dirname(d)
        if up == d:
            return os.path.dirname(start)
        d = up


REPO = _find_repo(HERE)

RANGE_START_HM, RANGE_END_HM = 930, 945   # range = the 09:30, 09:35, 09:40 candles (skips the noisy first 15 min)
SIG_END = 1100                             # signals from RANGE_END_HM to 11:00
RVOL_MIN, CLV_MAX = 1.5, 0.4
STOP_ATR, MIN_RISK, MAX_RISK = 1.2, 0.0035, 0.0125
EXIT_HM, COST = 1515, 0.0005
FOCUS_END, FOCUS_GAP = 1000, -0.5
SLOT_DAYS, SLOT_MIN_DAYS = 10, 5


def hm_of(ts):
    t = dt.datetime.fromtimestamp(ts, IST)
    return t.hour * 100 + t.minute


def slot_start(ts):
    """5-minute slot start (epoch seconds, IST-aligned)."""
    return int(ts // 300) * 300


# ----------------------------------------------------------------------------------------------------------
# Core rule (shared by backtest / replay / live). A bar is a dict: t (slot start epoch), hm, o, h, l, c, v
# ----------------------------------------------------------------------------------------------------------
class History:
    """Per-symbol state carried across sessions: same-slot volume history and ATR (Wilder, 5-minute)."""

    def __init__(self):
        self.slot_vols = {}   # sym -> {hm: [vol of previous sessions, oldest first]}
        self.atr = {}         # sym -> (atr, last close)

    def slot_median(self, sym, hm):
        vals = self.slot_vols.get(sym, {}).get(hm, [])[-SLOT_DAYS:]
        return statistics.median(vals) if len(vals) >= SLOT_MIN_DAYS else None

    def atr_series(self, sym, bars):
        """ATR after each of today's bars, continuing from the previous sessions."""
        atr, pc = self.atr.get(sym, (None, None))
        out = []
        for b in bars:
            tr = b["h"] - b["l"] if pc is None else max(b["h"] - b["l"], abs(b["h"] - pc), abs(b["l"] - pc))
            atr = tr if atr is None else atr + (tr - atr) / 14.0
            pc = b["c"]
            out.append(atr)
        return out

    def close_session(self, day_bars):
        """Add a finished session (sym -> bars) to the history."""
        for sym, bars in day_bars.items():
            sv = self.slot_vols.setdefault(sym, {})
            for b in bars:
                sv.setdefault(b["hm"], []).append(b["v"])
                if len(sv[b["hm"]]) > SLOT_DAYS:
                    sv[b["hm"]].pop(0)
            if bars:
                ser = self.atr_series(sym, bars)
                self.atr[sym] = (ser[-1], bars[-1]["c"])


def find_signal(sym, bars, prev_close, hist, focus=False):
    """First ORB-SELL signal in today's bars (only completed bars must be passed). Returns dict or None."""
    if not bars or not prev_close or prev_close <= 0:
        return None
    rng = [b for b in bars if RANGE_START_HM <= b["hm"] < RANGE_END_HM]
    if not rng:
        return None
    or_low = min(b["l"] for b in rng)
    first = next((b for b in bars if b["hm"] >= 915), bars[0])
    gap = (first["o"] / prev_close - 1.0) * 100.0
    if focus and gap < FOCUS_GAP:
        return None
    atrs = hist.atr_series(sym, bars)
    end = FOCUS_END if focus else SIG_END
    for i, b in enumerate(bars):
        if not (RANGE_END_HM <= b["hm"] <= end):
            continue
        med = hist.slot_median(sym, b["hm"])
        if not med or med <= 0:
            continue
        rvol = b["v"] / med
        span = b["h"] - b["l"]
        clv = (b["c"] - b["l"]) / span if span > 0 else 0.5
        day_chg = (b["c"] / prev_close - 1.0) * 100.0
        if b["c"] < or_low and day_chg < 0 and rvol >= RVOL_MIN and clv <= CLV_MAX:
            risk = min(max(STOP_ATR * atrs[i], MIN_RISK * b["c"]), MAX_RISK * b["c"])
            return dict(sym=sym, i=i, hm=b["hm"], t=b["t"], close=b["c"], or_low=or_low, rvol=rvol, clv=clv,
                        day_chg=day_chg, gap=gap, risk=risk)
    return None


def outcome(sig, bars):
    """Short at the next bar open, stop = entry + risk, exit at 15:15. Returns dict with R, or None if no next bar."""
    j0 = sig["i"] + 1
    if j0 >= len(bars) or bars[j0]["hm"] >= EXIT_HM - 5:
        return None
    e = bars[j0]["o"]
    sl = e + sig["risk"]
    px, why, when = bars[-1]["c"], "last bar", bars[-1]["hm"]
    for b in bars[j0:]:
        if b["hm"] >= EXIT_HM:
            px, why, when = b["o"], "15:15 exit", b["hm"]
            break
        if b["h"] >= sl:
            px, why, when = max(sl, b["o"]), "STOP", b["hm"]
            break
    r = (e - px) / sig["risk"] - COST * e / sig["risk"]
    return dict(entry=e, stop=sl, exit=px, why=why, exit_hm=when, R=r)


# ----------------------------------------------------------------------------------------------------------
# Data sources
# ----------------------------------------------------------------------------------------------------------
def nifty200_symbols():
    path = os.path.join(REPO, "data", "nifty200.csv")
    if os.path.exists(path):
        with open(path, encoding="utf-8-sig", newline="") as f:
            return sorted({r["Symbol"] for r in csv.DictReader(f) if r.get("Symbol")})
    sys.path.insert(0, REPO)
    import scrip_master
    return scrip_master.load_nifty200_symbols(path)


def yahoo_sessions(symbols, period="60d"):
    """{date: {sym: [bars]}} and {(sym, date): prev_close} from Yahoo 5-minute data."""
    import yfinance as yf
    sessions = {}
    for k in range(0, len(symbols), 50):
        chunk = [s + ".NS" for s in symbols[k:k + 50]]
        d = yf.download(chunk, period=period, interval="5m", progress=False, group_by="ticker", auto_adjust=False,
                        threads=True)
        for t in chunk:
            if t not in d.columns.get_level_values(0):
                continue
            x = d[t].dropna(subset=["Open", "High", "Low", "Close"])
            x.index = x.index.tz_convert("Asia/Kolkata")
            for ts, r in x.iterrows():
                b = dict(t=int(ts.timestamp()), hm=ts.hour * 100 + ts.minute, o=float(r.Open), h=float(r.High),
                         l=float(r.Low), c=float(r.Close), v=float(r.Volume or 0))
                sessions.setdefault(ts.date(), {}).setdefault(t[:-3], []).append(b)
    prev_close, last = {}, {}
    for day in sorted(sessions):
        for sym, bars in sessions[day].items():
            bars.sort(key=lambda b: b["t"])
            if sym in last:
                prev_close[(sym, day)] = last[sym]
            last[sym] = bars[-1]["c"]
    return sessions, prev_close


class TickBars:
    """Builds 5-minute bars from Kotak CASH ticks (recordings/ticks_YYYY-MM-DD.db), incrementally."""

    def __init__(self, db_path):
        self.db_path = db_path
        self.last_id = 0
        self.bars = {}        # sym -> {slot_t: bar}
        self.last_cum = {}    # sym -> highest cumulative volume seen so far
        self.prev_close = {}

    def poll(self):
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=10)
        try:
            rows = conn.execute(
                "SELECT id, ts, symbol, ltp, cum_vol, prev_close FROM ticks WHERE id > ? AND segment = 'CASH' "
                "ORDER BY ts, id", (self.last_id,)).fetchall()
        finally:
            conn.close()
        for rid, ts, sym, ltp, cum, pc in rows:
            self.last_id = max(self.last_id, rid)
            if not ltp or ltp <= 0:
                continue
            if pc:
                self.prev_close[sym] = float(pc)
            st = slot_start(ts)
            cum = int(cum or 0)
            last = self.last_cum.get(sym)
            b = self.bars.setdefault(sym, {}).get(st)
            if b is None:  # volume of a bar = cumulative volume now - cumulative volume before the bar started
                b = dict(t=st, hm=hm_of(st), o=ltp, h=ltp, l=ltp, c=ltp, v=0.0, base=last if last is not None else cum)
                self.bars[sym][st] = b
            if last is None or cum > last:
                self.last_cum[sym] = cum
            b["h"], b["l"], b["c"] = max(b["h"], ltp), min(b["l"], ltp), ltp
            b["v"] = float(max(0, self.last_cum[sym] - b["base"]))
        return len(rows)

    def completed(self, sym, now_ts):
        """Bars whose 5-minute slot has ended (plus 3 s grace), in time order."""
        return [b for t, b in sorted(self.bars.get(sym, {}).items()) if t + 303 <= now_ts and b["hm"] >= 915]


# ----------------------------------------------------------------------------------------------------------
# Reports
# ----------------------------------------------------------------------------------------------------------
def summarize(trades, title):
    print(f"\n=== {title} ===")
    if not trades:
        print("no trades")
        return
    rs = [t["R"] for t in trades]
    win = [r for r in rs if r > 0]
    loss = -sum(r for r in rs if r <= 0)
    print(f"trades {len(rs)} | win {len(win) / len(rs) * 100:.1f}% | avg {sum(rs) / len(rs):+.3f}R | "
          f"PF {sum(win) / loss if loss > 0 else float('inf'):.2f} | total {sum(rs):+.1f}R")
    by_day = {}
    for t in trades:
        by_day[t["date"]] = by_day.get(t["date"], 0.0) + t["R"]
    days = sorted(by_day.values())
    if len(days) > 3:
        print(f"days {len(days)} | plus days {sum(d > 0 for d in days)} | without best 3 days {sum(days[:-3]):+.1f}R | "
              f"worst day {days[0]:+.1f}R")
    by_month = {}
    for t in trades:
        m = str(t["date"])[:7]
        by_month.setdefault(m, []).append(t["R"])
    print("by month:", ", ".join(f"{m} {sum(x) / len(x):+.2f}R (n={len(x)})" for m, x in sorted(by_month.items())))


def account_view(trades, per_day=5, risk_rs=1000):
    """Only the first `per_day` signals of each day in time order (same candle: higher RVOL first), as live would."""
    pick = []
    for d in sorted({t["date"] for t in trades}):
        day = sorted((t for t in trades if t["date"] == d), key=lambda t: (t["t"], -t["rvol"]))[:per_day]
        pick += day
    eq = peak = dd = 0.0
    for d in sorted({t["date"] for t in pick}):
        eq += sum(t["R"] for t in pick if t["date"] == d)
        peak = max(peak, eq)
        dd = min(dd, eq - peak)
    print(f"\n=== account view: first {per_day} signals per day, Rs {risk_rs:,} risk per trade ===")
    print(f"trades {len(pick)} | total {eq:+.1f}R = Rs {eq * risk_rs:,.0f} | max drawdown {dd:+.1f}R = Rs {dd * risk_rs:,.0f}")


def print_trade(t):
    print(f"{t['date']} {t['time']} SELL {t['sym']:12} entry {t['entry']:.2f} stop {t['stop']:.2f} | close {t['close']:.2f} "
          f"< OR low {t['or_low']:.2f} | RVOL {t['rvol']:.1f} CLV {t['clv']:.2f} day {t['day_chg']:+.2f}% "
          f"-> {t['why']} {t['exit_hm'] // 100:02d}:{t['exit_hm'] % 100:02d} @ {t['exit']:.2f} = {t['R']:+.2f}R")


def make_trade(day, sig, out):
    t = dict(date=day, time=f"{sig['hm'] // 100:02d}:{sig['hm'] % 100:02d}", **sig, **out)
    return t


# ----------------------------------------------------------------------------------------------------------
# Modes
# ----------------------------------------------------------------------------------------------------------
def cmd_backtest(a):
    syms = nifty200_symbols()
    print(f"[ORB_SELL] downloading Yahoo 5-minute data for {len(syms)} stocks ({a.period})...")
    sessions, pc = yahoo_sessions(syms, a.period)
    today = dt.datetime.now(IST).date()
    hist, trades = History(), []
    for day in sorted(sessions):
        if day >= today:
            break  # today's session is not finished
        for sym, bars in sessions[day].items():
            sig = find_signal(sym, bars, pc.get((sym, day)), hist, a.focus)
            if sig:
                out = outcome(sig, bars)
                if out:
                    trades.append(make_trade(day, sig, out))
        hist.close_session(sessions[day])
    days = [d for d in sorted(sessions) if d < today]
    print(f"[ORB_SELL] sessions {len(days)} ({days[0]} .. {days[-1]}); first {SLOT_MIN_DAYS} sessions only build history")
    summarize(trades, "ORB SELL" + (" --focus" if a.focus else ""))
    account_view(trades)
    print("\nlast 10 trades:")
    for t in trades[-10:]:
        print_trade(t)


def history_before(day, symbols):
    """History (slot volumes, ATR) from Yahoo sessions strictly before `day`, plus Yahoo previous closes."""
    sessions, _ = yahoo_sessions(symbols, "30d")
    hist, last = History(), {}
    for d in sorted(sessions):
        if d >= day:
            break
        hist.close_session(sessions[d])
        for sym, bars in sessions[d].items():
            last[sym] = bars[-1]["c"]
    return hist, last


def volume_check(tb, hist, now_ts):
    """Kotak volume vs Yahoo history for the same opening slots: warns if the two sources use different units."""
    ratios = []
    for sym in tb.bars:
        for b in tb.completed(sym, now_ts):
            if 930 <= b["hm"] <= 1100:
                med = hist.slot_median(sym, b["hm"])
                if med and b["v"] > 0:
                    ratios.append(b["v"] / med)
    if len(ratios) < 50:
        return
    r = statistics.median(ratios)
    note = "OK" if 0.5 <= r <= 2.0 else "WARNING: Kotak and Yahoo volumes do not match, RVOL is unreliable"
    print(f"[ORB_SELL] volume check: median Kotak/Yahoo same-slot ratio {r:.2f} over {len(ratios)} bars -> {note}")


def cmd_replay(a):
    base = os.path.basename(a.db)
    day = dt.date.fromisoformat(base.replace("ticks_", "").replace(".db", ""))
    tb = TickBars(a.db)
    n = tb.poll()
    syms = sorted(tb.bars)
    print(f"[ORB_SELL] {a.db}: {n:,} CASH ticks, {len(syms)} stocks | building history from Yahoo before {day}...")
    hist, ypc = history_before(day, syms)
    volume_check(tb, hist, 1e12)
    trades = []
    for sym in syms:
        bars = tb.completed(sym, 1e12)
        sig = find_signal(sym, bars, tb.prev_close.get(sym) or ypc.get(sym), hist, a.focus)
        if sig:
            out = outcome(sig, bars)
            if out:
                trades.append(make_trade(day, sig, out))
            else:
                print(f"[ORB_SELL] {sym} signal at {sig['hm']} but no later bar to enter")
    first = min((b["hm"] for s in syms for b in tb.bars[s].values()), default=0)
    if first > RANGE_START_HM:
        print(f"[ORB_SELL] WARNING: recording starts at {first // 100:02d}:{first % 100:02d}; the opening range is "
              "missing, so the rule cannot work on this day")
    for t in sorted(trades, key=lambda t: t["t"]):
        print_trade(t)
    summarize(trades, f"ORB SELL replay {day}" + (" --focus" if a.focus else ""))


def telegram(text):
    try:
        import requests
        from dotenv import load_dotenv
        load_dotenv(os.path.join(REPO, ".env"))
        tok, chat = os.getenv("TELEGRAM_BOT_TOKEN", "").strip(), os.getenv("TELEGRAM_CHAT_ID", "").strip()
        if tok and chat:
            requests.post(f"https://api.telegram.org/bot{tok}/sendMessage", data={"chat_id": chat, "text": text}, timeout=5)
    except Exception as e:
        print(f"[ORB_SELL] telegram failed: {e}")


def cmd_live(a):
    day = dt.datetime.now(IST).date()
    db = os.path.join(REPO, "recordings", f"ticks_{day}.db")
    print(f"[ORB_SELL] PAPER mode for {day}. Needs record_today.py or main.py --mode LIVE running (it writes {db}).")
    while not os.path.exists(db):
        print("[ORB_SELL] waiting for today's recording file..."); time.sleep(30)
    tb = TickBars(db)
    tb.poll()
    syms = nifty200_symbols()
    print("[ORB_SELL] building history from Yahoo (previous sessions)...")
    hist, ypc = history_before(day, syms)
    done, paper, checked_vol = set(), [], False
    while True:
        now = time.time()
        hm = hm_of(now)
        tb.poll()
        if not checked_vol and hm >= 1000:
            volume_check(tb, hist, now); checked_vol = True
        found = []
        for sym in list(tb.bars):
            if sym in done:
                continue
            bars = tb.completed(sym, now)
            sig = find_signal(sym, bars, tb.prev_close.get(sym) or ypc.get(sym), hist, a.focus)
            if sig:
                found.append((sig["t"], -sig["rvol"], sym, sig, bars))
        for _, _, sym, sig, bars in sorted(found):
            done.add(sym)
            if len(paper) >= a.max:
                print(f"[ORB_SELL] {sym}: signal at {sig['hm']} skipped (daily limit {a.max} reached)")
                continue
            if sig["i"] < len(bars) - 1:
                print(f"[ORB_SELL] {sym}: signal at {sig['hm']} already old (late start), not alerted")
                continue
            msg = (f"PAPER ORB SELL | {sym} | {sig['hm'] // 100:02d}:{sig['hm'] % 100:02d} candle closed {sig['close']:.2f} "
                   f"below 09:30-09:45 low {sig['or_low']:.2f}\nSell at next candle open, stop = entry + {sig['risk']:.2f} "
                   f"({sig['risk'] / sig['close'] * 100:.2f}%), exit 15:15\nRVOL {sig['rvol']:.1f} | day {sig['day_chg']:+.2f}%")
            print("\n" + msg + "\n", flush=True)
            if a.telegram:
                telegram(msg)
            paper.append(sig)
        if hm >= 1520:
            break
        time.sleep(15)
    trades = []
    for sig in paper:
        out = outcome(sig, tb.completed(sig["sym"], time.time() + 600))
        if out:
            trades.append(make_trade(day, sig, out))
    for t in trades:
        print_trade(t)
    summarize(trades, f"PAPER ORB SELL {day}")
    log = os.path.join(HERE, "paper_log.csv")
    new = not os.path.exists(log)
    with open(log, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["date", "time", "sym", "entry", "stop", "exit", "why", "R"])
        for t in trades:
            w.writerow([t["date"], t["time"], t["sym"], f"{t['entry']:.2f}", f"{t['stop']:.2f}", f"{t['exit']:.2f}", t["why"], f"{t['R']:.3f}"])
    print(f"[ORB_SELL] saved {len(trades)} paper trades to {log}")


def main():
    p = argparse.ArgumentParser(description="ORB SELL research / paper tool (not an order system)")
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backtest", help="Yahoo 5-minute data")
    b.add_argument("--period", default="60d")
    r = sub.add_parser("replay", help="on a Kotak recording")
    r.add_argument("--db", required=True)
    lv = sub.add_parser("live", help="paper alerts from today's recording")
    lv.add_argument("--telegram", action="store_true")
    lv.add_argument("--max", type=int, default=5, help="paper alerts per day (first N in time order)")
    for x in (b, r, lv):
        x.add_argument("--focus", action="store_true", help="signals 09:45-10:00 only, skip stocks gapped down > 0.5%")
        x.add_argument("--range", type=int, choices=(930, 915), default=930, help="930 = 09:30-09:45 range (default)")
    a = p.parse_args()
    global RANGE_START_HM, RANGE_END_HM
    RANGE_START_HM, RANGE_END_HM = (915, 930) if a.range == 915 else (930, 945)
    {"backtest": cmd_backtest, "replay": cmd_replay, "live": cmd_live}[a.cmd](a)


if __name__ == "__main__":
    main()

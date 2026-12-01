import bisect
import collections
import csv
import datetime as dt
import os
import re
import sqlite3
import statistics
import sys

import config

# ---- tweakable thresholds -------------------------------------------------
WINDOW = ("09:20", "15:00")         # signals only inside this IST window
COOLDOWN_SEC = 600                  # same probe + symbol fires at most once per 10 min
HORIZONS = (60, 300, 900)           # outcome checkpoints (seconds)
TARGET_PCT, STOP_PCT = 0.30, 0.30   # "target before stop" test
COST_BPS = 10                       # assumed round-trip cost for the net column
VOL60_RATIO, VOL60_MOVE = 3.0, 0.15        # 60s volume >= 3x median minute, price move >= 0.15%
VOL180_RATIO, VOL180_MOVE = 2.5, 0.30      # 180s volume >= 2.5x (3 median minutes), move >= 0.30%
BASIS_CHG = 0.05                    # basis change over 5 min >= 0.05 percentage points
BASIS_FRESH_SEC = 3                 # cash and future quotes must be this close in time
VWAP_DEV = 1.0                      # ltp at least 1% away from ATP
VWAP_FROM = "09:45"                 # ATP is too young before this
ORB_END = "09:30"                   # opening range = first 15 minutes
ORB_BUFFER = 0.05                   # break must clear the range by 0.05%
PDHL_BUFFER = 0.05                  # break of previous day high/low by 0.05%
OI_CHG, OI_PRICE = 1.0, 0.30        # 15m futures OI >= +1% with futures price move >= 0.30%
RECLAIM_BAND = 0.10                 # ATP reclaim: was >= 0.10% below/above ATP within 5 min, now >= 0.10% beyond
RS_GAP = 1.0                        # stock 15m change beats Nifty 15m change by >= 1.0 point
ONCE_PER_DAY = ("ORB_BREAK", "PDH_PDL_BREAK")
OUT_DIR = "lab_results"
LIVE_CATCHUP_MIN = 0                # 0 = live mode replays the whole day from 09:15 (set e.g. 35 to start faster)
# ---------------------------------------------------------------------------

IST = config.IST


def _hm(ts):
    return dt.datetime.fromtimestamp(ts, IST).strftime("%H:%M")


def _clean(seg, ltp, bid, ask, hi, lo):
    if ltp <= 0:
        return False
    if seg == "CASH" and bid > 0 and ask > 0 and ask < bid:
        return False  # crossed book = call auction
    if hi > 0 and lo > 0 and not (lo - 0.05 <= ltp <= hi + 0.05):
        return False  # indicative auction price
    return True


class _Sym:
    __slots__ = ("hist", "min_vols", "last_min", "last_min_cv", "fut", "cash", "basis", "last_sec", "fired",
                 "orb_hi", "orb_lo", "oi_hist", "last_below", "last_above", "med")

    def __init__(self):
        self.hist = []                       # (sec, ltp, cum_vol, atp) one per second, ~31 min (list: bisect lookups)
        self.min_vols = collections.deque()  # completed 1-minute volumes, last 30
        self.last_min = None
        self.last_min_cv = None
        self.fut = None                      # (ts, ltp)
        self.cash = None                     # (ts, ltp)
        self.basis = collections.deque()     # (sec, basis_pct), ~6 min
        self.last_sec = -1
        self.fired = {}                      # probe -> last fire ts
        self.orb_hi = self.orb_lo = None     # 09:15-09:30 range
        self.oi_hist = collections.deque()   # (sec, oi, fut_ltp) sampled every 60s, ~20 min
        self.last_below = self.last_above = -1e12  # last time clearly below / above ATP
        self.med = None                      # cached median minute volume


def _ago(hist, sec, back):
    i = bisect.bisect_right(hist, sec - back, key=lambda x: x[0]) - 1  # last entry at or before sec - back
    return (hist[i][1], hist[i][2]) if i >= 0 else None


def _probes(st, sec, ltp, cv, atp, prev_hl=None, nifty=None):
    out = []
    hm = _hm(sec)
    if hm < ORB_END:  # build the opening range, no signals yet
        st.orb_hi = ltp if st.orb_hi is None else max(st.orb_hi, ltp)
        st.orb_lo = ltp if st.orb_lo is None else min(st.orb_lo, ltp)
    if atp > 0:
        if ltp <= atp * (1 - RECLAIM_BAND / 100):
            st.last_below = sec
        if ltp >= atp * (1 + RECLAIM_BAND / 100):
            st.last_above = sec
    if not (WINDOW[0] <= hm < WINDOW[1]):
        return out
    med = st.med
    for name, back, ratio, move in (("VOL_SURGE_60", 60, VOL60_RATIO, VOL60_MOVE), ("VOL_SURGE_180", 180, VOL180_RATIO, VOL180_MOVE)):
        prev = _ago(st.hist, sec, back)
        if med and med > 0 and prev:
            vol = cv - prev[1]
            mv = (ltp - prev[0]) / prev[0] * 100
            if vol >= ratio * med * (back / 60) and abs(mv) >= move:
                out.append((name, "BUY" if mv > 0 else "SELL", f"vol={vol} x{vol / (med * back / 60):.1f} move={mv:+.2f}%"))
    if st.basis and st.fut and st.cash and abs(st.fut[0] - st.cash[0]) <= BASIS_FRESH_SEC:
        ref = next((b for s, b in st.basis if s <= sec - 300), None)
        if ref is not None:
            chg = st.basis[-1][1] - ref
            if abs(chg) >= BASIS_CHG:
                out.append(("BASIS_LEAD", "BUY" if chg > 0 else "SELL", f"basis_chg_5m={chg:+.3f}"))
    if atp > 0 and hm >= VWAP_FROM:
        dev = (ltp - atp) / atp * 100
        if abs(dev) >= VWAP_DEV:
            out.append(("VWAP_REVERT", "SELL" if dev > 0 else "BUY", f"dev_from_atp={dev:+.2f}%"))
    if st.orb_hi and hm >= ORB_END:
        if ltp >= st.orb_hi * (1 + ORB_BUFFER / 100):
            out.append(("ORB_BREAK", "BUY", f"above opening high {st.orb_hi}"))
        elif ltp <= st.orb_lo * (1 - ORB_BUFFER / 100):
            out.append(("ORB_BREAK", "SELL", f"below opening low {st.orb_lo}"))
    if prev_hl:
        ph, pl = prev_hl
        if ltp >= ph * (1 + PDHL_BUFFER / 100):
            out.append(("PDH_PDL_BREAK", "BUY", f"above prev day high {ph}"))
        elif ltp <= pl * (1 - PDHL_BUFFER / 100):
            out.append(("PDH_PDL_BREAK", "SELL", f"below prev day low {pl}"))
    if len(st.oi_hist) >= 2:
        ref = next((x for x in st.oi_hist if x[0] <= sec - 900), None)
        cur = st.oi_hist[-1]
        if ref and ref[1] > 0 and ref[2] > 0:
            oi_chg = (cur[1] - ref[1]) / ref[1] * 100
            p_chg = (cur[2] - ref[2]) / ref[2] * 100
            if oi_chg >= OI_CHG and abs(p_chg) >= OI_PRICE:
                kind = "long buildup" if p_chg > 0 else "short buildup"
                out.append(("OI_BUILDUP", "BUY" if p_chg > 0 else "SELL", f"{kind} oi15={oi_chg:+.2f}% fut15={p_chg:+.2f}%"))
    if atp > 0 and hm >= VWAP_FROM:
        if ltp >= atp * (1 + RECLAIM_BAND / 100) and sec - st.last_below <= 300:
            out.append(("ATP_RECLAIM", "BUY", "crossed back above ATP"))
        elif ltp <= atp * (1 - RECLAIM_BAND / 100) and sec - st.last_above <= 300:
            out.append(("ATP_RECLAIM", "SELL", "lost ATP"))
    if nifty is not None:
        prev = _ago(st.hist, sec, 900)
        if prev and prev[0] > 0:
            rs = (ltp - prev[0]) / prev[0] * 100 - nifty
            if rs >= RS_GAP and nifty <= 0:
                out.append(("NIFTY_RS", "BUY", f"stock beats falling Nifty by {rs:+.2f}"))
            elif rs <= -RS_GAP and nifty >= 0:
                out.append(("NIFTY_RS", "SELL", f"stock lags rising Nifty by {rs:+.2f}"))
    if sec % 1800 < 1 or (st.last_sec >= 0 and sec // 1800 != st.last_sec // 1800):
        out.append(("CONTROL_LONG", "BUY", "baseline: buy every 30 min"))  # what plain buying would have done
    return out


def _prev_day_hl(day):
    path = config.CORE_DB_PATH
    if not os.path.exists(path):
        return {}
    c = sqlite3.connect(path, timeout=5.0)
    try:
        c.execute("PRAGMA query_only=ON")
        d = c.execute("SELECT MAX(trade_date) FROM eod_bhavcopy WHERE trade_date < ?", (day,)).fetchone()[0]
        return {s: (h, l) for s, h, l in c.execute("SELECT symbol, high, low FROM eod_bhavcopy WHERE trade_date = ?", (d,))} if d else {}
    finally:
        c.close()


COLS = "id, ts, segment, symbol, ltp, cum_vol, atp, best_bid, best_ask, day_high, day_low, oi"


class Scanner:
    def __init__(self, prev_hl=None):
        self.syms = collections.defaultdict(_Sym)
        self.nifty_hist = []  # (sec, ltp), ~16 min
        self.n15_cache = (None, None)  # (sec, nifty 15m change)
        self.prev_hl = prev_hl or {}
        self.events = []

    def feed(self, row):
        _id, ts, seg, sym, ltp, cv, atp, bid, ask, hi, lo, oi = row
        if not _clean(seg, ltp, bid, ask, hi, lo):
            return []
        if seg == "INDEX":
            sec = int(ts)
            nh = self.nifty_hist
            if not nh or nh[-1][0] != sec:
                nh.append((sec, ltp))
            else:
                nh[-1] = (sec, ltp)
            if len(nh) > 1300:
                del nh[:len(nh) - 1000]
            return []
        st = self.syms[sym]
        if seg == "FUT":
            st.fut = (ts, ltp)
            if oi > 0 and (not st.oi_hist or int(ts) - st.oi_hist[-1][0] >= 60):
                st.oi_hist.append((int(ts), oi, ltp))
                while st.oi_hist and st.oi_hist[0][0] < int(ts) - 1200:
                    st.oi_hist.popleft()
            return []
        st.cash = (ts, ltp)
        sec = int(ts)
        if st.fut and abs(st.fut[0] - ts) <= BASIS_FRESH_SEC:
            b = (st.fut[1] - ltp) / ltp * 100
            if st.basis and st.basis[-1][0] == sec:
                st.basis[-1] = (sec, b)
            else:
                st.basis.append((sec, b))
            while st.basis and st.basis[0][0] < sec - 400:
                st.basis.popleft()
        if sec == st.last_sec:
            st.hist[-1] = (sec, ltp, cv, atp)
            return []
        st.hist.append((sec, ltp, cv, atp))
        if len(st.hist) > 2400:
            del st.hist[:len(st.hist) - 1950]
        minute = sec // 60
        if st.last_min is None:
            st.last_min, st.last_min_cv = minute, cv
        elif minute > st.last_min:
            if minute == st.last_min + 1 and cv >= st.last_min_cv:
                st.min_vols.append(cv - st.last_min_cv)
                while len(st.min_vols) > 30:
                    st.min_vols.popleft()
                st.med = statistics.median(st.min_vols) if len(st.min_vols) >= 10 else None
            st.last_min, st.last_min_cv = minute, cv
        if self.n15_cache[0] != sec:
            n15, nh = None, self.nifty_hist
            if nh and nh[-1][0] >= sec - 5:
                j = bisect.bisect_right(nh, sec - 900, key=lambda x: x[0]) - 1
                n15 = (nh[-1][1] - nh[j][1]) / nh[j][1] * 100 if j >= 0 and nh[j][1] else None
            self.n15_cache = (sec, n15)
        n15 = self.n15_cache[1]
        fired = []
        for probe, d, info in _probes(st, sec, ltp, cv, atp, self.prev_hl.get(sym), n15):
            gap = 10**9 if probe in ONCE_PER_DAY else COOLDOWN_SEC
            if ts - st.fired.get(probe, -1e12) >= gap:
                st.fired[probe] = ts
                ev = {"ts": ts, "symbol": sym, "probe": probe, "dir": d, "entry": ltp, "info": info}
                self.events.append(ev)
                fired.append(ev)
        st.last_sec = sec
        return fired


def scan(conn, start_ts=None, end_ts=None, symbols=None, prev_hl=None):
    where, args = ["1=1"], []
    if start_ts:
        where.append("ts >= ?"); args.append(start_ts)
    if end_ts:
        where.append("ts <= ?"); args.append(end_ts)
    if symbols:
        where.append(f"(symbol IN ({','.join('?' * len(symbols))}) OR segment = 'INDEX')"); args += symbols
    sc = Scanner(prev_hl)
    for row in conn.execute(f"SELECT {COLS} FROM ticks WHERE {' AND '.join(where)} ORDER BY ts, id", args):
        sc.feed(row)
    return sc.events


def outcome(conn, ev):
    rows = conn.execute(
        "SELECT ts, ltp, best_bid, best_ask, day_high, day_low FROM ticks WHERE segment='CASH' AND symbol=? AND ts > ? AND ts <= ? ORDER BY ts",
        (ev["symbol"], ev["ts"], ev["ts"] + max(HORIZONS))).fetchall()
    sign = 1 if ev["dir"] == "BUY" else -1
    e = ev["entry"]
    path = [(t, (p - e) / e * 100 * sign) for t, p, b, a, hi, lo in rows if _clean("CASH", p, b, a, hi, lo)]
    res = {}
    for h in HORIZONS:
        pts = [r for t, r in path if t <= ev["ts"] + h]
        complete = path and path[-1][0] >= ev["ts"] + h * 0.9
        res[f"ret_{h}s"] = round(pts[-1], 3) if (pts and complete) else None
    res["mfe"] = round(max((r for _, r in path), default=0.0), 3)
    res["mae"] = round(min((r for _, r in path), default=0.0), 3)
    res["tp_first"] = None
    for _, r in path:
        if r >= TARGET_PCT:
            res["tp_first"] = 1
            break
        if r <= -STOP_PCT:
            res["tp_first"] = 0
            break
    return res


def summarize(events):
    by = collections.defaultdict(list)
    for e in events:
        by[e["probe"]].append(e)
    lines = []
    hdr = (f"{'probe':14} {'n':>4} | {'win5m':>6} {'avg1m':>7} {'avg5m':>7} {'avg15m':>7} {'net5m':>7} | "
           f"{'mfe':>6} {'mae':>6} | {'tp>sl':>6} (n)")
    for probe, evs in sorted(by.items()):
        def avg(k):
            v = [e[k] for e in evs if e[k] is not None]
            return (sum(v) / len(v) * 100, len(v)) if v else (None, 0)  # in bps
        r5 = [e["ret_300s"] for e in evs if e["ret_300s"] is not None]
        win = (sum(1 for r in r5 if r > 0) / len(r5) * 100) if r5 else None
        a1, a5, a15 = avg("ret_60s")[0], avg("ret_300s")[0], avg("ret_900s")[0]
        tp = [e["tp_first"] for e in evs if e["tp_first"] is not None]
        f = lambda x, w=7: f"{x:{w}.1f}" if x is not None else f"{'-':>{w}}"
        lines.append(f"{probe:14} {len(evs):4} | {f(win, 6)} {f(a1)} {f(a5)} {f(a15)} {f(a5 - COST_BPS if a5 is not None else None)} | "
                     f"{f(sum(e['mfe'] for e in evs) / len(evs) * 100, 6)} {f(sum(e['mae'] for e in evs) / len(evs) * 100, 6)} | "
                     f"{f(sum(tp) / len(tp) * 100 if tp else None, 6)} ({len(tp)})")
    return hdr, lines, by


KEYS = ["time", "symbol", "probe", "dir", "entry", "info", "ret_60s", "ret_300s", "ret_900s", "mfe", "mae", "tp_first"]


def _print_table(day, events, title=""):
    hdr, lines, _ = summarize(events)
    print(f"\n=== {title}{day} | returns in bps (1 bps = 0.01%), direction-adjusted | net5m = avg5m - {COST_BPS} bps cost ===")
    print(hdr)
    for l in lines:
        print(l)


def _save_signals(path, events):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=KEYS)
        w.writeheader()
        for e in sorted(events, key=lambda x: x["ts"]):
            w.writerow({**{k: e.get(k) for k in KEYS}, "time": dt.datetime.fromtimestamp(e["ts"], IST).strftime("%H:%M:%S")})


def _append_summary(day, events):
    _, _, by = summarize(events)
    summ = os.path.join(OUT_DIR, "summary.csv")
    new = not os.path.exists(summ)
    with open(summ, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["day", "probe", "n", "win5m_pct", "avg5m_bps", "avg15m_bps", "tp_before_sl_pct"])
        for probe, evs in sorted(by.items()):
            r5 = [e["ret_300s"] for e in evs if e["ret_300s"] is not None]
            r15 = [e["ret_900s"] for e in evs if e["ret_900s"] is not None]
            tp = [e["tp_first"] for e in evs if e["tp_first"] is not None]
            w.writerow([day, probe, len(evs),
                        round(sum(r > 0 for r in r5) / len(r5) * 100, 1) if r5 else "",
                        round(sum(r5) / len(r5) * 100, 1) if r5 else "",
                        round(sum(r15) / len(r15) * 100, 1) if r15 else "",
                        round(sum(tp) / len(tp) * 100, 1) if tp else ""])
    return summ


def live(db_path, day, symbols, refresh_sec, catchup_min=LIVE_CATCHUP_MIN):
    import time
    conn = sqlite3.connect(db_path, timeout=5.0)
    conn.execute("PRAGMA query_only=ON")  # read-only: safe while the recorder writes
    sc = Scanner(_prev_day_hl(day))
    want = set(symbols) if symbols else None
    done = set()  # done = events whose 15-min outcome is final
    # opening range straight from SQL (no need to replay the whole morning)
    orb_end = dt.datetime.fromisoformat(f"{day}T{ORB_END}:00").replace(tzinfo=IST).timestamp()
    for sym, hi, lo in conn.execute(
            "SELECT symbol, MAX(ltp), MIN(ltp) FROM ticks WHERE segment='CASH' AND ts < ? AND ltp > 0 "
            "AND NOT (best_bid > 0 AND best_ask > 0 AND best_ask < best_bid) GROUP BY symbol", (orb_end,)):
        sc.syms[sym].orb_hi, sc.syms[sym].orb_lo = hi, lo
    if catchup_min > 0:
        cut = time.time() - catchup_min * 60
        first = conn.execute("SELECT MIN(id) FROM ticks WHERE ts >= ?", (cut,)).fetchone()[0]
        last_id = (first - 1) if first else (conn.execute("SELECT COALESCE(MAX(id), 0) FROM ticks").fetchone()[0])
    else:
        last_id = 0  # whole day from 09:15
    out_file = os.path.join(OUT_DIR, f"signals_{day}_live.csv")

    def pull(quiet):
        nonlocal last_id
        n, t_start, next_note = 0, time.time(), 1_000_000
        while True:
            rows = conn.execute(f"SELECT {COLS} FROM ticks WHERE id > ? ORDER BY id LIMIT 50000", (last_id,)).fetchall()
            if not rows:
                return n
            if quiet and n >= next_note:
                next_note += 1_000_000
                print(f"[LIVE]   ... {n:,} ticks read, up to {dt.datetime.fromtimestamp(rows[0][1], IST):%H:%M:%S} "
                      f"({n / max(1e-9, time.time() - t_start):,.0f}/s)", flush=True)
            for row in rows:
                if want and row[2] != "INDEX" and row[3] not in want:
                    continue
                for ev in sc.feed(row):
                    if not quiet:
                        t = dt.datetime.fromtimestamp(ev["ts"], IST).strftime("%H:%M:%S")
                        print(f"[{t}] NEW {ev['probe']:14} {ev['dir']:4} {ev['symbol']:12} @ {ev['entry']:<10} {ev['info']}")
            last_id = rows[-1][0]
            n += len(rows)

    def score():
        now = time.time()
        for i, ev in enumerate(sc.events):
            if i in done or now < ev["ts"] + 60:
                continue
            ev.update(outcome(conn, ev))
            if now >= ev["ts"] + max(HORIZONS) + 5:
                done.add(i)
        for ev in sc.events:  # not yet measured -> blank, not counted
            for k in ("ret_60s", "ret_300s", "ret_900s", "tp_first"):
                ev.setdefault(k, None)
            ev.setdefault("mfe", 0.0)
            ev.setdefault("mae", 0.0)

    span = f"the last {catchup_min} min" if catchup_min > 0 else "the whole day from 09:15"
    print(f"[LIVE] {db_path} | catching up on {span} ...", flush=True)
    caught = pull(quiet=True)
    print(f"[LIVE] caught up ({caught:,} ticks, {len(sc.events)} signals so far). New signals print as they fire; "
          f"scoreboard every {refresh_sec}s. Ctrl+C to stop.")
    next_board = 0.0
    try:
        while True:
            pull(quiet=False)
            if time.time() >= next_board:
                score()
                ready = [e for e in sc.events if e.get("ret_60s") is not None]
                _print_table(day, ready, title=f"LIVE {dt.datetime.now(IST):%H:%M:%S} | {len(ready)}/{len(sc.events)} measured | ")
                next_board = time.time() + refresh_sec
            time.sleep(2)
    except KeyboardInterrupt:
        print("\n[LIVE] stopping, final scoring ...")
    score()
    conn.close()
    _save_signals(out_file, sc.events)
    print(f"[LIVE] saved {out_file} (summary.csv is updated only by the evening run)")


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    opts = dict(a[2:].split("=", 1) for a in sys.argv[1:] if a.startswith("--") and "=" in a)
    is_live = "--live" in sys.argv
    if is_live:
        db_path = args[0] if args else os.path.join(config.RECORDINGS_DIR, f"ticks_{dt.datetime.now(IST):%Y-%m-%d}.db")
    else:
        db_path = args[0] if args else sorted(f for f in os.listdir(config.RECORDINGS_DIR) if f.startswith("ticks_"))[-1]
    if not os.path.isabs(db_path) and not os.path.exists(db_path):
        db_path = os.path.join(config.RECORDINGS_DIR, db_path)
    if not os.path.exists(db_path):
        raise SystemExit(f"{db_path} not found - is record_today.py running?")
    m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(db_path))
    day = m.group(0) if m else "unknown"
    to_ts = lambda hm: dt.datetime.fromisoformat(f"{day}T{hm}:00").replace(tzinfo=IST).timestamp() if hm and m else None
    symbols = [s.strip().upper() for s in opts.get("symbols", "").split(",") if s.strip()] or None

    if is_live:
        if not m:
            day = dt.datetime.now(IST).date().isoformat()
        live(db_path, day, symbols, int(opts.get("every", 300)), int(opts.get("catchup", LIVE_CATCHUP_MIN)))
        return

    conn = sqlite3.connect(db_path, timeout=5.0)
    conn.execute("PRAGMA query_only=ON")  # read-only: safe while the recorder writes
    print(f"[LAB] {db_path} | day {day} | scanning ...")
    events = scan(conn, to_ts(opts.get("start")), to_ts(opts.get("end")), symbols, _prev_day_hl(day))
    print(f"[LAB] {len(events)} signals, measuring what happened next ...")
    for ev in events:
        ev.update(outcome(conn, ev))
    conn.close()

    _print_table(day, events)
    print("\nwin5m = % of signals in profit after 5 min | tp>sl = % that hit +"
          f"{TARGET_PCT}% before -{STOP_PCT}% | compare every probe with CONTROL_LONG")
    sig_file = os.path.join(OUT_DIR, f"signals_{day}.csv")
    _save_signals(sig_file, events)
    summ = _append_summary(day, events)
    print(f"\n[LAB] saved {sig_file} and appended {summ}")


if __name__ == "__main__":
    main()

import datetime as dt
import os
import sqlite3
import sys
import time

import config
import db

INTERVAL_SEC = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 15
ONCE = "--once" in sys.argv
SILENT_SEC = 300  # a symbol with no tick for 5 min is reported as silent
STALE_FEED_SEC = 20


def _now():
    return dt.datetime.now(config.IST)


def _expected():
    conn = db.init_core_db(config.CORE_DB_PATH)
    try:
        rows = db.load_scrip_cache(conn, _now().date().isoformat())
    finally:
        conn.close()
    exp = {"CASH": set(), "FUT": set(), "INDEX": set()}
    for r in rows:
        exp.setdefault(r["segment"], set()).add(r["symbol"])
    return exp


def _open(path):
    conn = sqlite3.connect(path, timeout=5.0)
    conn.execute("PRAGMA query_only=ON")  # never writes; safe next to the running recorder
    return conn


def check(conn, exp, since):
    now = time.time()
    last_ts = conn.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
    if last_ts is None:
        print(f"[{_now():%H:%M:%S}] no ticks yet")
        return
    lag = now - last_ts
    rows = conn.execute("""
        SELECT segment, COUNT(*),
               SUM(ltp <= 0),
               SUM(day_high > 0 AND day_low > 0 AND (ltp > day_high + 0.05 OR ltp < day_low - 0.05)),
               SUM(segment != 'INDEX' AND (best_bid <= 0 OR best_ask <= 0)),
               SUM(best_bid > 0 AND best_ask > 0 AND best_ask < best_bid),
               SUM(segment = 'FUT' AND oi <= 0),
               SUM(segment != 'INDEX' AND cum_vol <= 0)
        FROM ticks WHERE ts > ? GROUP BY segment""", (since,)).fetchall()
    seen = {}
    for seg, sym in conn.execute("SELECT DISTINCT segment, symbol FROM ticks WHERE ts > ?", (now - SILENT_SEC,)):
        seen.setdefault(seg, set()).add(sym)
    nifty = conn.execute("SELECT ltp, prev_close FROM ticks WHERE segment='INDEX' ORDER BY ts DESC LIMIT 1").fetchone()

    warns = []
    feed = "OK" if lag <= STALE_FEED_SEC else f"STALE {lag:.0f}s"
    if lag > STALE_FEED_SEC:
        warns.append(f"no new tick for {lag:.0f}s")
    span = max(1.0, now - since)
    print(f"\n[{_now():%H:%M:%S}] feed {feed} | last tick {dt.datetime.fromtimestamp(last_ts, config.IST):%H:%M:%S}"
          + (f" | NIFTY {nifty[0]:,.2f} ({(nifty[0] - nifty[1]) / nifty[1] * 100:+.2f}%)" if nifty and nifty[1] else ""))
    print("  seg   | ticks  t/s  | active/expected | ltp<=0 ltp_out_HL no_bid_ask crossed oi<=0 vol<=0")
    by_seg = {r[0]: r for r in rows}
    for seg in ("CASH", "FUT", "INDEX"):
        r = by_seg.get(seg, (seg, 0, 0, 0, 0, 0, 0, 0))
        n = r[1] or 0
        act, tot = len(seen.get(seg, ())), len(exp.get(seg, ())) or "?"
        bad = [r[2] or 0, r[3] or 0, r[4] or 0, r[5] or 0, r[6] or 0, r[7] or 0]
        print(f"  {seg:5} | {n:6} {n / span:5.0f} | {act:3}/{tot:<3}          | "
              f"{bad[0]:6} {bad[1]:10} {bad[2]:10} {bad[3]:7} {bad[4]:5} {bad[5]:6}")
        if n and bad[1]:
            warns.append(f"{seg}: {bad[1]} ltp outside day high/low")
        if n and bad[3]:
            warns.append(f"{seg}: {bad[3]} crossed book (ask<bid)")
        if seg == "FUT" and n and bad[4]:
            warns.append(f"FUT: {bad[4]} ticks without OI")
        silent = sorted(exp.get(seg, set()) - seen.get(seg, set()))
        if silent and _now().strftime("%H:%M") >= "09:25":
            warns.append(f"{seg}: {len(silent)} silent >5m: {', '.join(silent[:8])}{' ...' if len(silent) > 8 else ''}")
    print("  " + ("WARN: " + " | ".join(warns) if warns else "all checks OK"))


def main():
    path = os.path.join(config.RECORDINGS_DIR, f"ticks_{_now():%Y-%m-%d}.db")
    if not os.path.exists(path):
        raise SystemExit(f"{path} not found - is record_today.py running?")
    exp = _expected()
    print(f"Watching {path} every {INTERVAL_SEC}s (read-only). Expected: "
          f"CASH {len(exp.get('CASH', ()))} | FUT {len(exp.get('FUT', ()))} | INDEX {len(exp.get('INDEX', ()))}. Ctrl+C to stop.")
    conn = _open(path)
    since = time.time() - INTERVAL_SEC
    try:
        while True:
            check(conn, exp, since)
            if ONCE:
                break
            since = time.time()
            time.sleep(INTERVAL_SEC)
    except KeyboardInterrupt:
        pass
    finally:
        conn.close()


if __name__ == "__main__":
    main()

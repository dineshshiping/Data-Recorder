import datetime as dt
import glob
import os
import sqlite3

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
files = sorted(f for f in glob.glob(os.path.join("recordings", "ticks_*.db")) if "sample" not in f)
if not files:
    raise SystemExit("recordings/ में कोई ticks_*.db फ़ाइल नहीं मिली।")

db_path = files[-1]
conn = sqlite3.connect(db_path)
conn.row_factory = sqlite3.Row

total, t_min, t_max = conn.execute("SELECT COUNT(*), MIN(ts), MAX(ts) FROM ticks").fetchone()
fmt = lambda t: dt.datetime.fromtimestamp(t, IST).strftime("%H:%M:%S") if t else "None"
print(f"DB: {db_path} | Total Ticks: {total:,} | Window: {fmt(t_min)} to {fmt(t_max)} IST\n")

sql = """
    SELECT segment, COUNT(*) n, COUNT(DISTINCT symbol) syms,
           SUM(CASE WHEN cum_vol > 0 THEN 1 ELSE 0 END) vol_ok,
           SUM(CASE WHEN atp > 0 THEN 1 ELSE 0 END) atp_ok,
           SUM(CASE WHEN best_bid > 0 AND best_ask > 0 THEN 1 ELSE 0 END) ba_ok,
           SUM(CASE WHEN oi > 0 THEN 1 ELSE 0 END) oi_ok
    FROM ticks GROUP BY segment
"""
for r in conn.execute(sql):
    n = max(1, r["n"])
    print(
        f"[{r['segment']:5}] Ticks: {r['n']:7,} | Syms: {r['syms']:3} | "
        f"Vol: {r['vol_ok']*100/n:5.1f}% | ATP: {r['atp_ok']*100/n:5.1f}% | "
        f"Bid/Ask: {r['ba_ok']*100/n:5.1f}% | OI: {r['oi_ok']*100/n:5.1f}%"
    )

gaps = conn.execute("""
    SELECT COUNT(*) FROM (
        SELECT ts - LAG(ts) OVER (ORDER BY ts, id) AS diff FROM ticks
    ) WHERE diff > 15
""").fetchone()[0]
print(f"\nFeed Gaps (over 15s): {gaps}")

print("\n--- Sample Ticks ---")
for seg in ("CASH", "FUT", "INDEX"):
    row = conn.execute("SELECT * FROM ticks WHERE segment = ? ORDER BY id DESC LIMIT 1", (seg,)).fetchone()
    print(seg, dict(row) if row else "NONE")
conn.close()

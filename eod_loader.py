import datetime as dt
import os
import statistics
import time

import requests

import config
import db
import scrip_master

BHAV_URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{:%d%m%Y}.csv"
DAYS = 20
MAX_LOOKBACK_DAYS = 45  # calendar days; enough to find 20 sessions across holidays


def _num(v, cast=float):
    try:
        return cast(float(v))
    except (TypeError, ValueError):
        return None  # NSE writes "-" when delivery data is missing


def _parse_nse_date(val, fallback):
    s = (val or "").strip()
    for fmt in ("%d-%b-%Y", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(s.title(), fmt).date().isoformat()
        except ValueError:
            pass
    return fallback.isoformat()


def fetch_day(day, symbols):
    r = requests.get(BHAV_URL.format(day), headers=scrip_master.UA, timeout=20)
    if r.status_code == 404:
        return None  # holiday, or today's file not published yet (~18:00 IST)
    r.raise_for_status()
    rows = scrip_master._read_csv(r.content.decode("utf-8-sig", "replace"))  # BOM-safe header
    if not rows or "SYMBOL" not in rows[0] or "DELIV_QTY" not in rows[0]:
        raise ValueError(f"unexpected bhavcopy format for {day}")
    return [
        (
            x["SYMBOL"],
            _parse_nse_date(x.get("DATE1"), day),
            _num(x["OPEN_PRICE"]),
            _num(x["HIGH_PRICE"]),
            _num(x["LOW_PRICE"]),
            _num(x["CLOSE_PRICE"]),
            _num(x["TTL_TRD_QNTY"], int),
            _num(x["DELIV_QTY"], int),
            _num(x["DELIV_PER"]),
        )
        for x in rows
        if x.get("SERIES") == "EQ" and x.get("SYMBOL") in symbols
    ]


def load_eod(days=DAYS + 1):  # +1: a replay of today (trade_date < today) still sees 20 prior sessions
    symbols = set(scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv")))
    conn = db.init_core_db(config.CORE_DB_PATH)
    try:
        have = {r[0] for r in conn.execute("SELECT DISTINCT trade_date FROM eod_bhavcopy")}
        day, saved = dt.datetime.now(config.IST).date(), 0
        sessions = set()  # distinct trade dates: a holiday serving the previous file must not count twice
        for _ in range(MAX_LOOKBACK_DAYS):
            if len(sessions) >= days:
                break
            if day.weekday() < 5:
                if day.isoformat() in have:
                    sessions.add(day.isoformat())
                else:
                    try:
                        rows = fetch_day(day, symbols)
                        if rows:
                            actual_date = rows[0][1]
                            sessions.add(actual_date)
                            if actual_date not in have:
                                saved += db.save_eod_rows(conn, rows)
                                have.add(actual_date)
                                print(f"[EOD] {actual_date} saved {len(rows)} symbols")
                            else:
                                print(f"[EOD] {day} returned already-cached {actual_date} (holiday), skipped")
                        else:
                            print(f"[EOD] {day} no bhavcopy (holiday / not published yet)")
                    except Exception as e:
                        print(f"[EOD] {day} failed, skipped: {e}")
                    time.sleep(1.0)  # polite pause for NSE archives
            day -= dt.timedelta(days=1)
        dates = [
            r[0] for r in conn.execute(
                "SELECT DISTINCT trade_date FROM eod_bhavcopy ORDER BY trade_date DESC LIMIT ?", (days,)
            )
        ]
        print(
            f"[EOD] New rows: {saved} | Sessions available: {len(dates)} "
            f"({dates[-1] if dates else '-'} to {dates[0] if dates else '-'})"
        )
        if len(dates) < days:
            print(f"[EOD] WARNING: only {len(dates)} of {days} sessions; ATR/RVOL seed will be short")
        return len(dates)
    finally:
        conn.close()


def _neutral_eod():
    return {
        "prev_high": 0.0, "prev_low": 0.0, "prev_close": 0.0,
        "atr_seed": 0.0, "vol_5m_seed": 1.0,
        "deliv_qty_ratio": 1.0, "eod_tag": "EOD_NEUTRAL",
    }


def load_eod_context(symbols, as_of_date=None, days=DAYS):
    """Build CONTRACT EodInfo strictly from trade_date < as_of_date (zero replay lookahead)."""
    cutoff = as_of_date or dt.datetime.now(config.IST).date().isoformat()
    out = {s: _neutral_eod() for s in symbols}
    if not symbols:
        return out
    conn = db.init_core_db(config.CORE_DB_PATH)
    try:
        dates = [
            r[0] for r in conn.execute(
                "SELECT DISTINCT trade_date FROM eod_bhavcopy WHERE trade_date < ? ORDER BY trade_date DESC LIMIT ?",
                (cutoff, days),
            )
        ]
        if not dates:
            return out
        sql = (
            f"SELECT * FROM eod_bhavcopy WHERE trade_date >= ? AND trade_date < ? "
            f"AND symbol IN ({','.join('?' * len(symbols))}) ORDER BY symbol, trade_date DESC"
        )
        by_sym = {}
        for r in conn.execute(sql, [dates[-1], cutoff, *symbols]):
            by_sym.setdefault(r["symbol"], []).append(dict(r))
    finally:
        conn.close()

    for sym, rows in by_sym.items():
        prev = rows[0]
        p_high = float(prev["high"] or 0.0)
        p_low = float(prev["low"] or 0.0)
        p_close = float(prev["close"] or 0.0)
        p_vol = int(prev["tot_vol"] or 0)
        p_deliv = int(prev["deliv_qty"] or 0)

        delivs = [int(r["deliv_qty"]) for r in rows if (r["deliv_qty"] or 0) > 0]
        median_deliv = statistics.median(delivs) if delivs else 1
        ratio = round(p_deliv / max(1, median_deliv), 2)
        recent_hits = sum(1 for r in rows[:3] if ((r["deliv_qty"] or 0) / max(1, median_deliv)) >= 1.4)
        is_spike = (len(delivs) >= 5) and ((ratio >= 1.5) or (recent_hits >= 2))  # no tag on a 2-3 day median

        rng = max(0.0, p_high - p_low)
        daily_clv = 0.5 if rng < max(0.05, p_close * 0.0005) else (p_close - p_low) / rng
        if is_spike and daily_clv >= 0.65:
            tag = "EOD_ACCUMULATION"
        elif is_spike and daily_clv <= 0.35:
            tag = "EOD_DISTRIBUTION"
        else:
            tag = "EOD_NEUTRAL"

        out[sym] = {
            "prev_high": p_high,
            "prev_low": p_low,
            "prev_close": p_close,
            "atr_seed": round(max(rng / 8.5, p_close * 0.0015), 2) if p_close > 0 else 0.0,
            "vol_5m_seed": round(max(1.0, p_vol / 75.0), 2),
            "deliv_qty_ratio": ratio,
            "eod_tag": tag,
        }
    return out


if __name__ == "__main__":
    load_eod()
    sample = load_eod_context(["RELIANCE", "HINDALCO", "SBIN"])
    for k, v in sample.items():
        print(f"[CTX] {k}: {v}")

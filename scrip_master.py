import csv
import datetime as dt
import io
import os
import time

import requests

import config
import db

NSE_N200_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"}
INDEX_SYMBOL = "NIFTY 50"
INDEX_TOKEN = "Nifty 50"  # SFeed subscribes indices by name
FO_EPOCH_OFFSET = 315513000  # exact 1980-01-01 00:00:00 IST offset for NSE FO expiries


def _read_csv(text):
    return [
        {k.strip(): (v or "").strip() for k, v in row.items() if isinstance(k, str)}
        for row in csv.DictReader(io.StringIO(text))
    ]


def load_nifty200_symbols(cache_path="data/nifty200.csv"):
    fresh = os.path.exists(cache_path) and (time.time() - os.path.getmtime(cache_path)) < 7 * 86400
    if not fresh:
        try:
            r = requests.get(NSE_N200_URL, headers=UA, timeout=10)
            r.raise_for_status()
            if "Symbol" not in r.text[:300]:
                raise ValueError("unexpected NSE response (no Symbol header)")
            os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
            with open(cache_path + ".tmp", "w", encoding="utf-8", newline="") as f:
                f.write(r.text)
            os.replace(cache_path + ".tmp", cache_path)
        except Exception as e:
            if not os.path.exists(cache_path):
                raise RuntimeError(f"Nifty 200 download failed and no cache at {cache_path}: {e}")
            print(f"[SCRIP] NSE download failed ({e}); using cached {cache_path}")
    with open(cache_path, encoding="utf-8-sig", newline="") as f:
        return sorted({r["Symbol"] for r in _read_csv(f.read()) if r.get("Symbol")})


def _fetch_segment(client, segment):
    url = client.scrip_master(exchange_segment=segment)
    if not isinstance(url, str):
        raise RuntimeError(f"scrip_master({segment}) failed: {url}")
    r = requests.get(url, headers=UA, timeout=60)
    r.raise_for_status()
    rows = _read_csv(r.content.decode("utf-8-sig", "replace"))
    if not rows:
        raise RuntimeError(f"scrip_master({segment}) CSV is empty")
    return rows


def _expiry(row):
    ts = int(float(row.get("lExpiryDate") or row.get("pExpiryDate") or 0))
    if 0 < ts < 1_600_000_000:
        ts += FO_EPOCH_OFFSET
    return dt.datetime.fromtimestamp(ts, config.IST).date() if ts > 0 else None


def _weekdays_left(today, expiry):
    return sum(1 for i in range(1, (expiry - today).days + 1) if (today + dt.timedelta(days=i)).weekday() < 5)


def _fetch_rows(client, symbols, today):
    want = set(symbols)
    cash = {
        r["pSymbolName"]: r["pSymbol"]
        for r in _fetch_segment(client, "nse_cm")
        if r.get("pGroup") == "EQ" and r.get("pSymbolName") in want and r.get("pSymbol")
    }
    missing = sorted(want - set(cash))
    if missing:
        print(f"[SCRIP] {len(missing)} symbols not found in nse_cm EQ: {missing}")
    rows = [(INDEX_TOKEN, "INDEX", INDEX_SYMBOL, "")] + [(t, "CASH", s, "") for s, t in sorted(cash.items())]
    try:  # Cash-Only Auto-Fallback if F&O fails
        by_sym = {}
        for r in _fetch_segment(client, "nse_fo"):
            if r.get("pInstType") == "FUTSTK" and r.get("pSymbolName") in want and r.get("pSymbol"):
                exp = _expiry(r)
                if exp and exp >= today:
                    by_sym.setdefault(r["pSymbolName"], []).append((exp, r["pSymbol"]))
        for sym, lst in sorted(by_sym.items()):
            lst.sort()
            exp, tok = lst[1] if len(lst) > 1 and _weekdays_left(today, lst[0][0]) <= 2 else lst[0]
            rows.append((tok, "FUT", sym, exp.isoformat()))
    except Exception as e:
        print(f"[SCRIP] F&O mapping failed, continuing CASH-only: {e}")
    return rows


def _build_maps(rows):
    token_to_info, symbol_to_tokens = {}, {}
    for tok, seg, sym, exp in rows:
        exch = "nse_fo" if seg == "FUT" else "nse_cm"
        key = f"{exch}:{tok}"
        if key in token_to_info:
            continue
        token_to_info[key] = {"token": tok, "symbol": sym, "segment": seg, "exch_seg": exch, "expiry": exp or None}
        entry = symbol_to_tokens.setdefault(sym, {"cash": None, "fut": None})
        entry["fut" if seg == "FUT" else "cash"] = key
    return token_to_info, symbol_to_tokens


def load_symbol_maps(client, symbols):
    today = dt.datetime.now(config.IST).date()
    conn = db.init_core_db(config.CORE_DB_PATH)
    try:
        rows = [(r["token"], r["segment"], r["symbol"], r["expiry"]) for r in db.load_scrip_cache(conn, today.isoformat())]
        if rows:
            print(f"[SCRIP] Using cached scrip map for {today} ({len(rows)} tokens)")
        else:
            rows = _fetch_rows(client, symbols, today)
            if any(r[1] == "FUT" for r in rows):
                db.save_scrip_cache(conn, today.isoformat(), rows)
    finally:
        conn.close()
    return _build_maps(rows)


if __name__ == "__main__":
    import auth
    t2i, _ = load_symbol_maps(auth.get_authenticated_client(), load_nifty200_symbols())
    segs = [v["segment"] for v in t2i.values()]
    print(f"Cash: {segs.count('CASH')} | Index: {segs.count('INDEX')} | Futures: {segs.count('FUT')}")
    fut = next(((k, v) for k, v in t2i.items() if v["segment"] == "FUT"), None)
    print(f"Sample FUT: {fut[1]['symbol']} {fut[0]} expiry {fut[1]['expiry']}" if fut else "Sample FUT: none mapped")

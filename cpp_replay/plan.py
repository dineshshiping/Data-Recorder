"""Writes the replay plan for the C++ engine, using the existing Python code (no logic duplicated):
EOD context (eod_loader.load_eod_context), sniper settings (sniper_filter constants, i.e. config.py),
replay window and symbol filter exactly like main.py --mode REPLAY.

    python cpp_replay/plan.py --db recordings/ticks_2026-12-01.db [--start HH:MM] [--end HH:MM] [--symbols A,B] --out plan.tsv
"""
import argparse
import glob
import hashlib
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
PORTED = ("candle_engine.py", "pressure_engine.py", "pattern_detector.py", "sniper_filter.py")


def _sha(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def check_port_is_current():
    want = {}
    with open(os.path.join(HERE, "PORTED_FROM.txt"), encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if len(parts) == 2 and parts[1] in PORTED:
                want[parts[1]] = parts[0]
    changed = [n for n in PORTED if want.get(n) != _sha(os.path.join(REPO, n))]
    if changed:
        print("[CPP_REPLAY] WARNING: these Python files changed after the C++ port was made: " + ", ".join(changed))
        print("[CPP_REPLAY] WARNING: C++ results may differ. Run: python cpp_replay/compare.py --db <db>")
    return not changed


def check_fixed_constants():
    import candle_engine as ce
    import pressure_engine as pe
    fixed = {  # hard-coded in candle.hpp / pressure.hpp
        "candle WIN_1M": (ce.WIN_1M, 60), "candle WIN_5M": (ce.WIN_5M, 300), "candle WIN_10M": (ce.WIN_10M, 600),
        "candle WIN_15M": (ce.WIN_15M, 900), "candle PRUNE_SEC": (ce.PRUNE_SEC, 905),
        "candle GAP_RESET_SEC": (ce.GAP_RESET_SEC, 15), "pressure WIN_5M": (pe.WIN_5M, 300),
        "pressure WIN_15M": (pe.WIN_15M, 900), "pressure PRUNE_SEC": (pe.PRUNE_SEC, 905),
        "pressure GAP_RESET_SEC": (pe.GAP_RESET_SEC, 15), "STALE_QUOTE_SEC": (pe.STALE_QUOTE_SEC, 3.0),
        "OI_REF_MAX_AGE_SEC": (pe.OI_REF_MAX_AGE_SEC, 1200.0), "OI_STALE_SEC": (pe.OI_STALE_SEC, 360.0),
    }
    bad = [f"{k}={v[0]} (C++ has {v[1]})" for k, v in fixed.items() if v[0] != v[1]]
    if bad:
        sys.exit("[CPP_REPLAY] ERROR: engine constants differ from the C++ port: " + "; ".join(bad))


def build_plan(replay_db=None, start_hhmm=None, end_hhmm=None, sym_filter=None):
    import config
    import eod_loader
    import scrip_master
    import datetime as dt
    import sniper_filter as sf

    def _hhmm_to_ts(date_str, hhmm):  # same as main._hhmm_to_ts (main.py imports the Kotak SDK, not needed here)
        if not hhmm:
            return None
        h, mm = map(int, hhmm.split(":"))
        d = dt.date.fromisoformat(date_str)
        return dt.datetime(d.year, d.month, d.day, h, mm, tzinfo=config.IST).timestamp()

    symbols = scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
    if not replay_db:
        files = sorted(f for f in glob.glob(os.path.join(config.RECORDINGS_DIR, "ticks_*.db")) if "sample" not in f)
        replay_db = files[-1] if files else config.REPLAY_DB_PATH
    m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(replay_db))
    as_of = m.group(0) if m else None
    eod_map = eod_loader.load_eod_context(symbols, as_of_date=as_of)
    start_ts = _hhmm_to_ts(as_of, start_hhmm) if as_of else None
    end_ts = _hhmm_to_ts(as_of, end_hhmm) if as_of else None
    sub_syms = sorted(set(sym_filter) | {"NIFTY 50"}) if sym_filter else None

    cfg = {
        "DB": replay_db, "DATE": as_of or "", "ZOMBIE_TIMEOUT_SEC": config.ZOMBIE_TIMEOUT_SEC,
        "START_TS": start_ts, "END_TS": end_ts, "SYMBOLS": ",".join(sub_syms) if sub_syms else "",
        "START_HHMM": sf.START_HHMM, "END_HHMM": sf.END_HHMM,
        "BASE_MIN_SCORE": sf.BASE_MIN_SCORE, "TIGHT_MIN_SCORE": sf.TIGHT_MIN_SCORE,
        "TIGHTEN_AFTER": sf.TIGHTEN_AFTER, "DAILY_MAX_ALERTS": sf.DAILY_MAX_ALERTS,
        "HOLD_CONFIRM_SEC": sf.HOLD_CONFIRM_SEC, "HYSTERESIS_PTS": sf.HYSTERESIS_PTS,
        "COOLDOWN_SAME_SEC": sf.COOLDOWN_SAME_SEC, "COOLDOWN_OPP_SEC": sf.COOLDOWN_OPP_SEC,
        "MAX_SPREAD_PCT": sf.MAX_SPREAD_PCT, "MIN_RISK_PCT": sf.MIN_RISK_PCT, "MAX_RISK_PCT": sf.MAX_RISK_PCT,
        "MAX_ATP_EXT_ATR": sf.MAX_ATP_EXT_ATR, "RUNAWAY_ATP_ATR": sf.RUNAWAY_ATP_ATR,
        "MAX_DAY_CHG_PCT": sf.MAX_DAY_CHG_PCT, "BURST_WINDOW_SEC": sf.BURST_WINDOW_SEC,
        "BURST_MAX_ALERTS": sf.BURST_MAX_ALERTS, "MAX_PENDING_SLOTS": sf.MAX_PENDING_SLOTS,
        "ABORT_COOLDOWN_SEC": sf.ABORT_COOLDOWN_SEC,
    }
    return cfg, eod_map


def _v(x):
    return "" if x is None else (repr(float(x)) if isinstance(x, float) else str(x))


def write_plan(path, cfg, eod_map):
    with open(path, "w", encoding="utf-8") as f:
        for k, v in cfg.items():
            f.write(f"CFG\t{k}\t{_v(v)}\n")
        for sym in sorted(eod_map):
            e = eod_map[sym]
            vals = [e["prev_high"], e["prev_low"], e["prev_close"], e["atr_seed"], e["vol_5m_seed"], e["deliv_qty_ratio"]]
            f.write("EOD\t" + sym + "\t" + "\t".join(repr(float(x)) for x in vals) + "\t" + e["eod_tag"] + "\n")


def main():
    p = argparse.ArgumentParser(description="Write replay plan for cpp_replay")
    p.add_argument("--db", dest="replay_db", default=None)
    p.add_argument("--start", dest="start_hhmm", default=None)
    p.add_argument("--end", dest="end_hhmm", default=None)
    p.add_argument("--symbols", default=None)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    a.out = os.path.abspath(a.out)
    if a.replay_db:
        a.replay_db = os.path.abspath(a.replay_db)
    os.chdir(REPO)
    sys.path.insert(0, REPO)
    check_fixed_constants()
    check_port_is_current()
    syms = [s.strip().upper() for s in a.symbols.split(",") if s.strip()] if a.symbols else None
    cfg, eod_map = build_plan(a.replay_db, a.start_hhmm, a.end_hhmm, syms)
    write_plan(a.out, cfg, eod_map)
    print(f"[CPP_REPLAY] plan: {a.out} | DB={cfg['DB']} | Date={cfg['DATE']} | EOD symbols={len(eod_map)}")


if __name__ == "__main__":
    main()

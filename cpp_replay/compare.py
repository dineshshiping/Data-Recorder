"""Proof that the C++ port matches Python: run the same DB through main.py (Python engines, unchanged)
and through cpp_replay, then compare every pattern candidate, every reject and every alert field.

    bash cpp_replay/compare.sh --db recordings/ticks_2026-12-01.db [--start 11:30 --end 12:30] [--symbols A,B]
"""
import argparse
import os
import subprocess
import sys
import tempfile
import time
import types

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
ALERT_KEYS = (
    "ts", "symbol", "direction", "pattern_type", "score",
    "bd.clv_rvol", "bd.atp", "bd.oi_basis", "bd.cvd", "bd.rs_pattern", "bd.eod", "bd.live_scaled",
    "quota_used", "quota_max", "entry_low", "entry_high", "stop_loss", "risk_pct", "target_1", "target_2",
    "atr", "clv_pct", "rvol_5m", "atp_gap_atr", "atp_dir", "oi_change_15m_pct", "oi_regime",
    "basis_change_15m_pct", "cvd_dir", "eod_tag", "eod_deliv_ratio", "data_mode", "obstacle_note",
)


def v(x):
    if x is None:
        return "None"
    if isinstance(x, bool) or isinstance(x, int) or isinstance(x, str):
        return str(x)
    return format(x, ".17g")


def alert_line(a):
    vals = [v(a["score_breakdown"][k[3:]]) if k.startswith("bd.") else v(a[k]) for k in ALERT_KEYS]
    return "A|" + "|".join(vals)


def py_dict(d):
    return "{" + ", ".join(f"'{k}': {n}" for k, n in d.items()) + "}"


def _stub_kotak_sdk():  # same stand-in as fast_replay/run_replay.py: REPLAY never logs in
    pkg = types.ModuleType("neo_api_client")
    ws = types.ModuleType("neo_api_client.websocket")
    feed = types.ModuleType("neo_api_client.websocket.feed")
    pkg.NeoAPI = feed.WsToken = object
    pkg.websocket, ws.feed = ws, feed
    sys.modules.update({"neo_api_client": pkg, "neo_api_client.websocket": ws, "neo_api_client.websocket.feed": feed})


def run_python(trace_path, db, start, end, syms, log_path):
    import main
    import pattern_detector
    import sniper_filter

    out = open(trace_path, "w", encoding="utf-8")
    holder = {}

    class TraceDetector(pattern_detector.PatternDetector):
        def detect(self, snap, rep):
            c = super().detect(snap, rep)
            if c:
                out.write("C|" + "|".join(v(c[k]) for k in (
                    "ts", "symbol", "direction", "pattern_type", "pattern_strength", "structural_stop_level",
                    "absorption_zone", "eod_tag", "eod_deliv_ratio")) + "\n")
            return c

    class TraceSniper(sniper_filter.SniperFilter):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            self._cur = (0.0, "")
            holder["s"] = self

        def _reject(self, reason):
            out.write(f"R|{v(self._cur[0])}|{self._cur[1]}|{reason}\n")
            return super()._reject(reason)

        def evaluate(self, candidate, candle_snap, pressure, nifty_state, ts=None):
            if candle_snap and pressure:
                self._cur = (float(candle_snap["ts"] if ts is None else ts), candle_snap["symbol"])
            alert = super().evaluate(candidate, candle_snap, pressure, nifty_state, ts)
            if alert:
                out.write(alert_line(alert) + "\n")
            return alert

    class QuietNotifier:  # alerts are taken from evaluate(); nothing to print or send
        def __init__(self, *a, **k):
            pass

        def start(self):
            pass

        def stop(self):
            pass

        def send_system_msg(self, text):
            pass

    main.PatternDetector, main.SniperFilter, main.Notifier = TraceDetector, TraceSniper, QuietNotifier
    saved = sys.stdout
    with open(log_path, "w", encoding="utf-8") as log:
        sys.stdout = log
        try:
            main.run("REPLAY", db, 0, start, end, syms)
        finally:
            sys.stdout = saved
    st = holder["s"].get_stats()
    out.write(f"S|{st['alerts_sent']}|{st['aborts']}|{py_dict(st['rejects'])}\n")
    out.close()


def diff_traces(py_path, cpp_path):
    with open(py_path, encoding="utf-8") as f:
        py = f.read().splitlines()
    with open(cpp_path, encoding="utf-8") as f:
        cp = f.read().splitlines()
    counts = {k: (sum(1 for x in py if x[:1] == k), sum(1 for x in cp if x[:1] == k)) for k in "CRAS"}
    print(f"[COMPARE] lines Python={len(py):,} C++={len(cp):,}")
    for k, name in (("C", "pattern candidates"), ("R", "rejects"), ("A", "alerts")):
        print(f"[COMPARE] {name:18}: Python {counts[k][0]:,} | C++ {counts[k][1]:,}")
    for i, (a, b) in enumerate(zip(py, cp)):
        if a != b:
            print(f"[COMPARE] FIRST DIFFERENCE at line {i + 1}:")
            for j in range(max(0, i - 3), i):
                print(f"   same  : {py[j]}")
            print(f"   Python: {a}")
            print(f"   C++   : {b}")
            return False
    if len(py) != len(cp):
        print(f"[COMPARE] one trace is longer (Python {len(py)} vs C++ {len(cp)} lines)")
        return False
    return True


def main_cli():
    p = argparse.ArgumentParser(description="Compare Python replay vs C++ replay")
    p.add_argument("--db", dest="replay_db", default=None)
    p.add_argument("--start", dest="start_hhmm", default=None)
    p.add_argument("--end", dest="end_hhmm", default=None)
    p.add_argument("--symbols", default=None)
    p.add_argument("--bin", default=os.path.join(HERE, "build", "replay_bin"))
    p.add_argument("--keep", default=None, help="folder to keep the two trace files")
    a = p.parse_args()
    a.bin = os.path.abspath(a.bin)
    if a.replay_db:
        a.replay_db = os.path.abspath(a.replay_db)
    work = os.path.abspath(a.keep) if a.keep else tempfile.mkdtemp(prefix="cpp_compare_")
    os.makedirs(work, exist_ok=True)
    os.chdir(REPO)
    sys.path.insert(0, REPO)
    sys.path.insert(0, HERE)
    _stub_kotak_sdk()
    import plan

    plan.check_fixed_constants()
    plan.check_port_is_current()
    syms = [s.strip().upper() for s in a.symbols.split(",") if s.strip()] if a.symbols else None
    cfg, eod_map = plan.build_plan(a.replay_db, a.start_hhmm, a.end_hhmm, syms)
    plan_path = os.path.join(work, "plan.tsv")
    plan.write_plan(plan_path, cfg, eod_map)

    cpp_trace, py_trace = os.path.join(work, "cpp.trace"), os.path.join(work, "py.trace")
    print(f"[COMPARE] DB={cfg['DB']} | work folder {work}")
    t0 = time.time()
    r = subprocess.run([a.bin, plan_path, "--trace", cpp_trace], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       text=True)
    with open(os.path.join(work, "cpp.log"), "w", encoding="utf-8") as f:
        f.write(r.stdout)
    if r.returncode != 0:
        print(r.stdout[-2000:])
        sys.exit(f"[COMPARE] C++ replay failed (exit {r.returncode})")
    t_cpp = time.time() - t0
    print(f"[COMPARE] C++ replay done in {t_cpp:.1f}s")
    t0 = time.time()
    run_python(py_trace, cfg["DB"], a.start_hhmm, a.end_hhmm, syms, os.path.join(work, "py.log"))
    t_py = time.time() - t0
    print(f"[COMPARE] Python replay done in {t_py:.1f}s ({sys.implementation.name})")
    ok = diff_traces(py_trace, cpp_trace)
    print(f"[COMPARE] speed: Python {t_py:.1f}s | C++ {t_cpp:.1f}s | {t_py / max(t_cpp, 1e-9):.1f}x faster")
    print("[COMPARE] RESULT: IDENTICAL ✅" if ok else "[COMPARE] RESULT: DIFFERENT ❌ (do not trust C++ for this DB)")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main_cli()

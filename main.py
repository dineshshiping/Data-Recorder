import argparse
import datetime as dt
import glob
import os
import queue
import re
import signal
import sqlite3
import time

import auth
import config
import db
import eod_loader
import scrip_master
from candle_engine import CandleEngine
from feed import LiveFeed, ReplayFeed
from notifier import Notifier
from pattern_detector import PatternDetector
from pressure_engine import PressureEngine
from sniper_filter import SniperFilter

PULSE_SEC = 900  # 15-minute terminal market pulse
DISCONNECT_WARN_SEC = 60.0
REPLAY_QUEUE_MAX = 200_000  # replay reads the DB faster than the engines run; cap memory


def _now_ist():
    return dt.datetime.now(config.IST)


def _hhmm_to_ts(date_str, hhmm):
    if not hhmm:
        return None
    h, m = map(int, hhmm.split(":"))
    d = dt.date.fromisoformat(date_str)
    return dt.datetime(d.year, d.month, d.day, h, m, tzinfo=config.IST).timestamp()


def _infer_replay_fno(db_path):
    conn = sqlite3.connect(db_path)
    try:
        futs = {r[0] for r in conn.execute("SELECT DISTINCT symbol FROM ticks WHERE segment = 'FUT'")}
    finally:
        conn.close()
    return {s: {"cash": s, "fut": s} for s in futs}


def _print_pulse(ts, mode, nifty, latest, stats, ticks_win, qsize, start_wall):
    t_str = dt.datetime.fromtimestamp(ts, config.IST).strftime("%H:%M:%S")
    adv = dec = abv = blw = lb = sb = sc = lu = 0
    for sym, (snap, rep) in latest.items():
        if sym == "NIFTY 50":
            continue
        if snap["day_chg_pct"] > 0:
            adv += 1
        elif snap["day_chg_pct"] < 0:
            dec += 1
        if snap["atp"] > 0:
            if snap["ltp"] >= snap["atp"]:
                abv += 1
            else:
                blw += 1
        reg = rep["oi_regime"]
        if reg == "LONG_BUILDUP":
            lb += 1
        elif reg == "SHORT_BUILDUP":
            sb += 1
        elif reg == "SHORT_COVERING":
            sc += 1
        elif reg == "LONG_UNWINDING":
            lu += 1
    ratio = f"{adv / max(1, dec):.2f}"
    up_m = int((time.monotonic() - start_wall) // 60)
    tps = ticks_win / max(1.0, min(PULSE_SEC, time.monotonic() - start_wall))
    print(
        "\n═══════════════════════════════════════════════════════════\n"
        f"📡 NIFTY 200 MARKET PULSE | {t_str} IST | {mode}\n"
        "═══════════════════════════════════════════════════════════\n"
        f"• Nifty 50:     {nifty['ltp']:,.2f} ({nifty['day_chg_pct']:+.2f}%) | 15m: {nifty['trend_15m']} ({nifty['chg_15m_pct']:+.2f}%)\n"
        f"• Breadth:      {adv} Adv | {dec} Dec | Ratio: {ratio}\n"
        f"• ATP Control:  {abv} Above ATP | {blw} Below ATP\n"
        f"• Futures OI:   {lb} Long BU | {sb} Short BU | {sc} Short Cov | {lu} Long Unw\n"
        f"• Sniper State: Alerts {stats['alerts_sent']}/{stats['quota_max']} | Pending(20s): {stats['pending_count']} | Rej: {sum(stats['rejects'].values())}\n"
        f"• Health:       ~{tps:.0f} ticks/s | Queue: {qsize} | Uptime: {up_m // 60}h {up_m % 60}m\n"
        "═══════════════════════════════════════════════════════════"
    )


def _update_nifty(snap, nifty):
    # never use day_chg_pct here: it carries the overnight gap; fall back to 5m, then 0
    c15, c5 = snap["c15m"], snap["c5m"]
    bar = c15 if (c15["ready"] and c15["o"] > 0) else (c5 if (c5["ready"] and c5["o"] > 0) else None)
    chg_15 = ((bar["c"] - bar["o"]) / bar["o"]) * 100.0 if bar else 0.0
    trend = "BULLISH" if chg_15 >= 0.10 else ("BEARISH" if chg_15 <= -0.10 else "SIDEWAYS")
    nifty.update({
        "ltp": snap["ltp"],
        "day_chg_pct": snap["day_chg_pct"],
        "chg_15m_pct": round(chg_15, 2),
        "trend_15m": trend,
        "ready": bool(bar),
    })


def run(mode, replay_db=None, speed=None, start_hhmm=None, end_hhmm=None, sym_filter=None):
    is_live = (mode == "LIVE")
    shutdown_hhmm = getattr(config, "SHUTDOWN_TIME", "15:35")
    if is_live and _now_ist().strftime("%H:%M") >= shutdown_hhmm:
        print(f"Past {shutdown_hhmm} IST — market session closed.")
        return

    symbols = scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
    tick_queue = queue.Queue() if is_live else queue.Queue(maxsize=REPLAY_QUEUE_MAX)  # LIVE must never block the feed
    alert_queue = queue.Queue()
    writer = None

    if is_live:
        print("[INIT] Updating NSE EOD Bhavcopy...")
        try:
            eod_loader.load_eod()
        except Exception as e:  # NSE down must not stop the live scanner
            print(f"[INIT] EOD update failed ({e}); continuing with cached SQLite EOD data")
        eod_map = eod_loader.load_eod_context(symbols)
        client = auth.get_authenticated_client()
        print("[INIT] Kotak Neo login successful")
        token_to_info, symbol_to_tokens = scrip_master.load_symbol_maps(client, symbols)
        db_path = os.path.join(config.RECORDINGS_DIR, f"ticks_{_now_ist():%Y-%m-%d}.db")
        writer = db.TickDBWriter(db_path, flush_size=config.DB_FLUSH_TICKS, flush_sec=config.DB_FLUSH_SEC)
        feed = LiveFeed(client, token_to_info, tick_queue)
        notifier = Notifier(alert_queue, core_db_path=config.CORE_DB_PATH, enable_telegram=True)
    else:
        if not replay_db:
            files = sorted(f for f in glob.glob(os.path.join(config.RECORDINGS_DIR, "ticks_*.db")) if "sample" not in f)
            replay_db = files[-1] if files else config.REPLAY_DB_PATH
        m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(replay_db))
        as_of = m.group(0) if m else None
        eod_map = eod_loader.load_eod_context(symbols, as_of_date=as_of)
        symbol_to_tokens = _infer_replay_fno(replay_db)
        start_ts = _hhmm_to_ts(as_of, start_hhmm) if as_of else None
        end_ts = _hhmm_to_ts(as_of, end_hhmm) if as_of else None
        sub_syms = sorted(set(sym_filter) | {"NIFTY 50"}) if sym_filter else None
        spd = config.REPLAY_SPEED if speed is None else speed
        print(f"[REPLAY] DB={replay_db} | Date={as_of} | Speed={spd}x | Symbols={len(sub_syms) if sub_syms else 'ALL'}")
        feed = ReplayFeed(replay_db, tick_queue, speed=spd, start_ts=start_ts, end_ts=end_ts, symbols=sub_syms)
        notifier = Notifier(alert_queue, core_db_path=None, enable_telegram=False)

    c_eng = CandleEngine(eod_map)
    p_eng = PressureEngine(symbol_to_tokens)
    detector = PatternDetector(eod_map)
    sniper = SniperFilter(eod_map)

    nifty = {"ltp": 0.0, "day_chg_pct": 0.0, "chg_15m_pct": 0.0, "trend_15m": "SIDEWAYS", "ready": False}
    latest = {}
    stop = {"flag": False}
    start_wall = time.monotonic()
    last_pulse_slot = -1
    ticks_since_pulse = 0
    total_ticks = 0
    disconnected_at = None
    warned_disconnect = False

    notifier.start()
    try:
        feed.start()
        signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
        signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))  # VPS kill / reboot: flush buffered ticks
        if is_live:
            notifier.send_system_msg(f"🟢 Nifty 200 Sniper Scanner ONLINE ({len(token_to_info)} tokens).")

        while not stop["flag"]:
            if is_live and _now_ist().strftime("%H:%M") >= shutdown_hhmm:
                break
            try:
                ev = tick_queue.get(timeout=1.0)
            except queue.Empty:
                if writer and (time.monotonic() - writer.last_flush) >= config.DB_FLUSH_SEC:
                    writer.flush()
                if is_live and disconnected_at and not warned_disconnect and (time.time() - disconnected_at) >= DISCONNECT_WARN_SEC:
                    warned_disconnect = True
                    notifier.send_system_msg("⚠️ CRITICAL: Kotak feed disconnected for >60s. Auto-reconnect active.")
                if not is_live and not feed._thread.is_alive() and tick_queue.empty():
                    break
                continue

            ev_type = ev["type"]
            if ev_type == "DISCONNECT":
                sniper.on_disconnect()
                disconnected_at = ev["ts"]
                warned_disconnect = False
                print(f"[FEED] DISCONNECT at {dt.datetime.fromtimestamp(ev['ts'], config.IST):%H:%M:%S}")
                continue

            if ev_type == "RECONNECT":
                gap = float(ev.get("gap_sec", 0.0))
                c_eng.on_tick(ev)
                p_eng.on_reconnect(ev["ts"], gap)
                sniper.on_disconnect()
                disconnected_at = None
                print(f"[FEED] RECONNECT gap={gap:.1f}s — 5m/15m clean warmup enforced")
                if is_live and gap >= DISCONNECT_WARN_SEC:
                    notifier.send_system_msg(f"🔄 Feed reconnected after {gap:.0f}s gap. Re-anchoring 5m/15m buffers.")
                continue

            # Normal TICK event
            total_ticks += 1
            ticks_since_pulse += 1
            if writer:
                writer.add(ev)
            if ev["segment"] == "FUT":
                p_eng.on_fut_tick(ev)
                continue

            snap = c_eng.on_tick(ev)
            if snap is None:
                continue
            rep = p_eng.update(snap)
            sym = snap["symbol"]
            latest[sym] = (snap, rep)

            if sym == "NIFTY 50":
                _update_nifty(snap, nifty)
            else:
                cand = detector.detect(snap, rep)
                alert = sniper.evaluate(cand, snap, rep, nifty, snap["ts"])
                if alert:
                    alert_queue.put(alert)

            # Tick-Clock 15-minute Market Pulse (works identically in LIVE & REPLAY)
            ev_ts = snap["ts"]
            slot_15m = int(ev_ts) // PULSE_SEC
            if last_pulse_slot == -1:
                last_pulse_slot = slot_15m
            elif slot_15m > last_pulse_slot:
                t_ist = dt.datetime.fromtimestamp(ev_ts, config.IST)
                if (t_ist.hour * 100 + t_ist.minute) >= 930:
                    _print_pulse(ev_ts, mode, nifty, latest, sniper.get_stats(), ticks_since_pulse, tick_queue.qsize(), start_wall)
                last_pulse_slot = slot_15m
                ticks_since_pulse = 0
    finally:
        print("\n[MAIN] Shutting down gracefully...")
        feed.stop()
        if writer:
            while True:
                try:
                    writer.add(tick_queue.get_nowait())
                except queue.Empty:
                    break
            writer.close()
        st = sniper.get_stats()
        summary = f"🛑 Scanner stopped ({mode}) | Ticks: {total_ticks:,} | A+ Alerts: {st['alerts_sent']}/{st['quota_max']}"
        if is_live:
            notifier.send_system_msg(summary)
        else:
            print(summary)
            print(f"20s Aborts: {st['aborts']} | Rejects: {st['rejects']}")
        notifier.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Nifty 200 Real-Time Sniper Scanner")
    p.add_argument("--mode", choices=("LIVE", "REPLAY"), default=config.MODE)
    p.add_argument("--db", dest="replay_db", default=None)
    p.add_argument("--speed", type=float, default=None, help="Replay speed (0 = max speed)")
    p.add_argument("--start", dest="start_hhmm", default=None, help="Replay start HH:MM IST")
    p.add_argument("--end", dest="end_hhmm", default=None, help="Replay end HH:MM IST")
    p.add_argument("--symbols", default=None, help="Comma-separated symbols for replay")
    args = p.parse_args()
    syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()] if args.symbols else None
    run(args.mode, args.replay_db, args.speed, args.start_hhmm, args.end_hhmm, syms)

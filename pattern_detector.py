def _clamp(val, lo=0.0, hi=100.0):
    return lo if val < lo else (hi if val > hi else val)


def _scale(val, lo, hi, pts):
    if hi <= lo:
        return 0.0
    return _clamp((val - lo) / (hi - lo), 0.0, 1.0) * pts


class PatternDetector:
    def __init__(self, eod_map=None):
        self.eod_map = eod_map or {}

    def _pack(self, snap, direction, ptype, stop_level, strength, zone="NONE"):
        sym = snap["symbol"]
        eod = self.eod_map.get(sym) or {}
        return {
            "symbol": sym,
            "ts": snap["ts"],
            "direction": direction,
            "pattern_type": ptype,
            "trigger_price": snap["ltp"],
            "structural_stop_level": round(stop_level, 2),
            "absorption_zone": zone,
            "pattern_strength": round(_clamp(strength, 0.0, 100.0), 1),
            "eod_tag": eod.get("eod_tag", "EOD_NEUTRAL"),
            "eod_deliv_ratio": float(eod.get("deliv_qty_ratio", 1.0)),
        }

    def _detect_explosive(self, snap, p):
        c1, c5, c15 = snap["c1m"], snap["c5m"], snap["c15m"]
        ltp, atp, atr = snap["ltp"], snap["atp"], snap["atr"]
        rvol = snap["rvol_5m"]
        if rvol < 2.5 or c5["o"] <= 0 or atp <= 0:
            return None

        move5 = c5["c"] - c5["o"]
        body5_pct = (abs(move5) / c5["o"]) * 100.0
        body1_pct = (abs(c1["c"] - c1["o"]) / c1["o"]) * 100.0 if (c1["ready"] and c1["o"] > 0) else 0.0
        if abs(move5) < 1.2 * atr:
            return None

        cvd_dir = p["proxy_cvd_slope_15m"] if snap["is_15m_clean"] else p["proxy_cvd_slope_5m"]
        dh, dl = snap["day_high"], snap["day_low"]

        # Bullish Explosive Breakout
        burst_up = (body5_pct >= 0.60) or (body1_pct >= 0.35 and c1["c"] > c1["o"])
        if move5 > 0 and burst_up and p["clv_5m"] >= 0.75 and ltp > atp and cvd_dir == "UP":
            if snap["is_15m_clean"] and p["proxy_cvd_slope_5m"] == "DOWN":
                return None
            brk_15m = snap["is_15m_clean"] and c15["h"] > 0 and ltp >= c15["h"] * 0.9995
            brk_day = dh > 0 and ltp >= dh * 0.9995
            if brk_15m or brk_day:
                stop_lvl = c5["l"] if (ltp - c5["l"]) <= 1.5 * atr else max(atp, (c5["o"] + ltp) * 0.5)  # tall candle: mid/ATP
                strength = (
                    _scale(rvol, 2.5, 5.0, 40.0)
                    + _scale(p["clv_5m"], 0.75, 1.0, 35.0)
                    + _scale(move5 / atr, 1.2, 2.5, 25.0)
                )
                return self._pack(snap, "BUY", "EXPLOSIVE", stop_lvl, strength)

        # Bearish Explosive Breakdown
        burst_dn = (body5_pct >= 0.60) or (body1_pct >= 0.35 and c1["c"] < c1["o"])
        if move5 < 0 and burst_dn and p["clv_5m"] <= 0.25 and ltp < atp and cvd_dir == "DOWN":
            if snap["is_15m_clean"] and p["proxy_cvd_slope_5m"] == "UP":
                return None
            brk_15m = snap["is_15m_clean"] and c15["l"] > 0 and ltp <= c15["l"] * 1.0005
            brk_day = dl > 0 and ltp <= dl * 1.0005
            if brk_15m or brk_day:
                stop_lvl = c5["h"] if (c5["h"] - ltp) <= 1.5 * atr else min(atp, (c5["o"] + ltp) * 0.5)
                strength = (
                    _scale(rvol, 2.5, 5.0, 40.0)
                    + _scale(1.0 - p["clv_5m"], 0.75, 1.0, 35.0)
                    + _scale(abs(move5) / atr, 1.2, 2.5, 25.0)
                )
                return self._pack(snap, "SELL", "EXPLOSIVE", stop_lvl, strength)

        return None

    def _absorption_zone(self, extreme, direction, snap, eod):
        tol = 0.35 * snap["atr"]
        if snap["atp"] > 0 and abs(extreme - snap["atp"]) <= tol:
            return "ATP"
        day_lvl = snap["day_low"] if direction == "BUY" else snap["day_high"]
        if day_lvl > 0 and abs(extreme - day_lvl) <= tol:
            return "DAY_EXTREME"
        prev_ext = float(eod.get("prev_low" if direction == "BUY" else "prev_high") or 0.0)
        prev_cls = float(eod.get("prev_close") or snap.get("prev_close") or 0.0)
        for lvl in (prev_ext, prev_cls):
            if lvl > 0 and abs(extreme - lvl) <= tol:
                return "PREV_DAY"
        return "NONE"

    def _detect_absorption(self, snap, p):
        c1, c5 = snap["c1m"], snap["c5m"]
        ltp, atr, rvol = snap["ltp"], snap["atr"], snap["rvol_5m"]
        rng5 = c5["h"] - c5["l"]
        if rvol < 2.5 or not c1["ready"] or rng5 < max(0.10, ltp * 0.0025):
            return None
        if rng5 < ltp * 0.0040 and rng5 < 0.8 * atr:
            return None

        eod = self.eod_map.get(snap["symbol"]) or {}

        # Bullish Iceberg Absorption (65%+ lower wick at institutional zone + 1m turn)
        low_wick = (min(c5["o"], c5["c"]) - c5["l"]) / rng5
        if low_wick >= 0.65 and p["clv_5m"] >= 0.65 and p["clv_1m"] >= 0.65 and c1["c"] >= c1["o"]:
            zone = self._absorption_zone(c5["l"], "BUY", snap, eod)
            if zone != "NONE":
                div_bonus = 15.0 if p["cvd_divergence"] == "BULLISH_DIV" else 0.0
                strength = (
                    _scale(low_wick, 0.65, 0.90, 35.0)
                    + _scale(rvol, 2.5, 5.0, 30.0)
                    + _scale(p["clv_5m"], 0.65, 1.0, 10.0)
                    + _scale(p["clv_1m"], 0.65, 1.0, 10.0)
                    + div_bonus
                )
                return self._pack(snap, "BUY", "ABSORPTION", c5["l"], strength, zone=zone)

        # Bearish Iceberg Absorption (65%+ upper wick at institutional zone + 1m turn)
        up_wick = (c5["h"] - max(c5["o"], c5["c"])) / rng5
        if up_wick >= 0.65 and p["clv_5m"] <= 0.35 and p["clv_1m"] <= 0.35 and c1["c"] <= c1["o"]:
            zone = self._absorption_zone(c5["h"], "SELL", snap, eod)
            if zone != "NONE":
                div_bonus = 15.0 if p["cvd_divergence"] == "BEARISH_DIV" else 0.0
                strength = (
                    _scale(up_wick, 0.65, 0.90, 35.0)
                    + _scale(rvol, 2.5, 5.0, 30.0)
                    + _scale(1.0 - p["clv_5m"], 0.65, 1.0, 10.0)
                    + _scale(1.0 - p["clv_1m"], 0.65, 1.0, 10.0)
                    + div_bonus
                )
                return self._pack(snap, "SELL", "ABSORPTION", c5["h"], strength, zone=zone)

        return None

    def _detect_stealth(self, snap, p):
        if not snap["is_15m_clean"]:
            return None
        s1, s2, s3, c15 = snap["seg1"], snap["seg2"], snap["seg3"], snap["c15m"]
        ltp, atp, atr = snap["ltp"], snap["atp"], snap["atr"]
        if atp <= 0 or c15["o"] <= 0 or s1["o"] <= 0 or s1["c"] <= 0 or s2["c"] <= 0 or s3["o"] <= 0:
            return None

        avg_rvol = (s1["rvol"] + s2["rvol"] + s3["rvol"]) / 3.0
        if avg_rvol < 1.3 or s3["rvol"] < 1.1:
            return None

        # No-Spike Guard: no single 5m leg exceeds 0.60% (uses prior segment close to avoid unanchored open gap)
        leg1_pct = (abs(s1["c"] - s1["o"]) / s1["o"]) * 100.0
        leg2_pct = (abs(s2["c"] - s1["c"]) / s1["c"]) * 100.0
        leg3_pct = max(abs(s3["c"] - s2["c"]) / s2["c"], abs(s3["c"] - s3["o"]) / s3["o"]) * 100.0
        if max(leg1_pct, leg2_pct, leg3_pct) > 0.60:
            return None

        move15 = ltp - c15["o"]
        move15_pct = (abs(move15) / c15["o"]) * 100.0
        if move15_pct < 0.75 or abs(move15) < 1.5 * atr:
            return None

        atp_up = (p["atp_slope_5m_pct"] >= 0.0) and (p["atp_slope_15m_pct"] >= 0.0)
        atp_dn = (p["atp_slope_5m_pct"] <= 0.0) and (p["atp_slope_15m_pct"] <= 0.0)
        # ATP itself moves during a trend: judge the 15m extreme against ATP as it was, the latest leg against ATP now
        a15 = snap.get("atp_15m_ago") or atp
        atp_floor = min(atp, a15)
        atp_ceil = max(atp, a15)

        # Stealth Uptrend (strict 3-segment staircase)
        if (
            move15 > 0
            and s3["h"] > s2["h"] > s1["h"]
            and s3["l"] >= s2["l"] >= s1["l"]
            and s3["c"] > s2["c"] > s1["c"]
            and ltp > atp
            and c15["l"] >= (atp_floor - 0.15 * atr)
            and s3["l"] >= (atp - 0.15 * atr)
            and atp_up
            and p["rvwap_15m_dir"] == "UP"
            and p["clv_15m"] >= 0.70
            and p["clv_5m"] >= 0.60
            and p["proxy_cvd_slope_15m"] == "UP"
        ):
            accel = 10.0 if s3["rvol"] >= s2["rvol"] else 0.0
            strength = (
                _scale(p["clv_15m"], 0.70, 1.0, 35.0)
                + _scale(avg_rvol, 1.3, 2.8, 30.0)
                + _scale(move15 / atr, 1.5, 3.0, 25.0)
                + accel
            )
            return self._pack(snap, "BUY", "STEALTH_TREND", s3["l"], strength)

        # Stealth Downtrend (strict 3-segment inverse staircase)
        if (
            move15 < 0
            and s3["h"] <= s2["h"] <= s1["h"]
            and s3["l"] < s2["l"] < s1["l"]
            and s3["c"] < s2["c"] < s1["c"]
            and ltp < atp
            and c15["h"] <= (atp_ceil + 0.15 * atr)
            and s3["h"] <= (atp + 0.15 * atr)
            and atp_dn
            and p["rvwap_15m_dir"] == "DOWN"
            and p["clv_15m"] <= 0.30
            and p["clv_5m"] <= 0.40
            and p["proxy_cvd_slope_15m"] == "DOWN"
        ):
            accel = 10.0 if s3["rvol"] >= s2["rvol"] else 0.0
            strength = (
                _scale(1.0 - p["clv_15m"], 0.70, 1.0, 35.0)
                + _scale(avg_rvol, 1.3, 2.8, 30.0)
                + _scale(abs(move15) / atr, 1.5, 3.0, 25.0)
                + accel
            )
            return self._pack(snap, "SELL", "STEALTH_TREND", s3["h"], strength)

        return None

    def detect(self, candle_snap, pressure):
        if not candle_snap or not pressure:
            return None
        if candle_snap["symbol"] == "NIFTY 50":
            return None
        if not candle_snap["is_5m_clean"] or candle_snap["ltp"] <= 0 or candle_snap["atr"] <= 0:
            return None

        # Priority conflict resolution: EXPLOSIVE > ABSORPTION > STEALTH_TREND
        return (
            self._detect_explosive(candle_snap, pressure)
            or self._detect_absorption(candle_snap, pressure)
            or self._detect_stealth(candle_snap, pressure)
        )


if __name__ == "__main__":
    import datetime as dt
    import glob
    import os
    import re
    import sys
    import config
    import db
    import eod_loader
    import scrip_master
    from candle_engine import CandleEngine
    from pressure_engine import PressureEngine

    if len(sys.argv) > 1:
        db_path = sys.argv[1]
    else:
        files = sorted(f for f in glob.glob(os.path.join(config.RECORDINGS_DIR, "ticks_*.db")) if "sample" not in f)
        db_path = files[-1] if files else config.REPLAY_DB_PATH

    arg_sym = sys.argv[2] if len(sys.argv) > 2 else "ALL"
    m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(db_path))
    as_of = m.group(0) if m else None

    if arg_sym.upper() == "ALL":
        syms = scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
        filter_syms = None
    else:
        syms = [arg_sym.upper()]
        filter_syms = syms

    eod_map = eod_loader.load_eod_context(syms, as_of_date=as_of)
    c_eng = CandleEngine(eod_map)
    p_eng = PressureEngine()
    det = PatternDetector(eod_map)

    last_log = {}
    counts = {"EXPLOSIVE": 0, "ABSORPTION": 0, "STEALTH_TREND": 0}
    prev_ts = None

    for ev in db.iter_ticks(db_path, symbols=filter_syms):
        if filter_syms is None and prev_ts is not None:
            gap = ev["ts"] - prev_ts
            if gap > config.ZOMBIE_TIMEOUT_SEC:
                c_eng.on_reconnect(ev["ts"], gap)
                p_eng.on_reconnect(ev["ts"], gap)
        prev_ts = ev["ts"]

        if ev["segment"] == "FUT":
            p_eng.on_fut_tick(ev)
            continue
        snap = c_eng.on_tick(ev)
        if not snap:
            continue
        rep = p_eng.update(snap)
        cand = det.detect(snap, rep)
        if cand:
            key = (cand["symbol"], cand["pattern_type"], cand["direction"])
            if cand["ts"] - last_log.get(key, 0.0) >= 60.0:  # print once per minute per unique setup
                last_log[key] = cand["ts"]
                counts[cand["pattern_type"]] += 1
                t_str = dt.datetime.fromtimestamp(cand["ts"], config.IST).strftime("%H:%M:%S")
                print(
                    f"[{t_str}] {cand['symbol']:10} {cand['direction']:4} {cand['pattern_type']:13} "
                    f"LTP={cand['trigger_price']:.2f} Stop={cand['structural_stop_level']:.2f} "
                    f"Str={cand['pattern_strength']:4.1f} Zone={cand['absorption_zone']} "
                    f"RVOL={snap['rvol_5m']:.1f}x CLV5={rep['clv_5m']:.2f} EOD={cand['eod_tag']}"
                )

    print(f"\nDone ({db_path}) | Unique Setup Bursts: {counts}")

import datetime as dt

import config

SIGNAL_START = getattr(config, "SIGNAL_START", "09:25")
SIGNAL_END = getattr(config, "SIGNAL_END", "15:10")
BASE_MIN_SCORE = getattr(config, "BASE_MIN_SCORE", 85.0)
TIGHT_MIN_SCORE = getattr(config, "TIGHT_MIN_SCORE", 90.0)
TIGHTEN_AFTER = getattr(config, "TIGHTEN_AFTER_ALERTS", 3)
DAILY_MAX_ALERTS = getattr(config, "DAILY_MAX_ALERTS", 5)
HOLD_CONFIRM_SEC = getattr(config, "HOLD_CONFIRM_SEC", 20.0)
HYSTERESIS_PTS = getattr(config, "HYSTERESIS_PTS", 2.0)
COOLDOWN_SAME_SEC = getattr(config, "COOLDOWN_SAME_MIN", 90) * 60.0
COOLDOWN_OPP_SEC = getattr(config, "COOLDOWN_OPP_MIN", 30) * 60.0
MAX_SPREAD_PCT = getattr(config, "MAX_SPREAD_PCT", 0.12)
MIN_RISK_PCT = getattr(config, "MIN_RISK_PCT", 0.35)
MAX_RISK_PCT = getattr(config, "MAX_RISK_PCT", 1.25)
MAX_ATP_EXT_ATR = getattr(config, "MAX_ATP_EXT_ATR", 2.2)
RUNAWAY_ATP_ATR = 2.4
MAX_DAY_CHG_PCT = getattr(config, "MAX_DAY_CHG_PCT", 3.5)
BURST_WINDOW_SEC = 300.0
BURST_MAX_ALERTS = 2
MAX_PENDING_SLOTS = 3
ABORT_COOLDOWN_SEC = 60.0  # a setup aborted in the 20s hold cannot re-enter for 60s (whipsaw)


def _hhmm_int(s):
    h, m = map(int, s.split(":"))
    return h * 100 + m


START_HHMM = _hhmm_int(SIGNAL_START)
END_HHMM = _hhmm_int(SIGNAL_END)


def _round_tick(price):
    return round(round(price * 20.0) / 20.0, 2)  # NSE ₹0.05 tick size


def _nifty_changes(nifty_state):
    if not nifty_state:
        return 0.0, 0.0
    if "chg_15m_pct" in nifty_state:
        return float(nifty_state["chg_15m_pct"]), float(nifty_state.get("day_chg_pct", 0.0))
    c15, c5 = nifty_state.get("c15m"), nifty_state.get("c5m")
    bar = c15 if (c15 and c15.get("ready") and c15["o"] > 0) else c5
    chg_15m = ((bar["c"] - bar["o"]) / bar["o"]) * 100.0 if (bar and bar["o"] > 0) else 0.0
    return chg_15m, float(nifty_state.get("day_chg_pct", 0.0))


def _stock_15m_chg(snap):
    c15, c5 = snap["c15m"], snap["c5m"]
    bar = c15 if (c15["ready"] and c15["o"] > 0) else c5
    return ((bar["c"] - bar["o"]) / bar["o"]) * 100.0 if bar["o"] > 0 else 0.0


LIVE_MAX_FNO = 90.0   # pillars 1-5 with futures (OI/basis)
LIVE_MAX_CASH = 70.0  # pillars 1-5 without pillar 3


def _final_score(p1, p2, p3, p4, p5, p6, data_mode):
    # live pillars are scaled to 100; the EOD delivery tag is a bonus on top, so EOD_NEUTRAL stocks can still reach 85+
    live_max = LIVE_MAX_CASH if data_mode == "CASH_ONLY" else LIVE_MAX_FNO
    live = (p1 + p2 + p3 + p4 + p5) * 100.0 / live_max
    breakdown = {
        "clv_rvol": round(p1, 1), "atp": round(p2, 1), "oi_basis": round(p3, 1),
        "cvd": round(p4, 1), "rs_pattern": round(p5, 1), "eod": round(p6, 1), "live_scaled": round(live, 1),
    }
    return round(min(100.0, live + p6), 1), breakdown


def _avg_stealth_rvol(snap):
    return (snap["seg1"]["rvol"] + snap["seg2"]["rvol"] + snap["seg3"]["rvol"]) / 3.0


class SniperFilter:
    def __init__(self, eod_map=None, audit_rejects=False):
        self.eod_map = eod_map or {}
        self.audit_rejects = audit_rejects
        self._pending = {}       # symbol -> pending state dict (20s hold)
        self._cooldowns = {}     # symbol -> (last_alert_ts, direction)
        self._recent_5m = []     # alert timestamps inside rolling 5m burst window
        self._alerts_sent = 0
        self._aborts = 0
        self._rejects = {}       # reason -> count (for calibration audit)
        self._abort_cd = {}      # symbol -> ts until which a new pending entry is blocked

    def _reject(self, reason):
        self._rejects[reason] = self._rejects.get(reason, 0) + 1
        return None

    def _active_min_score(self):
        return TIGHT_MIN_SCORE if self._alerts_sent >= TIGHTEN_AFTER else BASE_MIN_SCORE

    def on_disconnect(self):
        if self._pending:
            self._aborts += len(self._pending)
            self._pending.clear()

    def get_stats(self):
        return {
            "alerts_sent": self._alerts_sent,
            "quota_max": DAILY_MAX_ALERTS,
            "pending_count": len(self._pending),
            "aborts": self._aborts,
            "rejects": dict(self._rejects),
        }

    def _in_cooldown(self, sym, direction, ts):
        rec = self._cooldowns.get(sym)
        if not rec:
            return False
        last_ts, last_dir = rec
        limit = COOLDOWN_SAME_SEC if direction == last_dir else COOLDOWN_OPP_SEC
        return (ts - last_ts) < limit

    def _check_time_and_spread(self, snap, ts):
        t_ist = dt.datetime.fromtimestamp(ts, config.IST)
        hhmm = t_ist.hour * 100 + t_ist.minute
        if hhmm < START_HHMM or hhmm >= END_HHMM:
            return "G1_TIME"
        bid, ask, ltp = snap["best_bid"], snap["best_ask"], snap["ltp"]
        if bid <= 0 or ask <= 0 or ask < bid or ltp <= 0:
            return "G2_ZERO_BOOK"
        if ((ask - bid) / ltp) * 100.0 > MAX_SPREAD_PCT:
            return "G2_SPREAD"
        return None

    def _check_hard_guards(self, cand, snap, p, nifty_state, ts):
        err = self._check_time_and_spread(snap, ts)
        if err:
            return err

        d = cand["direction"]
        ptype = cand["pattern_type"]
        ltp, atp = snap["ltp"], snap["atp"]
        gap_atr = p["atp_gap_atr"]
        day_chg = snap["day_chg_pct"]

        # Guard 3: Anti-Trap / Overextension
        if d == "BUY" and (gap_atr > MAX_ATP_EXT_ATR or day_chg > MAX_DAY_CHG_PCT):
            return "G3_OVEREXTENDED"
        if d == "SELL" and (gap_atr < -MAX_ATP_EXT_ATR or day_chg < -MAX_DAY_CHG_PCT):
            return "G3_OVEREXTENDED"

        # Guard 4: Nifty 50 & Relative Strength
        n_15m, _ = _nifty_changes(nifty_state)
        rs_15m = _stock_15m_chg(snap) - n_15m
        if d == "BUY" and n_15m < -0.20 and rs_15m < 0.80:
            return "G4_NIFTY_WEAK"
        if d == "SELL" and n_15m > 0.20 and rs_15m > -0.80:
            return "G4_NIFTY_STRONG"

        # Guard 5: Pattern-Aware Pressure, ATP & OI Veto
        is_buy = (d == "BUY")
        clv5 = p["clv_5m"] if is_buy else (1.0 - p["clv_5m"])
        clv15 = p["clv_15m"] if is_buy else (1.0 - p["clv_15m"])
        clv1 = p["clv_1m"] if is_buy else (1.0 - p["clv_1m"])
        atp_side_ok = (ltp > atp) if is_buy else (ltp < atp)
        atp_slope_ok = (p["atp_slope_5m_pct"] > 0.0) if is_buy else (p["atp_slope_5m_pct"] < 0.0)  # flat ATP is not support
        opp_rvwap = "DOWN" if is_buy else "UP"
        rvwap_not_against = p["rvwap_15m_dir"] != opp_rvwap
        rvwap_ok = (p["rvwap_15m_dir"] == ("UP" if is_buy else "DOWN"))
        want_cvd = "UP" if is_buy else "DOWN"
        want_div = "BULLISH_DIV" if is_buy else "BEARISH_DIV"
        oi_reg = p["oi_regime"]
        bad_oi = ("SHORT_COVERING", "SHORT_BUILDUP") if is_buy else ("LONG_UNWINDING", "LONG_BUILDUP")

        if ptype == "EXPLOSIVE":
            if clv5 < 0.75:
                return "G5_CLV_EXPLOSIVE"
            if not (atp_side_ok and (atp_slope_ok or rvwap_ok) and rvwap_not_against):
                return "G5_ATP_EXPLOSIVE"
            if p["data_mode"] == "FULL_FNO" and oi_reg in bad_oi:
                return f"G5_OI_{oi_reg}"

        elif ptype == "STEALTH_TREND":
            if clv15 < 0.70 or clv5 < 0.60:
                return "G5_CLV_STEALTH"
            if not (atp_side_ok and (atp_slope_ok or rvwap_ok) and rvwap_not_against):
                return "G5_ATP_STEALTH"
            if p["data_mode"] == "FULL_FNO" and oi_reg in bad_oi:
                return f"G5_OI_{oi_reg}"

        elif ptype == "ABSORPTION":
            if clv5 < 0.65 or clv1 < 0.65:
                return "G5_CLV_ABSORPTION"
            if cand["absorption_zone"] == "ATP":
                if (ltp < atp) if is_buy else (ltp > atp):
                    return "G5_ABSORB_ATP_RECLAIM"
            else:
                mid5 = (snap["c5m"]["h"] + snap["c5m"]["l"]) * 0.5
                if (ltp < mid5) if is_buy else (ltp > mid5):
                    return "G5_ABSORB_MIDPOINT"
                if p["proxy_cvd_slope_5m"] != want_cvd and p["cvd_divergence"] != want_div and clv1 < 0.70:
                    return "G5_ABSORB_TURN"
            # No hard OI veto on lagged 15m OI for Absorption; scored in pillar #3

        # Extra strictness in CASH_ONLY mode (no Futures OI confirmation)
        if p["data_mode"] == "CASH_ONLY":
            if ptype == "STEALTH_TREND":
                if _avg_stealth_rvol(snap) < 1.6:
                    return "G5_CASH_RVOL_STEALTH"
            elif snap["rvol_5m"] < 2.8:
                return "G5_CASH_RVOL"
            # absorption is a reversal: its 15m CVD still shows the prior move, so judge the 5m turn
            cvd_active = p["proxy_cvd_slope_5m"] if (ptype == "ABSORPTION" or not snap["is_15m_clean"]) else p["proxy_cvd_slope_15m"]
            if cvd_active != want_cvd and not (ptype == "ABSORPTION" and p["cvd_divergence"] == want_div):
                return "G5_CASH_CVD"

        return None

    def _compute_score(self, cand, snap, p, nifty_state):
        d = cand["direction"]
        is_buy = (d == "BUY")
        ptype = cand["pattern_type"]

        if ptype == "ABSORPTION":
            # Reversal-aware 100-pt scoring (doesn't penalize lagging 15m trend metrics at a turning point)
            dir_clv5 = p["clv_5m"] if is_buy else (1.0 - p["clv_5m"])
            dir_clv1 = p["clv_1m"] if is_buy else (1.0 - p["clv_1m"])
            clv_pts = (8.0 if dir_clv5 >= 0.80 else (6.0 if dir_clv5 >= 0.72 else 4.0)) + (
                4.0 if dir_clv1 >= 0.80 else (2.5 if dir_clv1 >= 0.65 else 0.0)
            )
            rv = snap["rvol_5m"]
            rvol_pts = 13.0 if rv >= 3.5 else (11.0 if rv >= 2.8 else 9.0)
            p1 = clv_pts + rvol_pts  # max 25

            dir_gap = p["atp_gap_atr"] if is_buy else -p["atp_gap_atr"]
            if cand["absorption_zone"] == "ATP":
                reclaim_ok = p["atp_reclaim"] == ("BULLISH" if is_buy else "BEARISH")
                p2 = 16.0 + (4.0 if reclaim_ok else 0.0)
            else:
                # Day Extreme / Prev Day reversal: reward clean recovery into the upper part of the 5m range
                p2 = (14.0 if dir_gap >= -1.8 else 10.0) + (6.0 if dir_clv5 >= 0.72 else 3.0)  # max 20

            p3 = 0.0
            if p["data_mode"] == "FULL_FNO":
                want_reg = "LONG_BUILDUP" if is_buy else "SHORT_BUILDUP"
                squeeze_reg = "SHORT_COVERING" if is_buy else "LONG_UNWINDING"
                # at a reversal 15m OI lags (still shows the prior move) while basis leads: 10 + 10
                oi_pts = (
                    10.0 if p["oi_regime"] == want_reg
                    else (9.0 if p["oi_regime"] in ("NEUTRAL", squeeze_reg) else 4.0)
                )
                b_pts = 0.0
                if p["basis_status"] == "OK" and p["basis_change_15m_pct"] is not None:
                    db = p["basis_change_15m_pct"] if is_buy else -p["basis_change_15m_pct"]
                    b_pts = 10.0 if db >= 0.05 else (7.0 if db >= 0.03 else (4.0 if db >= 0.01 else 0.0))
                p3 = oi_pts + b_pts  # max 20

            want_cvd = "UP" if is_buy else "DOWN"
            want_div = "BULLISH_DIV" if is_buy else "BEARISH_DIV"
            dir_streak = p["cvd_streak_1m"] if is_buy else -p["cvd_streak_1m"]
            turn_pts = 7.0 if p["proxy_cvd_slope_5m"] == want_cvd else (3.0 if dir_streak >= 1 else 0.0)
            div_pts = 8.0 if p["cvd_divergence"] == want_div else (4.0 if dir_streak >= 2 else 0.0)
            p4 = turn_pts + div_pts  # max 15

            n_15m, _ = _nifty_changes(nifty_state)
            n_ok = (n_15m >= -0.15) if is_buy else (n_15m <= 0.15)
            pstr = cand["pattern_strength"]
            p5 = (7.0 if pstr >= 80.0 else (5.0 if pstr >= 65.0 else 3.0)) + (3.0 if n_ok else 0.0)  # max 10

            want_eod = "EOD_ACCUMULATION" if is_buy else "EOD_DISTRIBUTION"
            p6 = 10.0 if cand["eod_tag"] == want_eod else 0.0

            return _final_score(p1, p2, p3, p4, p5, p6, p["data_mode"])

        # Pillar 1: CLV Pressure (12) + RVOL (13) = 25
        raw_clv = p["clv_15m"] if ptype == "STEALTH_TREND" else p["clv_5m"]
        dir_clv = raw_clv if is_buy else (1.0 - raw_clv)
        clv_pts = 12.0 if dir_clv >= 0.85 else (9.0 if dir_clv >= 0.75 else (6.0 if dir_clv >= 0.65 else 0.0))

        if ptype == "STEALTH_TREND":
            rv = _avg_stealth_rvol(snap)
            rvol_pts = 13.0 if rv >= 2.5 else (10.0 if rv >= 1.8 else (8.0 if rv >= 1.3 else 4.0))
        else:
            rv = snap["rvol_5m"]
            rvol_pts = 13.0 if rv >= 3.5 else (11.0 if rv >= 2.8 else (10.0 if rv >= 2.5 else 5.0))
        p1 = clv_pts + rvol_pts

        # Pillar 2: Exchange ATP Location (10) + Slope & Reclaim (10) = 20
        dir_gap = p["atp_gap_atr"] if is_buy else -p["atp_gap_atr"]
        if 0.2 <= dir_gap <= 1.2:
            loc_pts = 10.0
        elif (0.0 <= dir_gap < 0.2) or (1.2 < dir_gap <= 1.8):
            loc_pts = 6.0
        elif 1.8 < dir_gap <= 2.2:
            loc_pts = 3.0
        else:
            loc_pts = 0.0

        atp_ok = (
            (p["atp_slope_5m_pct"] > 0.0 or p["atp_slope_15m_pct"] > 0.0) if is_buy
            else (p["atp_slope_5m_pct"] < 0.0 or p["atp_slope_15m_pct"] < 0.0)
        )
        rv_ok = (p["rvwap_15m_dir"] == ("UP" if is_buy else "DOWN"))
        slope_pts = 8.0 if (atp_ok and rv_ok) else (4.0 if (atp_ok or rv_ok) else 0.0)
        reclaim_pts = 2.0 if p["atp_reclaim"] == ("BULLISH" if is_buy else "BEARISH") else 0.0
        p2 = loc_pts + min(10.0, slope_pts + reclaim_pts)

        # Pillar 3: Futures 15m OI (12) + Intraday Basis (8) = 20 (FULL_FNO only)
        p3 = 0.0
        if p["data_mode"] == "FULL_FNO":
            want_reg = "LONG_BUILDUP" if is_buy else "SHORT_BUILDUP"
            oi15 = p["oi_change_15m_pct"]
            if p["oi_regime"] == want_reg:
                oi_pts = 12.0 if (oi15 is not None and oi15 >= 1.0) else (8.0 if (oi15 is not None and oi15 >= 0.40) else 6.0)
            elif p["oi_regime"] == "NEUTRAL":
                oi_pts = 3.0
            else:
                oi_pts = 0.0

            b_pts = 0.0
            if p["basis_status"] == "OK" and p["basis_change_15m_pct"] is not None:
                db = p["basis_change_15m_pct"] if is_buy else -p["basis_change_15m_pct"]
                b_pts = 8.0 if db >= 0.08 else (5.0 if db >= 0.04 else (2.0 if db >= 0.01 else 0.0))
            p3 = oi_pts + b_pts

        # Pillar 4: Proxy-CVD Slope/Ratio (10) + Divergence/Streak (5) = 15
        want_cvd = "UP" if is_buy else "DOWN"
        cvd_active = p["proxy_cvd_slope_15m"] if snap["is_15m_clean"] else p["proxy_cvd_slope_5m"]
        dir_ratio = p["proxy_cvd_day_ratio"] if is_buy else -p["proxy_cvd_day_ratio"]
        if cvd_active == want_cvd and dir_ratio >= 0.25:
            cvd_flow = 10.0
        elif cvd_active == want_cvd:
            cvd_flow = 6.0
        else:
            cvd_flow = 0.0

        want_div = "BULLISH_DIV" if is_buy else "BEARISH_DIV"
        dir_streak = p["cvd_streak_1m"] if is_buy else -p["cvd_streak_1m"]
        cvd_bonus = 5.0 if (p["cvd_divergence"] == want_div or dir_streak >= 3) else (2.5 if dir_streak == 2 else 0.0)
        p4 = cvd_flow + cvd_bonus

        # Pillar 5: Nifty 50 RS (5) + Pattern Strength (5) = 10
        n_15m, _ = _nifty_changes(nifty_state)
        rs_15m = _stock_15m_chg(snap) - n_15m
        dir_rs = rs_15m if is_buy else -rs_15m
        n_aligned = (n_15m >= 0.0) if is_buy else (n_15m <= 0.0)
        rs_pts = 5.0 if dir_rs >= 0.50 else (3.0 if n_aligned else 1.0)
        pstr = cand["pattern_strength"]
        str_pts = 5.0 if pstr >= 80.0 else (3.0 if pstr >= 60.0 else 1.5)
        p5 = rs_pts + str_pts

        # Pillar 6: Pre-Market EOD Delivery Bonus = 10
        want_eod = "EOD_ACCUMULATION" if is_buy else "EOD_DISTRIBUTION"
        p6 = 10.0 if cand["eod_tag"] == want_eod else 0.0

        return _final_score(p1, p2, p3, p4, p5, p6, p["data_mode"])

    def _build_trade_plan(self, cand, snap, p, score, breakdown, ts):
        d = cand["direction"]
        is_buy = (d == "BUY")
        ltp, atr = snap["ltp"], snap["atr"]
        struct_lvl = cand["structural_stop_level"]

        band = min(0.20 * atr, ltp * 0.0015)
        min_risk = ltp * (MIN_RISK_PCT / 100.0)
        max_risk = min(ltp * (MAX_RISK_PCT / 100.0), max(ltp * 0.0075, 1.8 * atr))  # low-ATR large caps keep 0.75%

        if is_buy:
            entry_low = _round_tick(ltp)
            entry_high = _round_tick(ltp + band)
            sl_atr = ltp - (1.2 * atr)
            sl_struct = (struct_lvl - 0.15 * atr) if (0 < struct_lvl < ltp) else sl_atr
            sl_raw = min(sl_atr, sl_struct)
            nat_risk = ltp - sl_raw
            if nat_risk > max_risk:
                return None
            risk = max(nat_risk, min_risk)
            stop_loss = _round_tick(ltp - risk)
            eff_risk = ltp - stop_loss
            t1 = _round_tick(ltp + 2.0 * eff_risk)
            t2 = _round_tick(ltp + 3.0 * eff_risk)
        else:
            entry_high = _round_tick(ltp)
            entry_low = _round_tick(ltp - band)
            sl_atr = ltp + (1.2 * atr)
            sl_struct = (struct_lvl + 0.15 * atr) if (struct_lvl > ltp) else sl_atr
            sl_raw = max(sl_atr, sl_struct)
            nat_risk = sl_raw - ltp
            if nat_risk > max_risk:
                return None
            risk = max(nat_risk, min_risk)
            stop_loss = _round_tick(ltp + risk)
            eff_risk = stop_loss - ltp
            t1 = _round_tick(ltp - 2.0 * eff_risk)
            t2 = _round_tick(ltp - 3.0 * eff_risk)

        if eff_risk <= 0:
            return None
        risk_pct = round((eff_risk / ltp) * 100.0, 2)
        if risk_pct > MAX_RISK_PCT + 0.05:
            return None

        # Obstacle note if Previous Day High/Low sits before Target 1
        eod = self.eod_map.get(cand["symbol"]) or {}
        obstacle = "None before Target 1"
        if is_buy:
            ph = float(eod.get("prev_high") or 0.0)
            if ltp < ph < t1:
                obstacle = f"Prev Day High ({ph:.2f}) before Target 1"
        else:
            pl = float(eod.get("prev_low") or 0.0)
            if t1 < pl < ltp:
                obstacle = f"Prev Day Low ({pl:.2f}) before Target 1"

        atp_dir = "UP" if p["atp_slope_5m_pct"] > 0 else ("DOWN" if p["atp_slope_5m_pct"] < 0 else "FLAT")
        cvd_dir = p["proxy_cvd_slope_15m"] if snap["is_15m_clean"] else p["proxy_cvd_slope_5m"]
        clv_disp = p["buy_pressure_pct_5m"] if is_buy else round(100.0 - p["buy_pressure_pct_5m"], 1)

        return {
            "ts": ts,
            "symbol": cand["symbol"],
            "direction": d,
            "pattern_type": cand["pattern_type"],
            "score": score,
            "score_breakdown": breakdown,
            "quota_used": self._alerts_sent + 1,
            "quota_max": DAILY_MAX_ALERTS,
            "entry_low": entry_low,
            "entry_high": entry_high,
            "stop_loss": stop_loss,
            "risk_pct": risk_pct,
            "target_1": t1,
            "target_2": t2,
            "atr": atr,
            "clv_pct": clv_disp,
            "rvol_5m": snap["rvol_5m"],
            "atp_gap_atr": p["atp_gap_atr"],
            "atp_dir": atp_dir,
            "oi_change_15m_pct": p["oi_change_15m_pct"],
            "oi_regime": p["oi_regime"],
            "basis_change_15m_pct": p["basis_change_15m_pct"],
            "cvd_dir": cvd_dir,
            "eod_tag": cand["eod_tag"],
            "eod_deliv_ratio": cand["eod_deliv_ratio"],
            "data_mode": p["data_mode"],
            "obstacle_note": obstacle,
        }

    def _advance_pending(self, sym, candidate, snap, p, nifty_state, ts):
        pend = self._pending[sym]
        cand = pend["candidate"]
        # Refresh strength/stop if the same setup continues to fire cleanly
        if candidate and candidate["direction"] == cand["direction"] and candidate["pattern_type"] == cand["pattern_type"]:
            cand = dict(cand)
            cand["pattern_strength"] = max(cand["pattern_strength"], candidate["pattern_strength"])
            pend["candidate"] = cand

        is_buy = (cand["direction"] == "BUY")
        ltp, atp, atr = snap["ltp"], snap["atp"], snap["atr"]
        trig = pend["trigger_price"]
        want_div = "BULLISH_DIV" if is_buy else "BEARISH_DIV"
        if p["cvd_divergence"] == want_div:
            pend["had_div"] = True

        # Early Abort 1: price slips against trigger
        slip = (trig - ltp) if is_buy else (ltp - trig)
        if slip > max(0.25 * atr, trig * 0.0015):
            del self._pending[sym]
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_ABORT_SLIP")

        # Early Abort 2: lost ATP (skip for non-ATP Absorption reversals)
        need_atp = not (cand["pattern_type"] == "ABSORPTION" and cand["absorption_zone"] != "ATP")
        if need_atp and atp > 0 and ((ltp < atp) if is_buy else (ltp > atp)):
            del self._pending[sym]
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_ABORT_ATP")

        # Early Abort 3: runaway chase guard
        if (is_buy and p["atp_gap_atr"] > RUNAWAY_ATP_ATR) or ((not is_buy) and p["atp_gap_atr"] < -RUNAWAY_ATP_ATR):
            del self._pending[sym]
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_ABORT_RUNAWAY")

        # Still holding inside the 20s window
        if (ts - pend["start_ts"]) < HOLD_CONFIRM_SEC:
            return None

        # 20 seconds elapsed -> Final Verification
        del self._pending[sym]
        if self._alerts_sent >= DAILY_MAX_ALERTS:
            return self._reject("DAILY_CAP")

        err = self._check_time_and_spread(snap, ts)
        if err:
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject(f"G6_FINAL_{err}")

        # Prune 5m burst window and enforce max 2 alerts per 5 minutes
        self._recent_5m = [t for t in self._recent_5m if (ts - t) < BURST_WINDOW_SEC]
        if len(self._recent_5m) >= BURST_MAX_ALERTS:
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("BURST_CAP_5M")

        ptype = cand["pattern_type"]
        if ptype != "ABSORPTION" and p["data_mode"] == "FULL_FNO":  # an OI batch can land during the hold
            bad_oi = ("SHORT_COVERING", "SHORT_BUILDUP") if is_buy else ("LONG_UNWINDING", "LONG_BUILDUP")
            if p["oi_regime"] in bad_oi:
                self._aborts += 1
                self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
                return self._reject(f"G6_FINAL_OI_{p['oi_regime']}")

        if (is_buy and snap["day_chg_pct"] > MAX_DAY_CHG_PCT + 0.5) or (
            (not is_buy) and snap["day_chg_pct"] < -(MAX_DAY_CHG_PCT + 0.5)
        ):
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_FINAL_DAY_EXT")

        dir_clv = p["clv_15m"] if ptype == "STEALTH_TREND" else p["clv_5m"]
        dir_clv = dir_clv if is_buy else (1.0 - dir_clv)
        min_final_clv = 0.72 if ptype == "EXPLOSIVE" else (0.68 if ptype == "STEALTH_TREND" else 0.65)
        if dir_clv < min_final_clv:
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_FINAL_CLV")

        n_15m, _ = _nifty_changes(nifty_state)
        rs_15m = _stock_15m_chg(snap) - n_15m
        if (is_buy and n_15m < -0.20 and rs_15m < 0.80) or ((not is_buy) and n_15m > 0.20 and rs_15m > -0.80):
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_FINAL_NIFTY")

        # a divergence seen during the hold keeps its credit: price moving out of the lower/upper
        # part of the 15m range (which ends the divergence flag) means the turn worked, not that it failed
        p_final = dict(p, cvd_divergence=want_div) if pend.get("had_div") else p
        score, breakdown = self._compute_score(cand, snap, p_final, nifty_state)
        min_req = self._active_min_score() - HYSTERESIS_PTS
        if score < min_req:
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("G6_FINAL_SCORE")

        alert = self._build_trade_plan(cand, snap, p, score, breakdown, ts)
        if alert is None:
            self._aborts += 1
            self._abort_cd[sym] = ts + ABORT_COOLDOWN_SEC
            return self._reject("SL_MAX_RISK_EXCEEDED")

        # Confirmed A+ Trade Alert
        self._alerts_sent += 1
        self._cooldowns[sym] = (ts, cand["direction"])
        self._recent_5m.append(ts)
        return alert

    def evaluate(self, candidate, candle_snap, pressure, nifty_state, ts=None):
        if not candle_snap or not pressure:
            return None
        sym = candle_snap["symbol"]
        if sym == "NIFTY 50":
            return None
        now_ts = float(candle_snap["ts"] if ts is None else ts)

        # Prune stale pending slots (quiet stocks with no tick for > 65s)
        stale = [s for s, st in self._pending.items() if (now_ts - st["start_ts"]) > (HOLD_CONFIRM_SEC + 45.0)]
        for s in stale:
            del self._pending[s]
            self._aborts += 1
            self._reject("G6_ABORT_STALE")

        # 1. Advance existing 20s hold state even if candidate paused on intermediate ticks
        if sym in self._pending:
            return self._advance_pending(sym, candidate, candle_snap, pressure, nifty_state, now_ts)

        # 2. Fast exit if no new pattern candidate
        if candidate is None:
            return None
        if self._alerts_sent >= DAILY_MAX_ALERTS:
            return self._reject("DAILY_CAP")
        if self._in_cooldown(sym, candidate["direction"], now_ts):
            return self._reject("COOLDOWN")
        if now_ts < self._abort_cd.get(sym, 0.0):
            return self._reject("ABORT_COOLDOWN")

        # 3. 5 Hard Safety Guards
        err = self._check_hard_guards(candidate, candle_snap, pressure, nifty_state, now_ts)
        if err:
            return self._reject(err)

        # 4. 0-100 Confluence Score
        score, breakdown = self._compute_score(candidate, candle_snap, pressure, nifty_state)
        if score < self._active_min_score():
            return self._reject("SCORE_BELOW_MIN")
        # a setup whose stop is already too wide must not take (or evict from) a pending slot
        if self._build_trade_plan(candidate, candle_snap, pressure, score, breakdown, now_ts) is None:
            return self._reject("SL_MAX_RISK_PRECHECK")

        # 5. Enter Guard 6 (20s Hold State Machine); cap concurrent pending slots by score
        if len(self._pending) >= MAX_PENDING_SLOTS:
            worst_sym = min(self._pending, key=lambda s: self._pending[s]["init_score"])
            if score <= self._pending[worst_sym]["init_score"]:
                return self._reject("PENDING_SLOT_OUTRANKED")
            del self._pending[worst_sym]
            self._aborts += 1

        self._pending[sym] = {
            "candidate": dict(candidate),
            "start_ts": now_ts,
            "trigger_price": float(candle_snap["ltp"]),
            "init_score": score,
            "had_div": pressure["cvd_divergence"] == ("BULLISH_DIV" if candidate["direction"] == "BUY" else "BEARISH_DIV"),
        }
        return None


if __name__ == "__main__":
    import glob
    import os
    import re
    import sys
    import db
    import eod_loader
    import scrip_master
    from candle_engine import CandleEngine
    from pressure_engine import PressureEngine
    from pattern_detector import PatternDetector

    if len(sys.argv) > 1:
        db_path = sys.argv[1]
    else:
        files = sorted(f for f in glob.glob(os.path.join(config.RECORDINGS_DIR, "ticks_*.db")) if "sample" not in f)
        db_path = files[-1] if files else config.REPLAY_DB_PATH

    m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(db_path))
    as_of = m.group(0) if m else None
    syms = scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
    eod_map = eod_loader.load_eod_context(syms, as_of_date=as_of)

    c_eng = CandleEngine(eod_map)
    p_eng = PressureEngine()
    det = PatternDetector(eod_map)
    sniper = SniperFilter(eod_map, audit_rejects=True)

    nifty_snap = None
    prev_ts = None
    alerts = []

    for ev in db.iter_ticks(db_path):
        if prev_ts is not None:
            gap = ev["ts"] - prev_ts
            if gap > config.ZOMBIE_TIMEOUT_SEC:
                c_eng.on_reconnect(ev["ts"], gap)
                p_eng.on_reconnect(ev["ts"], gap)
                sniper.on_disconnect()
        prev_ts = ev["ts"]

        if ev["segment"] == "FUT":
            p_eng.on_fut_tick(ev)
            continue

        snap = c_eng.on_tick(ev)
        if not snap:
            continue
        if snap["symbol"] == "NIFTY 50":
            nifty_snap = snap
            continue

        rep = p_eng.update(snap)
        cand = det.detect(snap, rep)
        alert = sniper.evaluate(cand, snap, rep, nifty_snap, snap["ts"])
        if alert:
            alerts.append(alert)
            t_str = dt.datetime.fromtimestamp(alert["ts"], config.IST).strftime("%H:%M:%S")
            print(
                f"[{t_str}] A+ {alert['direction']:4} {alert['symbol']:10} | {alert['pattern_type']:13} | "
                f"Score={alert['score']:5.1f} ({alert['data_mode']}) | "
                f"Entry={alert['entry_low']:.2f}-{alert['entry_high']:.2f} "
                f"SL={alert['stop_loss']:.2f} ({alert['risk_pct']:.2f}%) "
                f"T1={alert['target_1']:.2f} T2={alert['target_2']:.2f} | "
                f"OI={alert['oi_regime']} EOD={alert['eod_tag']}"
            )
            print(f"           Breakdown: {alert['score_breakdown']} | Obstacle: {alert['obstacle_note']}")

    stats = sniper.get_stats()
    print(f"\nDone ({db_path}) | Confirmed A+ Alerts: {stats['alerts_sent']}/{stats['quota_max']} | 20s Aborts: {stats['aborts']}")
    print("Rejection Audit:", stats["rejects"])

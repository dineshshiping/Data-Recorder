from collections import deque
import datetime as dt
import statistics

import config

WIN_5M = getattr(config, "WIN_5M", 300)
WIN_15M = getattr(config, "WIN_15M", 900)
PRUNE_SEC = getattr(config, "PRUNE_SEC", 905)
GAP_RESET_SEC = getattr(config, "RECONNECT_GAP_RESET_SEC", 15)
STALE_QUOTE_SEC = 3.0
OI_REF_MAX_AGE_SEC = 1200.0  # a "15m" OI reference older than 20 min (after a long gap) is not used
OI_STALE_SEC = 360.0  # 6 min without any FUT tick carrying OI -> fallback to CASH_ONLY


def _clv(h, l, c, ref_ltp):
    rng = h - l
    if rng < max(0.05, ref_ltp * 0.0005):  # Zero-Range Guard on flat/5-paise candles
        return 0.5
    val = (c - l) / rng
    return 0.0 if val < 0.0 else (1.0 if val > 1.0 else val)


class _PressureState:
    __slots__ = (
        "symbol", "has_fut", "committed_cvd", "committed_cvd_vol", "cvd_streak_1m", "cvd_hist",
        "last_below_atp_ts", "last_above_atp_ts", "rvwap_hist",
        "fut_ltp", "fut_ts", "fut_oi", "last_oi_seen_ts",
        "oi_hist", "morning_oi",
        "basis_hist", "morning_basis_samples", "morning_basis_pct",
        "morning_basis_locked", "first_basis_ts",
    )

    def __init__(self, symbol, has_fut=False):
        self.symbol = symbol
        self.has_fut = has_fut
        self.committed_cvd = 0.0
        self.committed_cvd_vol = 0  # volume behind committed_cvd (excludes pre-start and gap volume)
        self.cvd_streak_1m = 0
        self.cvd_hist = deque()       # (sec_ts, proxy_cvd_live, ltp)
        self.last_below_atp_ts = -1
        self.last_above_atp_ts = -1
        self.rvwap_hist = deque()     # (sec_ts, rvwap_15m)

        self.fut_ltp = 0.0
        self.fut_ts = 0.0
        self.fut_oi = 0
        self.last_oi_seen_ts = 0.0
        self.oi_hist = deque()        # (ts, oi, fut_ltp) — only on actual OI change
        self.morning_oi = 0

        self.basis_hist = deque()     # (sec_ts, basis_pct)
        self.morning_basis_samples = []
        self.morning_basis_pct = None
        self.morning_basis_locked = False
        self.first_basis_ts = 0.0

    def on_reconnect(self, gap_sec):
        if gap_sec <= GAP_RESET_SEC:
            return
        # Clear rolling histories that cannot cross a feed gap; preserve exchange-native & cumulative state
        self.cvd_hist.clear()
        self.rvwap_hist.clear()
        self.basis_hist.clear()
        self.cvd_streak_1m = 0
        self.last_below_atp_ts = -1
        self.last_above_atp_ts = -1

    def on_fut_tick(self, tick):
        ltp = float(tick.get("ltp") or 0.0)
        if ltp <= 0:
            return
        ts = float(tick["ts"])
        if ts < self.fut_ts:
            return  # out-of-order futures tick must not move fut_ltp backwards
        oi = int(tick.get("oi") or 0)
        self.has_fut = True
        self.fut_ltp = ltp
        self.fut_ts = ts

        if oi > 0:
            self.last_oi_seen_ts = ts  # OI feed alive even when the number is flat
            # also re-sample every 60s: ref[2] must be the futures price near t-15m, not at the last OI change
            if not self.oi_hist or oi != self.oi_hist[-1][1] or (ts - self.oi_hist[-1][0]) >= 60.0:
                self.oi_hist.append((ts, oi, ltp))
                cutoff = ts - 1800.0  # keep 30m history so 15m anchor is always present
                while len(self.oi_hist) > 1 and self.oi_hist[1][0] < cutoff:
                    self.oi_hist.popleft()
            self.fut_oi = oi
            if self.morning_oi == 0:
                t_ist = dt.datetime.fromtimestamp(ts, config.IST)
                if (t_ist.hour * 100 + t_ist.minute) >= 920:
                    self.morning_oi = oi

    def _update_morning_basis(self, ts, basis_pct):
        if self.morning_basis_locked:
            return
        t_ist = dt.datetime.fromtimestamp(ts, config.IST)
        hhmm = t_ist.hour * 100 + t_ist.minute
        if 920 <= hhmm < 925:
            self.morning_basis_samples.append(basis_pct)
            self.morning_basis_pct = statistics.median(self.morning_basis_samples)
        elif hhmm >= 925:
            if self.morning_basis_samples and self.first_basis_ts == 0.0:  # 09:20-09:25 window was seen
                self.morning_basis_pct = statistics.median(self.morning_basis_samples)
                self.morning_basis_samples.clear()
                self.morning_basis_locked = True
            else:  # Late start fallback: seed baseline from first 30s of valid quotes
                if self.first_basis_ts == 0.0:
                    self.first_basis_ts = ts
                self.morning_basis_samples.append(basis_pct)
                self.morning_basis_pct = statistics.median(self.morning_basis_samples)
                if (ts - self.first_basis_ts) >= 30.0:
                    self.morning_basis_samples.clear()
                    self.morning_basis_locked = True

    def _calc_basis(self, ts, sec_ts, ltp):
        if not self.has_fut or self.fut_ltp <= 0 or ltp <= 0:
            return None, None, None, "CASH_ONLY"
        if abs(ts - self.fut_ts) > STALE_QUOTE_SEC:  # Stale-Quote Guard
            return None, None, None, "STALE"

        basis_pct = ((self.fut_ltp - ltp) / ltp) * 100.0
        self._update_morning_basis(ts, basis_pct)

        if self.basis_hist and self.basis_hist[-1][0] == sec_ts:
            self.basis_hist[-1] = (sec_ts, basis_pct)
        else:
            self.basis_hist.append((sec_ts, basis_pct))
        cutoff = sec_ts - PRUNE_SEC
        while len(self.basis_hist) > 1 and self.basis_hist[1][0] < cutoff:
            self.basis_hist.popleft()

        t_15m = sec_ts - WIN_15M
        ref_b = None
        for bts, bp in reversed(self.basis_hist):
            if bts <= t_15m:
                ref_b = bp
                break
        if ref_b is None and (sec_ts - self.basis_hist[0][0]) >= WIN_5M:
            ref_b = self.basis_hist[0][1]

        b_chg_15m = round(basis_pct - ref_b, 3) if ref_b is not None else None
        b_chg_day = round(basis_pct - self.morning_basis_pct, 3) if self.morning_basis_pct is not None else None
        return round(basis_pct, 3), b_chg_15m, b_chg_day, "OK"

    def _calc_oi(self, ts, is_index):
        if is_index or not self.has_fut or not self.oi_hist or (ts - self.last_oi_seen_ts) > OI_STALE_SEC:
            return None, None, "NEUTRAL", "CASH_ONLY"

        curr_oi = self.fut_oi
        curr_p = self.fut_ltp
        if curr_oi <= 0 or curr_p <= 0:
            return None, None, "NEUTRAL", "CASH_ONLY"

        t_15m = ts - WIN_15M
        ref = oldest = None
        for entry in reversed(self.oi_hist):
            if entry[0] <= t_15m:
                if (ts - entry[0]) <= OI_REF_MAX_AGE_SEC:
                    ref = entry
                break
            oldest = entry
        if ref is None and oldest is not None and (ts - oldest[0]) >= WIN_5M:
            ref = oldest  # no anchor at t-15m yet: use the oldest sample inside the window (>= 5 min old)

        oi_chg_day = round(((curr_oi - self.morning_oi) / self.morning_oi) * 100.0, 2) if self.morning_oi > 0 else None
        if ref is None or ref[1] <= 0 or ref[2] <= 0:
            return None, oi_chg_day, "NEUTRAL", "FULL_FNO"

        oi_chg_15m = round(((curr_oi - ref[1]) / ref[1]) * 100.0, 2)
        p_chg_15m = ((curr_p - ref[2]) / ref[2]) * 100.0

        # Noise dead-zone: >= 0.20% price move AND >= 0.40% 15m OI (or >= 1.5% day OI with aligned 15m drift)
        oi_up = (oi_chg_15m >= 0.40) or (oi_chg_day is not None and oi_chg_day >= 1.5 and oi_chg_15m >= 0.15)
        oi_dn = (oi_chg_15m <= -0.40) or (oi_chg_day is not None and oi_chg_day <= -1.5 and oi_chg_15m <= -0.15)
        if p_chg_15m >= 0.20 and oi_up:
            regime = "LONG_BUILDUP"
        elif p_chg_15m <= -0.20 and oi_up:
            regime = "SHORT_BUILDUP"
        elif p_chg_15m >= 0.20 and oi_dn:
            regime = "SHORT_COVERING"
        elif p_chg_15m <= -0.20 and oi_dn:
            regime = "LONG_UNWINDING"
        else:
            regime = "NEUTRAL"
        return oi_chg_15m, oi_chg_day, regime, "FULL_FNO"

    def update(self, snap):
        ts = float(snap["ts"])
        sec_ts = int(ts)
        ltp = float(snap["ltp"])
        atp = float(snap["atp"])
        atr = float(snap["atr"])
        c1, c5, c15 = snap["c1m"], snap["c5m"], snap["c15m"]
        is_index = (snap["symbol"] == "NIFTY 50")

        # 1. CLV-Weighted Rolling Volume
        clv_1m = round(_clv(c1["h"], c1["l"], c1["c"], ltp), 3)
        clv_5m = round(_clv(c5["h"], c5["l"], c5["c"], ltp), 3)
        clv_15m = round(_clv(c15["h"], c15["l"], c15["c"], ltp), 3)
        buy_pct_5m = round(clv_5m * 100.0, 1)

        # 2. Proxy-CVD: commit completed 1m bar ONCE (skip corrupted), add live incomplete bar preview
        comp = snap.get("bar_1m_completed")
        if comp is not None and not comp.get("is_corrupted"):
            b_clv = _clv(comp["h"], comp["l"], comp["c"], comp["c"])
            self.committed_cvd += comp["v"] * (2.0 * b_clv - 1.0)
            self.committed_cvd_vol += comp["v"]
            if comp["v"] > 0 and b_clv >= 0.65:
                self.cvd_streak_1m = (self.cvd_streak_1m + 1) if self.cvd_streak_1m > 0 else 1
            elif comp["v"] > 0 and b_clv <= 0.35:
                self.cvd_streak_1m = (self.cvd_streak_1m - 1) if self.cvd_streak_1m < 0 else -1
            else:
                self.cvd_streak_1m = 0

        live_b = snap.get("bar_1m_live")
        if live_b and not live_b.get("is_corrupted"):
            live_delta = live_b["v"] * (2.0 * _clv(live_b["h"], live_b["l"], live_b["c"], ltp) - 1.0)
            live_vol = live_b["v"]
        else:
            live_delta, live_vol = 0.0, 0
        cvd_live = self.committed_cvd + live_delta
        tracked_vol = self.committed_cvd_vol + live_vol
        cvd_day_ratio = round(max(-1.0, min(1.0, cvd_live / max(1, tracked_vol))), 3) if not is_index else 0.0

        if self.cvd_hist and self.cvd_hist[-1][0] == sec_ts:
            self.cvd_hist[-1] = (sec_ts, cvd_live, ltp)
        else:
            self.cvd_hist.append((sec_ts, cvd_live, ltp))
        cutoff = sec_ts - PRUNE_SEC
        while len(self.cvd_hist) > 1 and self.cvd_hist[1][0] < cutoff:
            self.cvd_hist.popleft()

        # Single forward pass over cvd_hist for 5m/15m slopes + 15m Price-vs-CVD divergence
        t_5m = sec_ts - WIN_5M
        t_15m = sec_ts - WIN_15M
        cvd_5m_ref = cvd_15m_ref = None
        e_min_p = e_min_cvd = e_max_p = e_max_cvd = None
        r_min_p = r_min_cvd = r_min_ts = None
        r_max_p = r_max_cvd = r_max_ts = None
        check_div = snap["is_15m_clean"] and not is_index

        for bts, bcvd, bp in self.cvd_hist:
            if bts <= t_15m:
                cvd_15m_ref = bcvd
            if bts <= t_5m:
                cvd_5m_ref = bcvd
                if check_div and bts >= t_15m:
                    if e_min_p is None or bp < e_min_p:
                        e_min_p, e_min_cvd = bp, bcvd
                    if e_max_p is None or bp > e_max_p:
                        e_max_p, e_max_cvd = bp, bcvd
            elif check_div:
                if r_min_p is None or bp <= r_min_p:  # <= keeps the latest touch of the low
                    r_min_p, r_min_cvd, r_min_ts = bp, bcvd, bts
                if r_max_p is None or bp >= r_max_p:
                    r_max_p, r_max_cvd, r_max_ts = bp, bcvd, bts

        slope_5m = "FLAT"
        if snap["is_5m_clean"] and c5["v"] > 0:
            ref5 = self.cvd_hist[0][1] if cvd_5m_ref is None else cvd_5m_ref
            th5 = max(1.0, c5["v"] * 0.08)
            d5 = cvd_live - ref5
            slope_5m = "UP" if d5 >= th5 else ("DOWN" if d5 <= -th5 else "FLAT")

        slope_15m = "FLAT"
        if snap["is_15m_clean"] and c15["v"] > 0:
            ref15 = self.cvd_hist[0][1] if cvd_15m_ref is None else cvd_15m_ref
            th15 = max(1.0, c15["v"] * 0.08)
            d15 = cvd_live - ref15
            slope_15m = "UP" if d15 >= th15 else ("DOWN" if d15 <= -th15 else "FLAT")

        cvd_div = "NONE"
        if (
            check_div and c15["v"] > 0 and e_min_p is not None and r_min_p is not None
            and (c15["h"] - c15["l"]) >= max(0.05, ltp * 0.001)  # flat range: price lows/highs are noise
        ):
            div_th = max(1.0, c15["v"] * 0.05)
            rng15 = c15["h"] - c15["l"]
            # strict > / < plus 1m CLV: a fresh low/high alone (cvd_live == extreme) is not a turn
            bull_ok = (
                r_min_p <= e_min_p and (r_min_cvd - e_min_cvd) >= div_th
                and cvd_live > r_min_cvd and clv_1m >= 0.55 and ltp <= c15["l"] + 0.55 * rng15  # lower part of 15m range
            )
            bear_ok = (
                r_max_p >= e_max_p and (e_max_cvd - r_max_cvd) >= div_th
                and cvd_live < r_max_cvd and clv_1m <= 0.45 and ltp >= c15["l"] + 0.45 * rng15  # upper part
            )
            if bull_ok and bear_ok:
                cvd_div = "BULLISH_DIV" if r_min_ts >= r_max_ts else "BEARISH_DIV"  # newest extreme wins
            elif bull_ok:
                cvd_div = "BULLISH_DIV"
            elif bear_ok:
                cvd_div = "BEARISH_DIV"

        # 3. Exchange ATP gap, slope, 5m reclaim & 15m RVWAP direction
        atp_gap_atr = round((ltp - atp) / atr, 2) if (atp > 0 and atr > 0) else 0.0
        a5 = snap.get("atp_5m_ago")
        a15 = snap.get("atp_15m_ago")
        atp_slope_5m = round(((atp - a5) / a5) * 100.0, 3) if (atp > 0 and a5 and a5 > 0) else 0.0
        atp_slope_15m = round(((atp - a15) / a15) * 100.0, 3) if (atp > 0 and a15 and a15 > 0) else 0.0

        atp_reclaim = "NONE"
        if atp > 0:
            tol = max(0.02, atr * 0.05)
            if (ltp - atp) >= tol:
                if self.last_below_atp_ts > 0 and (sec_ts - self.last_below_atp_ts) <= WIN_5M:
                    atp_reclaim = "BULLISH"
                self.last_above_atp_ts = sec_ts
            elif (atp - ltp) >= tol:
                if self.last_above_atp_ts > 0 and (sec_ts - self.last_above_atp_ts) <= WIN_5M:
                    atp_reclaim = "BEARISH"
                self.last_below_atp_ts = sec_ts

        rvwap = float(snap["rvwap_15m"])
        if self.rvwap_hist and self.rvwap_hist[-1][0] == sec_ts:
            self.rvwap_hist[-1] = (sec_ts, rvwap)
        else:
            self.rvwap_hist.append((sec_ts, rvwap))
        rv_cut = sec_ts - (WIN_5M + 10)
        while len(self.rvwap_hist) > 1 and self.rvwap_hist[1][0] < rv_cut:
            self.rvwap_hist.popleft()

        rvwap_dir = "FLAT"
        if 60 <= (sec_ts - self.rvwap_hist[0][0]) <= WIN_15M:  # quiet stock: too-old reference gives no direction
            ref_rv = self.rvwap_hist[0][1]
            rv_th = max(0.02, ltp * 0.0003)
            if (rvwap - ref_rv) >= rv_th:
                rvwap_dir = "UP"
            elif (ref_rv - rvwap) >= rv_th:
                rvwap_dir = "DOWN"

        # 4. Intraday Futures-Spot Basis & 5. 15m Rolling Futures OI
        basis_pct, basis_15m, basis_day, basis_status = (
            (None, None, None, "CASH_ONLY") if is_index else self._calc_basis(ts, sec_ts, ltp)
        )
        oi_15m, oi_day, oi_regime, data_mode = self._calc_oi(ts, is_index)

        return {
            "clv_1m": clv_1m,
            "clv_5m": clv_5m,
            "clv_15m": clv_15m,
            "buy_pressure_pct_5m": buy_pct_5m,
            "proxy_cvd_live": round(cvd_live, 1),
            "proxy_cvd_slope_5m": slope_5m,
            "proxy_cvd_slope_15m": slope_15m,
            "proxy_cvd_day_ratio": cvd_day_ratio,
            "cvd_divergence": cvd_div,
            "cvd_streak_1m": self.cvd_streak_1m,
            "atp_gap_atr": atp_gap_atr,
            "atp_slope_5m_pct": atp_slope_5m,
            "atp_slope_15m_pct": atp_slope_15m,
            "atp_reclaim": atp_reclaim,
            "rvwap_15m": rvwap,
            "rvwap_15m_dir": rvwap_dir,
            "basis_pct": basis_pct,
            "basis_change_15m_pct": basis_15m,
            "basis_change_day_pct": basis_day,
            "basis_status": basis_status,
            "oi_change_15m_pct": oi_15m,
            "oi_change_day_pct": oi_day,
            "oi_regime": oi_regime,
            "data_mode": data_mode,
        }


class PressureEngine:
    def __init__(self, symbol_to_tokens=None):
        self._fno_syms = {s for s, m in (symbol_to_tokens or {}).items() if m and m.get("fut")}
        self._states = {}

    def _state(self, sym):
        st = self._states.get(sym)
        if st is None:
            st = _PressureState(sym, has_fut=(sym in self._fno_syms))
            self._states[sym] = st
        return st

    def on_reconnect(self, ts, gap_sec):
        for st in self._states.values():
            st.on_reconnect(gap_sec)

    def on_fut_tick(self, tick):
        if tick.get("type") == "TICK" and tick.get("segment") == "FUT":
            self._state(tick["symbol"]).on_fut_tick(tick)

    def update(self, candle_snap):
        return self._state(candle_snap["symbol"]).update(candle_snap)


if __name__ == "__main__":
    import glob
    import os
    import sys
    import re
    import db
    import eod_loader
    from candle_engine import CandleEngine

    if len(sys.argv) > 1:
        db_path = sys.argv[1]
    else:
        files = sorted(f for f in glob.glob(os.path.join(config.RECORDINGS_DIR, "ticks_*.db")) if "sample" not in f)
        db_path = files[-1] if files else config.REPLAY_DB_PATH
    test_sym = sys.argv[2] if len(sys.argv) > 2 else "RELIANCE"

    m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(db_path))  # replay date -> no EOD lookahead
    c_eng = CandleEngine(eod_loader.load_eod_context([test_sym], as_of_date=m.group(0) if m else None))
    p_eng = PressureEngine()
    snaps, prev_regime = 0, None
    for ev in db.iter_ticks(db_path, symbols=[test_sym]):
        if ev["segment"] == "FUT":
            p_eng.on_fut_tick(ev)
            continue
        snap = c_eng.on_tick(ev)
        if snap:
            rep = p_eng.update(snap)
            snaps += 1
            if snaps % 60 == 0 or rep["cvd_divergence"] != "NONE" or rep["oi_regime"] != prev_regime:
                t_str = dt.datetime.fromtimestamp(snap["ts"], config.IST).strftime("%H:%M:%S")
                print(
                    f"[{t_str}] {test_sym} [{rep['data_mode']}] CLV5={rep['clv_5m']:.2f} "
                    f"CVD5/15={rep['proxy_cvd_slope_5m']}/{rep['proxy_cvd_slope_15m']} "
                    f"Div={rep['cvd_divergence']} ATPgap={rep['atp_gap_atr']:+.2f}ATR "
                    f"RVWAP={rep['rvwap_15m_dir']} Basis15={rep['basis_change_15m_pct']}({rep['basis_status']}) "
                    f"OI15={rep['oi_change_15m_pct']}%({rep['oi_regime']})"
                )
            prev_regime = rep["oi_regime"]
    print(f"Done. Evaluated {snaps} snapshots for {test_sym} from {db_path}")

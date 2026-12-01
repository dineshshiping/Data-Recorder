from collections import deque
import datetime as dt
import statistics

import config

WIN_1M = getattr(config, "WIN_1M", 60)
WIN_5M = getattr(config, "WIN_5M", 300)
WIN_10M = 600
WIN_15M = getattr(config, "WIN_15M", 900)
PRUNE_SEC = getattr(config, "PRUNE_SEC", 905)
GAP_RESET_SEC = getattr(config, "RECONNECT_GAP_RESET_SEC", 15)

# 1-second bucket tuple indices:
# [0]sec_ts, [1]open, [2]high, [3]low, [4]close, [5]cum_vol, [6]delta_vol, [7]atp, [8]bid, [9]ask


def _empty_ohlcv(price=0.0):
    return {"o": price, "h": price, "l": price, "c": price, "v": 0, "ready": False}


def _is_opening_5m_slot(slot_5m):
    t = dt.datetime.fromtimestamp(slot_5m * 300, config.IST)
    return t.hour == 9 and t.minute == 15


class _StockBuffer:
    __slots__ = (
        "symbol", "is_index", "buf", "clean_since_ts", "needs_reanchor",
        "last_cum_vol", "last_emit_sec", "prev_close", "day_high", "day_low",
        "atr", "vol_5m_seed", "completed_5m_vols", "prev_5m_close", "prev_5m_slot",
        "bar_1m_slot", "bar_1m", "bar_5m_slot", "bar_5m",
        "corrupt_1m_until", "corrupt_5m_until", "guard_reanchor",
    )

    def __init__(self, symbol, is_index=False, eod=None, start_ts=None):
        eod = eod or {}
        self.symbol = symbol
        self.is_index = is_index
        self.buf = deque()
        self.clean_since_ts = None
        self.needs_reanchor = True  # first tick of session anchors cum_vol (avoids opening-auction dump)
        self.last_cum_vol = 0
        self.last_emit_sec = -1

        self.prev_close = float(eod.get("prev_close") or 0.0)
        self.day_high = 0.0
        self.day_low = 0.0

        self.atr = float(eod.get("atr_seed") or 0.0)
        self.vol_5m_seed = max(1.0, float(eod.get("vol_5m_seed") or 1.0))
        self.completed_5m_vols = []
        self.prev_5m_close = 0.0
        self.prev_5m_slot = None

        self.bar_1m_slot = None
        self.bar_1m = None
        self.bar_5m_slot = None
        self.bar_5m = None
        self.corrupt_1m_until = -1
        self.corrupt_5m_until = -1
        self.guard_reanchor = False  # True when this stock's stream may resume mid-slot (late start / reconnect)
        if start_ts is not None:  # feed started mid-slot: those first bars are partial, keep out of ATR/RVOL
            s = int(start_ts)
            if s % 60 > 10:
                self.corrupt_1m_until = s // 60
            if s % 300 > 15:
                self.corrupt_5m_until = s // 300
            self.guard_reanchor = s % 60 > 10 or s % 300 > 15

    def mark_reconnect(self, reconnect_ts, gap_sec):
        if gap_sec <= GAP_RESET_SEC:
            return
        disconnect_ts = reconnect_ts - gap_sec
        self.buf.clear()
        self.needs_reanchor = True
        self.guard_reanchor = True  # re-subscription is batched, so this stock may resume after reconnect_ts
        self.clean_since_ts = None
        self.corrupt_1m_until = max(self.corrupt_1m_until, int(reconnect_ts // 60))
        self.corrupt_5m_until = max(self.corrupt_5m_until, int(reconnect_ts // 300))
        # only bars that were still open when the feed went silent can be missing trades
        if self.bar_1m is not None and self.bar_1m_slot >= int(disconnect_ts // 60):
            self.bar_1m["is_corrupted"] = True
        if self.bar_5m is not None and self.bar_5m_slot >= int(disconnect_ts // 300):
            self.bar_5m["is_corrupted"] = True

    def _median_5m_vol(self):
        n = len(self.completed_5m_vols)
        if n >= 3:
            return max(1.0, float(statistics.median(self.completed_5m_vols)))
        if n > 0:
            return max(1.0, float(statistics.median(self.completed_5m_vols + [self.vol_5m_seed])))
        return self.vol_5m_seed

    def _finalize_5m_bar(self, slot, bar):
        if not bar["is_corrupted"] and bar["h"] > 0:
            tr = bar["h"] - bar["l"]
            if self.prev_5m_close > 0 and self.prev_5m_slot == slot - 1:  # no gap-spanning true range
                tr = max(tr, abs(bar["h"] - self.prev_5m_close), abs(bar["l"] - self.prev_5m_close))
            if self.atr <= 0:
                self.atr = tr
            else:
                self.atr = ((self.atr * 13.0) + tr) / 14.0
            if not self.is_index and bar["v"] > 0 and not _is_opening_5m_slot(slot):
                self.completed_5m_vols.append(bar["v"])
        if bar["c"] > 0:
            self.prev_5m_close = bar["c"]
            self.prev_5m_slot = slot

    def _update_clock_bars(self, sec_ts, ltp, dv):
        slot_1m = sec_ts // 60
        completed_1m = None
        if self.bar_1m_slot is None:
            self.bar_1m_slot = slot_1m
            self.bar_1m = {
                "o": ltp, "h": ltp, "l": ltp, "c": ltp, "v": dv,
                "is_corrupted": slot_1m <= self.corrupt_1m_until,
            }
        elif slot_1m > self.bar_1m_slot:
            completed_1m = dict(self.bar_1m)
            self.bar_1m_slot = slot_1m
            self.bar_1m = {
                "o": ltp, "h": ltp, "l": ltp, "c": ltp, "v": dv,
                "is_corrupted": slot_1m <= self.corrupt_1m_until,
            }
        elif slot_1m == self.bar_1m_slot:
            b = self.bar_1m
            if ltp > b["h"]:
                b["h"] = ltp
            if ltp < b["l"]:
                b["l"] = ltp
            b["c"] = ltp
            b["v"] += dv

        slot_5m = sec_ts // 300
        if self.bar_5m_slot is None:
            self.bar_5m_slot = slot_5m
            self.bar_5m = {
                "o": ltp, "h": ltp, "l": ltp, "c": ltp, "v": dv,
                "is_corrupted": slot_5m <= self.corrupt_5m_until,
            }
        elif slot_5m > self.bar_5m_slot:
            self._finalize_5m_bar(self.bar_5m_slot, self.bar_5m)
            self.bar_5m_slot = slot_5m
            self.bar_5m = {
                "o": ltp, "h": ltp, "l": ltp, "c": ltp, "v": dv,
                "is_corrupted": slot_5m <= self.corrupt_5m_until,
            }
        elif slot_5m == self.bar_5m_slot:
            b5 = self.bar_5m
            if ltp > b5["h"]:
                b5["h"] = ltp
            if ltp < b5["l"]:
                b5["l"] = ltp
            b5["c"] = ltp
            b5["v"] += dv

        return completed_1m

    def on_tick(self, tick):
        ts = float(tick["ts"])
        sec_ts = int(ts)
        ltp = float(tick["ltp"])
        if ltp <= 0:
            return None

        if self.buf and sec_ts < self.buf[-1][0]:
            return None  # drop out-of-order stale tick

        cum_vol = 0 if self.is_index else int(tick.get("cum_vol") or 0)
        atp = 0.0 if self.is_index else float(tick.get("atp") or 0.0)
        bid = 0.0 if self.is_index else float(tick.get("best_bid") or 0.0)
        ask = 0.0 if self.is_index else float(tick.get("best_ask") or 0.0)

        if tick.get("prev_close"):
            self.prev_close = float(tick["prev_close"])
        dh = float(tick.get("day_high") or 0.0)
        dl = float(tick.get("day_low") or 0.0)
        self.day_high = max(self.day_high, dh, ltp) if self.day_high else max(dh, ltp)
        self.day_low = min(self.day_low, dl, ltp) if (self.day_low and dl > 0) else (
            min(self.day_low, ltp) if self.day_low else (min(dl, ltp) if dl > 0 else ltp)
        )

        if self.atr <= 0:
            self.atr = max(ltp * 0.003, 0.05)

        if self.needs_reanchor:
            dv = 0
            self.last_cum_vol = cum_vol
            self.clean_since_ts = sec_ts
            self.needs_reanchor = False
            if self.guard_reanchor:  # stream resumed mid-slot: this slot may be missing trades
                self.guard_reanchor = False
                if sec_ts % 60 > 10:
                    self.corrupt_1m_until = max(self.corrupt_1m_until, sec_ts // 60)
                if sec_ts % 300 > 15:
                    self.corrupt_5m_until = max(self.corrupt_5m_until, sec_ts // 300)
        else:
            dv = max(0, cum_vol - self.last_cum_vol)
            if cum_vol > self.last_cum_vol:
                self.last_cum_vol = cum_vol

        # 1-second bucket merge or append
        if self.buf and self.buf[-1][0] == sec_ts:
            b = self.buf[-1]
            if ltp > b[2]:
                b[2] = ltp
            if ltp < b[3]:
                b[3] = ltp
            b[4] = ltp
            if cum_vol > b[5]:
                b[5] = cum_vol
            b[6] += dv
            if atp > 0:
                b[7] = atp
            b[8] = bid
            b[9] = ask
        else:
            self.buf.append([sec_ts, ltp, ltp, ltp, ltp, cum_vol, dv, atp, bid, ask])

        # Time-based pruning: keep 1 anchor bucket just before (sec_ts - PRUNE_SEC)
        cutoff = sec_ts - PRUNE_SEC
        while len(self.buf) > 1 and self.buf[1][0] < cutoff:
            self.buf.popleft()

        completed_1m = self._update_clock_bars(sec_ts, ltp, dv)

        # Throttle heavy rolling snapshot to max 1/sec/stock (never drop completed_1m)
        if sec_ts == self.last_emit_sec and completed_1m is None:
            return None
        self.last_emit_sec = sec_ts

        return self._build_snapshot(ts, sec_ts, ltp, cum_vol, atp, bid, ask, completed_1m)

    def _build_snapshot(self, ts, now, ltp, cum_vol, atp, bid, ask, completed_1m):
        t_1m = now - WIN_1M
        t_5m = now - WIN_5M
        t_10m = now - WIN_10M
        t_15m = now - WIN_15M

        o1 = h1 = l1 = None
        o5 = h5 = l5 = None
        o15 = h15 = l15 = None
        s2_o = s2_h = s2_l = s2_c = None
        s1_o = s1_h = s1_l = s1_c = None

        base_v1 = base_v5 = base_v10 = base_v15 = None
        anc_p1 = anc_p5 = anc_p15 = None  # last traded price at each window start
        atp_5m_ago = atp_15m_ago = None
        rvwap_pv = 0.0
        rvwap_v = 0

        for b in reversed(self.buf):
            bts, bo, bh, bl, bc, bvol, bdv, batp = b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]

            if bts > t_1m:
                o1 = bo
                h1 = bh if h1 is None or bh > h1 else h1
                l1 = bl if l1 is None or bl < l1 else l1

            if bts > t_5m:
                o5 = bo
                h5 = bh if h5 is None or bh > h5 else h5
                l5 = bl if l5 is None or bl < l5 else l5
            elif bts > t_10m:
                if s2_c is None:
                    s2_c = bc
                s2_o = bo
                s2_h = bh if s2_h is None or bh > s2_h else s2_h
                s2_l = bl if s2_l is None or bl < s2_l else s2_l
            elif bts > t_15m:
                if s1_c is None:
                    s1_c = bc
                s1_o = bo
                s1_h = bh if s1_h is None or bh > s1_h else s1_h
                s1_l = bl if s1_l is None or bl < s1_l else s1_l

            if bts > t_15m:
                o15 = bo
                h15 = bh if h15 is None or bh > h15 else h15
                l15 = bl if l15 is None or bl < l15 else l15
                if bdv > 0:
                    rvwap_pv += ((bh + bl + bc) / 3.0) * bdv
                    rvwap_v += bdv

            if base_v1 is None and bts <= t_1m:
                base_v1 = bvol
                anc_p1 = bc
            if base_v5 is None and bts <= t_5m:
                base_v5 = bvol
                anc_p5 = bc
                if batp > 0:
                    atp_5m_ago = batp
            if base_v10 is None and bts <= t_10m:
                base_v10 = bvol
            if base_v15 is None and bts <= t_15m:
                base_v15 = bvol
                anc_p15 = bc
                if batp > 0:
                    atp_15m_ago = batp
                break

        # rolling-window open = price at the window start, so a jump right after it is not lost
        if o1 is not None and anc_p1 is not None:
            o1 = anc_p1
            h1, l1 = max(h1, o1), min(l1, o1)
        if o5 is not None and anc_p5 is not None:
            o5 = anc_p5
            h5, l5 = max(h5, o5), min(l5, o5)
        if o15 is not None and anc_p15 is not None:
            o15 = anc_p15
            h15, l15 = max(h15, o15), min(l15, o15)

        earliest_vol = self.buf[0][5] - self.buf[0][6]  # cum_vol at the START of the earliest bucket
        bv1 = earliest_vol if base_v1 is None else base_v1
        bv5 = earliest_vol if base_v5 is None else base_v5
        bv10 = earliest_vol if base_v10 is None else base_v10
        bv15 = earliest_vol if base_v15 is None else base_v15

        v1 = max(0, cum_vol - bv1)
        v5 = max(0, cum_vol - bv5)
        v15 = max(0, cum_vol - bv15)
        s2_v = max(0, bv5 - bv10)
        s1_v = max(0, bv10 - bv15)

        clean_span = (now - self.clean_since_ts) if self.clean_since_ts is not None else 0
        is_1m_ready = clean_span >= WIN_1M and o1 is not None
        is_5m_clean = clean_span >= WIN_5M and o5 is not None
        is_15m_clean = clean_span >= WIN_15M and o15 is not None

        c1m = {"o": o1, "h": h1, "l": l1, "c": ltp, "v": v1, "ready": is_1m_ready} if o1 is not None else _empty_ohlcv(ltp)
        c5m = {"o": o5, "h": h5, "l": l5, "c": ltp, "v": v5, "ready": is_5m_clean} if o5 is not None else _empty_ohlcv(ltp)
        c15m = {"o": o15, "h": h15, "l": l15, "c": ltp, "v": v15, "ready": is_15m_clean} if o15 is not None else _empty_ohlcv(ltp)

        med_v = self._median_5m_vol()
        rvol_5m = 0.0 if self.is_index else round(v5 / med_v, 2)
        s2_rvol = 0.0 if self.is_index else round(s2_v / med_v, 2)
        s1_rvol = 0.0 if self.is_index else round(s1_v / med_v, 2)

        fallback_p = o5 if o5 is not None else ltp
        seg3 = {"o": c5m["o"], "h": c5m["h"], "l": c5m["l"], "c": c5m["c"], "v": v5, "rvol": rvol_5m}
        seg2 = (
            {"o": s2_o, "h": s2_h, "l": s2_l, "c": s2_c, "v": s2_v, "rvol": s2_rvol}
            if s2_o is not None
            else {"o": fallback_p, "h": fallback_p, "l": fallback_p, "c": fallback_p, "v": s2_v, "rvol": s2_rvol}
        )
        fb1 = s2_o if s2_o is not None else fallback_p
        seg1 = (
            {"o": s1_o, "h": s1_h, "l": s1_l, "c": s1_c, "v": s1_v, "rvol": s1_rvol}
            if s1_o is not None
            else {"o": fb1, "h": fb1, "l": fb1, "c": fb1, "v": s1_v, "rvol": s1_rvol}
        )

        atr_safe = round(max(self.atr, ltp * 0.0015, 0.05), 2)
        rvwap_15m = round(rvwap_pv / rvwap_v, 2) if rvwap_v > 0 else (atp if atp > 0 else ltp)
        day_chg_pct = round(((ltp - self.prev_close) / self.prev_close) * 100.0, 2) if self.prev_close > 0 else 0.0

        return {
            "symbol": self.symbol,
            "ts": ts,
            "ltp": ltp,
            "atp": atp,
            "best_bid": bid,
            "best_ask": ask,
            "cum_vol": cum_vol,
            "day_high": self.day_high,
            "day_low": self.day_low,
            "prev_close": self.prev_close,
            "day_chg_pct": day_chg_pct,
            "c1m": c1m,
            "c5m": c5m,
            "c15m": c15m,
            "seg1": seg1,
            "seg2": seg2,
            "seg3": seg3,
            "rvol_5m": rvol_5m,
            "atr": atr_safe,
            "is_5m_clean": is_5m_clean,
            "is_15m_clean": is_15m_clean,
            "bar_1m_live": dict(self.bar_1m) if self.bar_1m else _empty_ohlcv(ltp),
            "bar_1m_completed": completed_1m,
            "rvwap_15m": rvwap_15m,
            "atp_5m_ago": atp_5m_ago,
            "atp_15m_ago": atp_15m_ago,
        }


class CandleEngine:
    def __init__(self, eod_map=None):
        self.eod_map = eod_map or {}
        self._buffers = {}
        self._start_ts = None  # first tick seen by the engine = when the feed/replay began

    def on_reconnect(self, ts, gap_sec):
        if gap_sec > GAP_RESET_SEC:
            self._start_ts = ts  # stocks first seen after this get the mid-slot guard too
        for buf in self._buffers.values():
            buf.mark_reconnect(ts, gap_sec)

    def on_tick(self, tick):
        ev_type = tick.get("type")
        if ev_type == "RECONNECT":
            self.on_reconnect(float(tick["ts"]), float(tick.get("gap_sec", 0.0)))
            return None
        if ev_type != "TICK":
            return None

        seg = tick.get("segment")
        if seg not in ("CASH", "INDEX"):
            return None  # FUT ticks go to pressure_engine.on_fut_tick()

        if self._start_ts is None:
            self._start_ts = float(tick["ts"])
        sym = tick["symbol"]
        buf = self._buffers.get(sym)
        if buf is None:
            buf = _StockBuffer(sym, is_index=(seg == "INDEX"), eod=self.eod_map.get(sym), start_ts=self._start_ts)
            self._buffers[sym] = buf
        return buf.on_tick(tick)


if __name__ == "__main__":
    import os
    import re
    import sys
    import db
    import eod_loader

    db_path = sys.argv[1] if len(sys.argv) > 1 else config.REPLAY_DB_PATH
    test_sym = sys.argv[2] if len(sys.argv) > 2 else "RELIANCE"
    m = re.search(r"\d{4}-\d{2}-\d{2}", os.path.basename(db_path))  # replay date -> no EOD lookahead
    eng = CandleEngine(eod_loader.load_eod_context([test_sym], as_of_date=m.group(0) if m else None))
    snaps = 0
    for ev in db.iter_ticks(db_path, symbols=[test_sym]):
        snap = eng.on_tick(ev)
        if snap:
            snaps += 1
            if snaps % 60 == 0 or snap["bar_1m_completed"]:
                t_str = dt.datetime.fromtimestamp(snap["ts"], config.IST).strftime("%H:%M:%S")
                c5 = snap["c5m"]
                print(
                    f"[{t_str}] {test_sym} LTP={snap['ltp']:.2f} 5m=({c5['o']:.2f},{c5['h']:.2f},{c5['l']:.2f},{c5['c']:.2f},v={c5['v']}) "
                    f"RVOL={snap['rvol_5m']:.2f}x ATR={snap['atr']:.2f} RVWAP15={snap['rvwap_15m']:.2f} "
                    f"clean5m={snap['is_5m_clean']} clean15m={snap['is_15m_clean']}"
                )
    print(f"Done. Total 1s snapshots emitted for {test_sym}: {snaps}")

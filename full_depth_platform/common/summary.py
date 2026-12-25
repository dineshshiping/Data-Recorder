"""Live one-minute summaries derived from raw packets. Raw data remains authoritative."""
from __future__ import annotations

import math
from dataclasses import dataclass, field

from .schema import SUMMARY_FIELDS

METRICS = ("spread", "bid_value", "ask_value", "imbalance", "bid_order_size", "ask_order_size")


def percentile90(values):
    if not values: return None
    x = sorted(values); return x[min(len(x)-1, math.ceil(.9 * len(x)) - 1)]


def book_metrics(depth):
    if not depth or not depth.get("book_valid"): return None
    bids, asks = depth["bids"], depth["asks"]
    bp, ap = bids[0]["price"], asks[0]["price"]
    mid = (bp + ap) / 2 if bp > 0 and ap > 0 else 0
    spread = (ap - bp) / mid * 10000 if mid else None
    bv = sum(x["price"] * x["qty"] for x in bids); av = sum(x["price"] * x["qty"] for x in asks)
    imb = (bv - av) / (bv + av) if bv + av else None
    bq, bo = sum(x["qty"] for x in bids), sum(x["orders"] for x in bids)
    aq, ao = sum(x["qty"] for x in asks), sum(x["orders"] for x in asks)
    return {"spread": spread, "bid_value": bv, "ask_value": av, "imbalance": imb,
            "bid_order_size": bq / bo if bo else None, "ask_order_size": aq / ao if ao else None}


@dataclass
class Agg:
    minute: int; first_id: int; last_id: int
    packets: int = 0; depth_packets: int = 0; invalid: int = 0; observed: float = 0.0
    o: float | None = None; h: float | None = None; l: float | None = None; c: float | None = None
    vol_start: int | None = None; vol_end: int | None = None; vol_delta: int = 0; pv: float = 0.0; atp: float = 0.0
    weighted: dict = field(default_factory=lambda: {k: 0.0 for k in METRICS})
    weighted_sec: dict = field(default_factory=lambda: {k: 0.0 for k in METRICS})
    spreads: list = field(default_factory=list); spread_max: float | None = None
    bid_updates: int = 0; ask_updates: int = 0; bid_cancels: int = 0; ask_cancels: int = 0
    buy_aggr: int = 0; sell_aggr: int = 0; bid_refills: int = 0; ask_refills: int = 0; collapse: int = 0
    close_imbalance: float | None = None


@dataclass
class State:
    agg: Agg; last_ts: float; last_metrics: dict | None = None; last_depth: dict | None = None
    last_cum: int | None = None; last_bid: float = 0.0; last_ask: float = 0.0


class MinuteAggregator:
    def __init__(self):
        self.states: dict[tuple[str, str], State] = {}
        self.baselines: dict[tuple[str, str], tuple[int | None, float, float, dict | None, dict | None]] = {}

    def seed(self, segment: str, symbol: str, cum_vol: int | None, best_bid: float = 0, best_ask: float = 0, depth: dict | None = None):
        metrics = book_metrics(depth)
        self.baselines[(segment, symbol)] = (cum_vol, best_bid, best_ask, metrics, depth if metrics else None)

    @staticmethod
    def _weight(st: State, until: float):
        end = min(until, st.agg.minute + 60); sec = max(0.0, end - st.last_ts)
        if sec and st.last_metrics:
            st.agg.observed += sec
            for k, v in st.last_metrics.items():
                if v is not None:
                    st.agg.weighted[k] += v * sec; st.agg.weighted_sec[k] += sec
        st.last_ts = end

    @staticmethod
    def _changes(old, new, side):
        if not old or not new: return 0, 0, 0
        updates = decreases = refills = 0
        for a, b in zip(old[side], new[side]):
            if (a["price"],a["qty"],a["orders"]) != (b["price"],b["qty"],b["orders"]): updates += 1
            if a["price"] == b["price"] and b["qty"] < a["qty"]: decreases += 1  # cancel OR execution candidate
            if a["price"] == b["price"] and b["qty"] > a["qty"]: refills += 1
        return updates, decreases, refills

    def _new_state(self, key, minute, eid, ts, previous=None):
        if previous:
            st = State(Agg(minute, eid, eid), minute, previous.last_metrics, previous.last_depth,
                       previous.last_cum, previous.last_bid, previous.last_ask)
            self._weight(st, ts)  # last valid quote remains active until the new event (unless pause cleared it)
        else:
            cum, bid, ask, metrics, depth = self.baselines.get(key, (None, 0.0, 0.0, None, None))
            st = State(Agg(minute, eid, eid), ts, last_metrics=metrics, last_depth=depth,
                       last_cum=cum, last_bid=bid, last_ask=ask)
        self.states[key] = st
        return st

    def add(self, eid: int, event: dict) -> list[tuple]:
        ts = float(event["ts"]); minute = int(ts // 60) * 60; key = (event["segment"], event["symbol"])
        out = []; st = self.states.get(key)
        if st and minute != st.agg.minute:
            self._weight(st, st.agg.minute + 60); out.append(self._finish(key, st)); st = self._new_state(key, minute, eid, ts, st)
        elif st is None:
            st = self._new_state(key, minute, eid, ts)
        else:
            self._weight(st, ts)
        a = st.agg; a.last_id = eid; a.packets += 1
        px = float(event["ltp"]); a.o = px if a.o is None else a.o; a.h = px if a.h is None else max(a.h, px); a.l = px if a.l is None else min(a.l, px); a.c = px
        cum = int(event.get("cum_vol") or 0); a.vol_start = cum if a.vol_start is None else a.vol_start; a.vol_end = cum; a.atp = float(event.get("atp") or a.atp)
        dv = max(0, cum - st.last_cum) if st.last_cum is not None else 0; a.vol_delta += dv; a.pv += px * dv
        if dv and st.last_ask and px >= st.last_ask: a.buy_aggr += dv
        elif dv and st.last_bid and px <= st.last_bid: a.sell_aggr += dv
        depth = event.get("_depth")
        if depth:
            a.depth_packets += 1; a.invalid += int(not depth["book_valid"])
            metrics = book_metrics(depth)
            if metrics is None:
                st.last_metrics = None; st.last_depth = None  # do not time-weight an invalid/crossed book
            else:
                if metrics["spread"] is not None:
                    a.spreads.append(metrics["spread"]); a.spread_max = metrics["spread"] if a.spread_max is None else max(a.spread_max, metrics["spread"])
                bu, bc, br = self._changes(st.last_depth, depth, "bids"); au, ac, ar = self._changes(st.last_depth, depth, "asks")
                a.bid_updates += bu; a.bid_cancels += bc; a.bid_refills += br; a.ask_updates += au; a.ask_cancels += ac; a.ask_refills += ar
                if st.last_metrics:
                    oldbv, newbv = st.last_metrics.get("bid_value") or 0, metrics.get("bid_value") or 0
                    olds, news = st.last_metrics.get("spread") or 0, metrics.get("spread") or 0
                    if (oldbv > 0 and newbv < .5 * oldbv) or (olds > 0 and news >= max(50, 3 * olds)): a.collapse += 1
                a.close_imbalance = metrics.get("imbalance"); st.last_metrics = metrics; st.last_depth = depth
        # A tick without depth does NOT erase the last valid order book.
        st.last_cum = max(cum, st.last_cum or 0); st.last_bid = float(event.get("best_bid") or st.last_bid); st.last_ask = float(event.get("best_ask") or st.last_ask); st.last_ts = ts
        self.baselines[key] = (st.last_cum, st.last_bid, st.last_ask, st.last_metrics, st.last_depth)
        return out

    def pause(self, until_ts: float) -> list[tuple]:
        """Stop time-weighting at disconnect without deleting a same-minute aggregate."""
        out=[]
        for key, st in list(self.states.items()):
            if until_ts >= st.agg.minute + 60:
                self._weight(st, st.agg.minute + 60); out.append(self._finish(key, st)); del self.states[key]
            else:
                self._weight(st, until_ts); st.last_metrics = None; st.last_depth = None; st.last_bid = st.last_ask = 0; st.last_ts = until_ts
                self.baselines[key] = (st.last_cum, 0, 0, None, None)
        return out

    def _finish(self, key, st):
        a = st.agg; avg = lambda k: a.weighted[k] / a.weighted_sec[k] if a.weighted_sec[k] else None
        vals = (a.minute,key[0],key[1],a.first_id,a.last_id,a.packets,a.depth_packets,a.invalid,round(a.observed,3),a.o,a.h,a.l,a.c,
                a.vol_start,a.vol_end,a.vol_delta,a.pv/a.vol_delta if a.vol_delta else a.c,a.atp,avg("spread"),percentile90(a.spreads),a.spread_max,
                avg("bid_value"),avg("ask_value"),avg("imbalance"),a.close_imbalance,avg("bid_order_size"),avg("ask_order_size"),
                a.bid_updates,a.ask_updates,a.bid_cancels,a.ask_cancels,a.buy_aggr,a.sell_aggr,a.bid_refills,a.ask_refills,a.collapse,
                int(a.observed < 45 or a.packets == 0))
        assert len(vals) == len(SUMMARY_FIELDS); return vals

    def flush(self, until_ts: float) -> list[tuple]:
        out=[]
        for key, st in list(self.states.items()):
            self._weight(st, until_ts); out.append(self._finish(key, st)); del self.states[key]
        return out


def merge_summary(old: tuple, new: tuple) -> tuple:
    """Loss-minimizing merge for the rare same-minute process restart."""
    def max_opt(*xs):
        vals = [x for x in xs if x is not None]
        return max(vals) if vals else None
    a, b = dict(zip(SUMMARY_FIELDS, old)), dict(zip(SUMMARY_FIELDS, new)); obs = a["observed_seconds"] + b["observed_seconds"]
    weighted = ("spread_bps_time_avg", "bid_value_top5_time_avg", "ask_value_top5_time_avg", "book_imbalance_time_avg",
                "bid_avg_order_size_time_avg", "ask_avg_order_size_time_avg")
    out = dict(a)
    for k in weighted:
        vals=[(a[k],a["observed_seconds"]),(b[k],b["observed_seconds"])]
        out[k]=sum(v*w for v,w in vals if v is not None)/sum(w for v,w in vals if v is not None) if any(v is not None and w for v,w in vals) else None
    for k in ("packet_count","depth_packet_count","invalid_book_count","volume_delta","bid_update_count","ask_update_count",
              "bid_cancel_candidate_count","ask_cancel_candidate_count","estimated_buy_aggressor_volume","estimated_sell_aggressor_volume",
              "bid_refill_candidate_count","ask_refill_candidate_count","liquidity_collapse_count"):
        out[k]=a[k]+b[k]
    out.update(last_event_id=max(a["last_event_id"],b["last_event_id"]), observed_seconds=obs, high=max_opt(a["high"],b["high"]),
               low=min(x for x in (a["low"],b["low"]) if x is not None), close=b["close"], volume_end=b["volume_end"], atp_close=b["atp_close"],
               book_imbalance_close=b["book_imbalance_close"], spread_bps_max=max_opt(a["spread_bps_max"],b["spread_bps_max"]),
               # Exact combined p90 cannot be reconstructed from two partial p90s; null is safer than a false number.
               spread_bps_packet_p90=None, missing_data_flag=1)
    total_v=out["volume_delta"]
    out["interval_vwap"] = ((a["interval_vwap"] or 0)*a["volume_delta"]+(b["interval_vwap"] or 0)*b["volume_delta"])/total_v if total_v else b["close"]
    return tuple(out[k] for k in SUMMARY_FIELDS)

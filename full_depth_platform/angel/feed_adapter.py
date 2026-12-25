"""Angel SmartWebSocketV2 adapter preserving SNAP_QUOTE five-level books."""
from __future__ import annotations

import time

from feed import LiveFeed as BaseLiveFeed, DEPTH_KEYS, EXCH_NAME, PRICE_DIV
from full_depth_platform.common.depth import make_depth


class FullDepthAngelFeed(BaseLiveFeed):
    def _on_message(self, p):
        ts = time.time()
        if not (self._open_ts <= ts <= self._close_ts):
            return
        key = f"{EXCH_NAME.get(p.get('exchange_type'))}:{p.get('token')}"
        info = self.token_to_info.get(key)
        if info is None:
            return
        is_idx = info["segment"] == "INDEX"
        px = lambda k: float(p.get(k) or 0) / PRICE_DIV
        bids = list(p.get("best_5_buy_data") or [])
        asks = list(p.get("best_5_sell_data") or [])
        bid1 = float(bids[0].get("price") or 0) / PRICE_DIV if bids else 0
        ask1 = float(asks[0].get("price") or 0) / PRICE_DIV if asks else 0
        if bid1 and ask1 and bid1 > ask1:
            bids, asks = asks, bids
            bid1, ask1 = ask1, bid1
        new = {
            "ltp": px("last_traded_price"),
            "cum_vol": 0 if is_idx else int(p.get("volume_trade_for_the_day") or 0),
            "atp": 0.0 if is_idx else px("average_traded_price"),
            "best_bid": 0.0 if is_idx else (bid1 if bids else None),
            "best_ask": 0.0 if is_idx else (ask1 if asks else None),
            "oi": int(p.get("open_interest") or 0) if info["segment"] == "FUT" else 0,
            "prev_close": px("closed_price"), "day_high": px("high_price_of_the_day"),
            "day_low": px("low_price_of_the_day"),
        }
        if new["cum_vol"] < 0:
            return
        prev = self.last_state.get(key, {})
        state = {}
        for k, v in new.items():
            if v is None or (not v and k not in DEPTH_KEYS):
                v = prev.get(k, 0.0 if v is None else v)
            state[k] = v
        state["cum_vol"] = max(state["cum_vol"], prev.get("cum_vol", 0))
        if state["ltp"] <= 0:
            return
        event = {"type": "TICK", "ts": ts, "segment": info["segment"], "symbol": info["symbol"], **state}
        if not is_idx and (bids or asks):
            ets = p.get("exchange_timestamp")
            if ets and ets > 10_000_000_000:
                ets = ets / 1000.0
            event["_depth"] = make_depth(
                receive_ts=ts, exchange_ts=ets, segment=info["segment"], symbol=info["symbol"],
                token=info["token"], sequence_number=p.get("sequence_number"), bids=bids, asks=asks,
                total_buy_qty=p.get("total_buy_quantity"), total_sell_qty=p.get("total_sell_quantity"),
                price_divisor=PRICE_DIV,
            )
        self.last_state[key] = state
        self.last_tick_ts = ts
        self.tick_queue.put_nowait(event)

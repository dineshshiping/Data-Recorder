"""Kotak Neo feed adapter that preserves every five-level book in the TICK event."""
from __future__ import annotations

import asyncio
import os
import time

from neo_api_client.websocket.feed import WsToken

from feed import LiveFeed as BaseLiveFeed, DEPTH_KEYS
from full_depth_platform.common.depth import make_depth


class FullDepthKotakFeed(BaseLiveFeed):
    def _run(self, coro, timeout=30):
        # Base connect timeout is 180s; cap it so SIGINT/systemd stop can always reach queue flush before TimeoutStopSec.
        return super()._run(coro, timeout=min(timeout, 30))

    async def _open(self, on_ready=None):
        ws = self.client.create_websocket(max_reconnect_attempts=0)
        ws.on_error = lambda e: print(f"[FEED] WebSocket error: {e}")
        await ws.connect()
        self._ws = ws
        if on_ready:
            on_ready()
        self._pump_task = self._loop.create_task(self._pump(ws))
        try:
            items = list(self.token_to_info.values())
            batch_size = int(os.getenv("DEPTH_BATCH_SIZE", "60"))
            batch_delay = float(os.getenv("DEPTH_BATCH_DELAY", "0.4"))
            fut_depth = os.getenv("KOTAK_FUT_DEPTH", "1") == "1"
            for i in range(0, len(items), batch_size):
                batch = items[i:i + batch_size]
                cash = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "CASH"]
                fut = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "FUT"]
                idx = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == "INDEX"]
                if cash:
                    await ws.subscribe_depth(cash)
                if fut:
                    await (ws.subscribe_depth(fut) if fut_depth else ws.subscribe_scrips(fut))
                if idx:
                    await ws.subscribe_index(idx)
                await asyncio.sleep(batch_delay)
        except BaseException:
            if on_ready:
                self.tick_queue.put_nowait({"type": "DISCONNECT", "ts": time.time()})
            raise
        self._connected_at = time.time()
        print(f"[FEED] Connected, subscribed {ws.subscription_count} tokens (Kotak full-depth)")

    def _on_message(self, m):
        ts = time.time()
        if not (self._open_ts <= ts <= self._close_ts):
            return
        if m.type not in ("scrip", "index"):
            return
        key = self._resolve(m)
        if key is None:
            return
        info = self.token_to_info[key]
        is_idx = m.type == "index"
        bids, asks = list(getattr(m, "buy", None) or []), list(getattr(m, "sell", None) or [])
        new = {
            "ltp": float(m.last_traded_price or 0),
            "cum_vol": 0 if is_idx else int(m.volume_traded_today or 0),
            "atp": 0.0 if is_idx else float(m.average_trade_price or 0),
            "best_bid": 0.0 if is_idx else (float(bids[0].price or 0) if bids else None),
            "best_ask": 0.0 if is_idx else (float(asks[0].price or 0) if asks else None),
            "oi": int(m.open_interest or 0) if info["segment"] == "FUT" else 0,
            "prev_close": float(m.close_price or 0), "day_high": float(m.high_price or 0),
            "day_low": float(m.low_price or 0),
        }
        if new["cum_vol"] < 0:
            return
        if info["segment"] == "CASH" and new["best_bid"] and new["best_ask"] and new["best_ask"] < new["best_bid"]:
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
            event["_depth"] = make_depth(
                receive_ts=ts, exchange_ts=getattr(m, "last_update_time", None), segment=info["segment"],
                symbol=info["symbol"], token=info["token"], sequence_number=None, bids=bids, asks=asks,
                total_buy_qty=getattr(m, "total_buy_quantity", None), total_sell_qty=getattr(m, "total_sell_quantity", None),
            )
        self.last_state[key] = state
        self.last_tick_ts = ts
        self.tick_queue.put_nowait(event)

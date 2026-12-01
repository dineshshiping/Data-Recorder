import asyncio
import datetime as dt
import threading
import time

from neo_api_client.websocket.feed import WsToken

import auth
import config
import db

BACKOFF_SEC = (2, 5, 10, 30)
DEPTH_KEYS = ("best_bid", "best_ask")


def _today_ts(hhmm, extra_sec=0):
    h, m = map(int, hhmm.split(":"))
    return dt.datetime.now(config.IST).replace(hour=h, minute=m, second=0, microsecond=0).timestamp() + extra_sec


class LiveFeed:
    def __init__(self, client, token_to_info, tick_queue):
        self.client = client
        self.token_to_info = token_to_info
        self.tick_queue = tick_queue
        self.last_tick_ts = 0.0
        self.last_state = {}
        self._open_ts = _today_ts(config.MARKET_OPEN)
        self._close_ts = _today_ts(config.MARKET_CLOSE, extra_sec=5)  # drop pre-open & post-close noise
        self._alias = {}
        for key, info in token_to_info.items():
            if info["segment"] == "INDEX":
                self._alias[info["token"].lower()] = key
                self._alias[info["symbol"].lower()] = key
        self._raw_seen = set()
        self._bad_msgs = 0
        self._ws = None
        self._pump_task = None
        self._connected_at = 0.0
        self._stop = threading.Event()
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._loop.run_forever, name="feed-loop", daemon=True)
        self._watchdog = threading.Thread(target=self._watch, name="feed-watchdog", daemon=True)

    def _run(self, coro, timeout=180):
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return fut.result(timeout)
        except BaseException:
            fut.cancel()
            raise

    async def _open(self, on_ready=None):
        ws = self.client.create_websocket(max_reconnect_attempts=0)  # watchdog owns reconnects
        ws.on_error = lambda e: print(f"[FEED] WebSocket error: {e}")
        await ws.connect()
        self._ws = ws
        if on_ready:
            on_ready()  # enqueue RECONNECT before any post-reconnect tick enters queue
        self._pump_task = self._loop.create_task(self._pump(ws))
        try:
            items = list(self.token_to_info.values())
            for i in range(0, len(items), config.BATCH_SIZE):
                batch = items[i:i + config.BATCH_SIZE]
                for seg, sub_fn in (
                    ("CASH", ws.subscribe_depth),    # SFeedScrip with buy/sell + ltp/vol/atp
                    ("FUT", ws.subscribe_scrips),    # SFeedScrip with ltp/oi/vol
                    ("INDEX", ws.subscribe_index),   # SFeedIndex
                ):
                    toks = [WsToken(v["exch_seg"], v["token"]) for v in batch if v["segment"] == seg]
                    if toks:
                        await sub_fn(toks)
                await asyncio.sleep(config.BATCH_DELAY_SEC)
        except BaseException:
            if on_ready:
                self.tick_queue.put_nowait({"type": "DISCONNECT", "ts": time.time()})
            raise
        self._connected_at = time.time()
        print(f"[FEED] Connected, subscribed {ws.subscription_count} tokens")

    async def _pump(self, ws):
        try:
            async for msg in ws:
                try:
                    self._on_message(msg)
                except Exception as e:
                    self._bad_msgs += 1
                    if self._bad_msgs <= 5:
                        print(f"[FEED] Bad message #{self._bad_msgs} skipped: {e!r}")
        except Exception as e:
            if not self._stop.is_set():
                print(f"[FEED] Stream ended: {e}")

    def _resolve(self, m):
        key = f"{m.exchange_segment}:{m.instrument_token}"
        if key in self.token_to_info:
            return key
        alias = (
            self._alias.get(key)
            or self._alias.get((getattr(m, "name", "") or "").lower())
            or self._alias.get((getattr(m, "trading_symbol", "") or "").lower())
        )
        if alias:
            self._alias[key] = alias
        elif config.DEBUG_RAW_TICKS > 0 and "UNMAPPED" not in self._raw_seen:
            self._raw_seen.add("UNMAPPED")
            print(f"[RAW UNMAPPED] {type(m).__name__}: {m.model_dump()}")
        return alias

    def _on_message(self, m):
        ts = time.time()
        if not (self._open_ts <= ts <= self._close_ts):  # blocks pre-open prev-day cum_vol trap
            return
        if m.type not in ("scrip", "index"):
            if config.DEBUG_RAW_TICKS > 0 and "OTHER" not in self._raw_seen:
                self._raw_seen.add("OTHER")
                print(f"[RAW OTHER] {type(m).__name__} (type={m.type}): {m.model_dump()}")
            return
        key = self._resolve(m)
        if key is None:
            return
        info = self.token_to_info[key]
        is_idx = (m.type == "index")
        if config.DEBUG_RAW_TICKS > 0 and info["segment"] not in self._raw_seen:
            self._raw_seen.add(info["segment"])
            print(f"[RAW {info['segment']}] {type(m).__name__}: {m.model_dump()}")

        new = {
            "ltp": float(m.last_traded_price or 0.0),
            "cum_vol": 0 if is_idx else int(m.volume_traded_today or 0),
            "atp": 0.0 if is_idx else float(m.average_trade_price or 0.0),
            "best_bid": 0.0 if is_idx else (float(m.buy[0].price or 0.0) if m.buy else None),
            "best_ask": 0.0 if is_idx else (float(m.sell[0].price or 0.0) if m.sell else None),
            "oi": int(m.open_interest or 0) if info["segment"] == "FUT" else 0,
            "prev_close": float(m.close_price or 0.0),
            "day_high": float(m.high_price or 0.0),
            "day_low": float(m.low_price or 0.0),
        }
        if new["cum_vol"] < 0:
            return
        if info["segment"] == "CASH" and new["best_bid"] and new["best_ask"] and new["best_ask"] < new["best_bid"]:
            return  # crossed book = call auction (pre-open / CAS), even if the timetable changes
        prev = self.last_state.get(key, {})
        state = {}
        for k, v in new.items():
            if v is None or (not v and k not in DEPTH_KEYS):  # preserve last known state on partial ticks
                v = prev.get(k, 0.0 if v is None else v)
            state[k] = v
        state["cum_vol"] = max(state["cum_vol"], prev.get("cum_vol", 0))
        if state["ltp"] <= 0:
            return

        self.last_state[key] = state
        self.last_tick_ts = ts
        self.tick_queue.put_nowait({
            "type": "TICK", "ts": ts, "segment": info["segment"], "symbol": info["symbol"], **state
        })

    @staticmethod
    async def _close(ws, pump_task):
        if pump_task:
            pump_task.cancel()
        await ws.close()

    def _close_ws(self):
        ws, task = self._ws, self._pump_task
        self._ws, self._pump_task = None, None
        if ws is not None:
            try:
                self._run(self._close(ws, task), timeout=10)
            except Exception as e:
                print(f"[FEED] Close error: {e}")

    def _connect_with_backoff(self, on_ready=None):
        attempt = 0
        while not self._stop.is_set():
            try:
                if attempt in (2, 6):  # refresh Kotak session on repeated failures (capped at 2 refreshes)
                    print("[FEED] Refreshing Kotak session")
                    self.client = auth.get_authenticated_client()
                self._run(self._open(on_ready))
                return True
            except Exception as e:
                delay = BACKOFF_SEC[min(attempt, len(BACKOFF_SEC) - 1)]
                attempt += 1
                print(f"[FEED] Connect attempt {attempt} failed: {e!r}; retrying in {delay}s")
                self._close_ws()
                if self._stop.wait(delay):
                    break
        return False

    def _watch(self):
        while not self._stop.wait(5):
            now = time.time()
            if not (self._open_ts <= now < self._close_ts):
                continue
            ref = max(self.last_tick_ts, self._connected_at, self._open_ts)
            dead = self._ws is None or not self._ws.is_connected
            if dead or (now - ref) > config.ZOMBIE_TIMEOUT_SEC:
                print(f"[FEED] {'Socket down' if dead else 'Zombie feed'}; reconnecting")
                self.reconnect()

    def start(self):
        self._loop_thread.start()
        if not self._connect_with_backoff():
            raise RuntimeError("LiveFeed stopped before it could connect")
        self._watchdog.start()

    def reconnect(self):
        down_ts = time.time()
        since = self.last_tick_ts or down_ts
        self.tick_queue.put_nowait({"type": "DISCONNECT", "ts": down_ts})
        self._close_ws()

        def on_ready():
            now = time.time()
            self.tick_queue.put_nowait({"type": "RECONNECT", "ts": now, "gap_sec": round(now - since, 3)})

        self._connect_with_backoff(on_ready)

    def stop(self):
        self._stop.set()
        if self._watchdog.is_alive():
            self._watchdog.join(timeout=10)
        if self._loop_thread.is_alive():
            self._close_ws()
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._loop_thread.join(timeout=5)


class ReplayFeed:
    def __init__(self, db_path, tick_queue, speed=1.0, start_ts=None, end_ts=None, symbols=None):
        self.db_path = db_path
        self.tick_queue = tick_queue
        self.speed = speed
        self.start_ts = start_ts
        self.end_ts = end_ts
        self.symbols = symbols
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="replay-feed", daemon=True)

    def _run(self):
        prev, t0_wall, t0_data = None, time.monotonic(), None
        for tick in db.iter_ticks(self.db_path, self.start_ts, self.end_ts, self.symbols):
            if self._stop.is_set():
                return
            if t0_data is None:
                t0_data = tick["ts"]
            gap = (tick["ts"] - prev) if prev is not None else 0.0
            outage = (not self.symbols) and (gap > config.ZOMBIE_TIMEOUT_SEC)
            if outage:
                self.tick_queue.put({"type": "DISCONNECT", "ts": prev})
            if self.speed > 0:
                delay = t0_wall + (tick["ts"] - t0_data) / self.speed - time.monotonic()
                if delay > 0 and self._stop.wait(delay):
                    return
            if outage:
                self.tick_queue.put({"type": "RECONNECT", "ts": tick["ts"], "gap_sec": round(gap, 3)})
            self.tick_queue.put(tick)
            prev = tick["ts"]
        print(f"[REPLAY] Finished {self.db_path}")

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=5)

import datetime as dt
import struct
import threading
import time

from SmartApi.smartWebSocketV2 import SmartWebSocketV2

import auth
import config
import db

BACKOFF_SEC = (2, 5, 10, 30)
DEPTH_KEYS = ("best_bid", "best_ask")
EXCH_TYPE = {"nse_cm": SmartWebSocketV2.NSE_CM, "nse_fo": SmartWebSocketV2.NSE_FO}
EXCH_NAME = {v: k for k, v in EXCH_TYPE.items()}
# SNAP_QUOTE carries ltp, volume, atp, OHLC, close, OI and best-5 depth; QUOTE is enough for the index
MODES = {"CASH": SmartWebSocketV2.SNAP_QUOTE, "FUT": SmartWebSocketV2.SNAP_QUOTE, "INDEX": SmartWebSocketV2.QUOTE}
PRICE_DIV = 100.0  # Angel One streams NSE prices in paise
HEARTBEAT_SEC = 25  # server expects a text "ping" at least every 30s; the SDK never sends it
OPEN_TIMEOUT_SEC = 30


def _today_ts(hhmm, extra_sec=0):
    h, m = map(int, hhmm.split(":"))
    return dt.datetime.now(config.IST).replace(hour=h, minute=m, second=0, microsecond=0).timestamp() + extra_sec


def _parse(ws, data):
    try:
        return ws._parse_binary_data(data)
    except struct.error:  # short packet (e.g. index in a fuller mode): keep the 51-byte LTP header
        if len(data) < 51:
            raise
        return {"subscription_mode": data[0], "exchange_type": data[1],
                "token": data[2:27].split(b"\0", 1)[0].decode(), "last_traded_price": struct.unpack_from("<q", data, 43)[0]}


class LiveFeed:
    def __init__(self, client, token_to_info, tick_queue):
        self.client = client
        self.token_to_info = token_to_info
        self.tick_queue = tick_queue
        self.last_tick_ts = 0.0
        self.last_state = {}
        self._open_ts = _today_ts(config.MARKET_OPEN)
        self._close_ts = _today_ts(config.MARKET_CLOSE, extra_sec=5)  # drop pre-open & post-close noise
        self._raw_seen = set()
        self._bad_msgs = 0
        self._ws = None
        self._ws_thread = None
        self._on_ready = None
        self._opened = threading.Event()
        self._connected_at = 0.0
        self._stop = threading.Event()
        self._watchdog = threading.Thread(target=self._watch, name="feed-watchdog", daemon=True)

    def _open(self, on_ready=None):
        c = self.client
        ws = SmartWebSocketV2(f"Bearer {c.access_token}", c.api_key, c.userId, c.getfeedToken(), max_retry_attempt=0)
        ws.input_request_dict = {}  # SDK keeps this dict at class level; isolate it per connection
        # Replace the SDK's internal callbacks: no SDK self-reconnect, safe per-packet parsing
        ws._on_open = lambda wsapp: self._handle_open(ws)
        ws._on_data = lambda wsapp, data, dtype, cont: self._on_data(ws, data, dtype)
        ws._on_error = lambda wsapp, err: print(f"[FEED] WebSocket error: {err}")
        ws._on_close = lambda *a: None
        self._opened.clear()
        self._on_ready = on_ready
        self._ws = ws
        self._ws_thread = threading.Thread(target=self._run_ws, args=(ws,), name="feed-ws", daemon=True)
        self._ws_thread.start()
        if not self._opened.wait(OPEN_TIMEOUT_SEC):
            raise ConnectionError(f"Angel One feed not open/subscribed within {OPEN_TIMEOUT_SEC}s")

    @staticmethod
    def _run_ws(ws):
        try:
            ws.connect()  # blocks in websocket-client run_forever until the socket closes
        except Exception as e:
            print(f"[FEED] Socket thread ended: {e!r}")

    def _handle_open(self, ws):  # runs on the socket thread, before any tick can arrive
        try:
            if self._on_ready:
                self._on_ready()  # RECONNECT is queued before the first subscription is sent
            items = list(self.token_to_info.values())
            for i in range(0, len(items), config.BATCH_SIZE):
                by_mode = {}
                for v in items[i:i + config.BATCH_SIZE]:
                    by_mode.setdefault(MODES[v["segment"]], {}).setdefault(EXCH_TYPE[v["exch_seg"]], []).append(v["token"])
                for mode, by_exch in by_mode.items():
                    ws.subscribe(f"rec{i:07d}", mode, [{"exchangeType": e, "tokens": t} for e, t in by_exch.items()])
                time.sleep(config.BATCH_DELAY_SEC)
            self._connected_at = time.time()
            self._opened.set()
            print(f"[FEED] Connected, subscribed {len(items)} tokens")
        except Exception as e:
            print(f"[FEED] Subscribe failed: {e!r}")
            if self._on_ready:  # keep DISCONNECT/RECONNECT paired
                self.tick_queue.put_nowait({"type": "DISCONNECT", "ts": time.time()})

    def _on_data(self, ws, data, dtype):
        if dtype != 2 or ws is not self._ws:  # text frames ("pong") and stale sockets are ignored
            return
        try:
            self._on_message(_parse(ws, data))
        except Exception as e:  # one bad packet must never kill the stream
            self._bad_msgs += 1
            if self._bad_msgs <= 5:
                print(f"[FEED] Bad message #{self._bad_msgs} ({len(data)} bytes) skipped: {e!r}")

    def _on_message(self, p):
        ts = time.time()
        if not (self._open_ts <= ts <= self._close_ts):  # blocks pre-open prev-day cum_vol trap
            return
        key = f"{EXCH_NAME.get(p.get('exchange_type'))}:{p.get('token')}"
        info = self.token_to_info.get(key)
        if info is None:
            if config.DEBUG_RAW_TICKS > 0 and "UNMAPPED" not in self._raw_seen:
                self._raw_seen.add("UNMAPPED")
                print(f"[RAW UNMAPPED] {p}")
            return
        if config.DEBUG_RAW_TICKS > 0 and info["segment"] not in self._raw_seen:
            self._raw_seen.add(info["segment"])
            print(f"[RAW {info['segment']}] {p}")

        is_idx = info["segment"] == "INDEX"
        px = lambda k: float(p.get(k) or 0) / PRICE_DIV
        buy, sell = p.get("best_5_buy_data"), p.get("best_5_sell_data")
        bid = float(buy[0].get("price") or 0) / PRICE_DIV if buy else None  # None = no depth in packet
        ask = float(sell[0].get("price") or 0) / PRICE_DIV if sell else None
        if bid and ask and bid > ask:  # guard against a buy/sell side mix-up in the SDK parser
            bid, ask = ask, bid
        new = {
            "ltp": px("last_traded_price"),
            "cum_vol": 0 if is_idx else int(p.get("volume_trade_for_the_day") or 0),
            "atp": 0.0 if is_idx else px("average_traded_price"),
            "best_bid": 0.0 if is_idx else bid,
            "best_ask": 0.0 if is_idx else ask,
            "oi": int(p.get("open_interest") or 0) if info["segment"] == "FUT" else 0,
            "prev_close": px("closed_price"),
            "day_high": px("high_price_of_the_day"),
            "day_low": px("low_price_of_the_day"),
        }
        if new["cum_vol"] < 0:
            return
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

    def _close_ws(self):
        ws, t = self._ws, self._ws_thread
        self._ws, self._ws_thread = None, None
        if ws is not None:
            try:
                ws.close_connection()
            except Exception as e:
                print(f"[FEED] Close error: {e}")
        if t is not None:
            t.join(timeout=5)

    def _connect_with_backoff(self, on_ready=None):
        attempt = 0
        while not self._stop.is_set():
            try:
                if attempt in (2, 6):  # refresh Angel session on repeated failures (capped at 2 refreshes)
                    print("[FEED] Refreshing Angel One session")
                    self.client = auth.get_authenticated_client()
                self._open(on_ready)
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
        last_ping = time.time()
        while not self._stop.wait(5):
            now = time.time()
            if now - last_ping >= HEARTBEAT_SEC:
                last_ping = now
                try:
                    self._ws.wsapp.send("ping")
                except Exception:
                    pass  # a dead socket is caught by the check below
            if not (self._open_ts <= now < self._close_ts):
                continue
            ref = max(self.last_tick_ts, self._connected_at, self._open_ts)
            dead = self._ws_thread is None or not self._ws_thread.is_alive() or not self._opened.is_set()
            if dead or (now - ref) > config.ZOMBIE_TIMEOUT_SEC:
                print(f"[FEED] {'Socket down' if dead else 'Zombie feed'}; reconnecting")
                self.reconnect()

    def start(self):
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
        self._close_ws()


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

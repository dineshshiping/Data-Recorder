#!/usr/bin/env python3
"""Kotak Neo tick + EVERY_PACKET five-level depth recorder."""
from __future__ import annotations

import datetime as dt
import os
import queue
import signal
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve()
REPO = HERE.parents[2]
sys.path.insert(0, str(REPO))

import auth
import config
import scrip_master
config.MARKET_CLOSE = os.getenv("FULL_DEPTH_MARKET_CLOSE", "15:30")
config.SHUTDOWN_TIME = os.getenv("FULL_DEPTH_SHUTDOWN_TIME", "15:35")
from full_depth_platform.common.writer import FullDepthWriter
from full_depth_platform.kotak.feed_adapter import FullDepthKotakFeed

STATUS_SEC = 15


def now(): return dt.datetime.now(config.IST)


def main():
    if now().weekday() >= 5:
        print("Weekend; nothing to record."); return
    if now().strftime("%H:%M") >= config.SHUTDOWN_TIME:
        print(f"Past {config.SHUTDOWN_TIME} IST; nothing to record."); return
    client = auth.get_authenticated_client()
    print("Kotak Neo login successful")
    symbols = scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
    token_to_info, _ = scrip_master.load_symbol_maps(client, symbols)
    segs = [x["segment"] for x in token_to_info.values()]
    print(f"Mapped Cash {segs.count('CASH')} | FUT {segs.count('FUT')} | INDEX {segs.count('INDEX')}")
    rec_dir = Path(os.environ.get("FULL_DEPTH_RECORDINGS_DIR", REPO / "full_depth_data" / "kotak" / "recordings"))
    path = rec_dir / f"kotak_full_{now():%Y-%m-%d}.db"
    writer = FullDepthWriter(path, "KOTAK", int(os.getenv("DEPTH_FLUSH_ROWS", "1000")), float(os.getenv("DEPTH_FLUSH_SEC", "2")))
    q, stop = queue.Queue(), {"flag": False}
    feed = FullDepthKotakFeed(client, token_to_info, q)
    def request_stop(*_):
        stop["flag"] = True
        feed._stop.set()  # also breaks an initial connection retry loop
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    count = depth = 0; last = time.monotonic()
    print(f"Recording EVERY_PACKET tick + depth to {path} until {config.SHUTDOWN_TIME} IST")
    try:
        feed.start()
        writer.add_feed_event("CONNECT", time.time(), message="Kotak recorder started")
        while not stop["flag"] and now().strftime("%H:%M") < config.SHUTDOWN_TIME:
            try:
                ev = q.get(timeout=1)
                if ev.get("type") == "TICK":
                    count += 1; depth += int(ev.get("_depth") is not None)
                writer.add(ev)
            except queue.Empty:
                writer.flush()
            if time.monotonic() - last >= STATUS_SEC:
                last = time.monotonic()
                print(f"[{now():%H:%M:%S}] Ticks {count:,} | Depth {depth:,} | Coverage {depth*100/max(1,count):.1f}% | Queue {q.qsize()}")
    except RuntimeError:
        if not stop["flag"]:
            raise
    finally:
        print("Shutting down and flushing...")
        feed.stop()
        while True:
            try: writer.add(q.get_nowait())
            except queue.Empty: break
        writer.add_feed_event("SESSION_END", time.time())
        writer.close()
        print(f"Saved ticks {count:,}, depth {depth:,} to {path}")


if __name__ == "__main__": main()

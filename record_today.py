import datetime as dt
import os
import queue
import signal
import time

import auth
import config
import db
import scrip_master
from feed import LiveFeed

STATUS_EVERY_SEC = 15


def _now():
    return dt.datetime.now(config.IST)


def main():
    if _now().strftime("%H:%M") >= config.SHUTDOWN_TIME:
        print(f"Past {config.SHUTDOWN_TIME} IST, nothing to record today.")
        return

    client = auth.get_authenticated_client()
    print("Kotak Neo login successful")
    symbols = scrip_master.load_nifty200_symbols(os.path.join(config.DATA_DIR, "nifty200.csv"))
    token_to_info, _ = scrip_master.load_symbol_maps(client, symbols)
    segs = [v["segment"] for v in token_to_info.values()]
    print(f"Mapped Cash: {segs.count('CASH')} | Index: {segs.count('INDEX')} | Futures: {segs.count('FUT')}")

    db_path = os.path.join(config.RECORDINGS_DIR, f"ticks_{_now():%Y-%m-%d}.db")
    writer = db.TickDBWriter(db_path, flush_size=config.DB_FLUSH_TICKS, flush_sec=config.DB_FLUSH_SEC)
    tick_queue = queue.Queue()
    feed = LiveFeed(client, token_to_info, tick_queue)
    stop = {"flag": False}
    ticks, seen, last_status = 0, set(), time.monotonic()
    print(f"Recording to {db_path} until {config.SHUTDOWN_TIME} IST (Ctrl+C to stop)")

    try:
        feed.start()
        signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
        signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
        while not stop["flag"] and _now().strftime("%H:%M") < config.SHUTDOWN_TIME:
            try:
                ev = tick_queue.get(timeout=1.0)
                if ev["type"] == "TICK":
                    writer.add(ev)
                    ticks += 1
                    seen.add((ev["segment"], ev["symbol"]))
                else:
                    gap = f" gap={ev['gap_sec']}s" if "gap_sec" in ev else ""
                    print(f"[{_now():%H:%M:%S}] FEED {ev['type']}{gap}")
            except queue.Empty:
                if (time.monotonic() - writer.last_flush) >= config.DB_FLUSH_SEC:
                    writer.flush()
            if (time.monotonic() - last_status) >= STATUS_EVERY_SEC:
                last_status = time.monotonic()
                print(f"[{_now():%H:%M:%S}] Ticks: {ticks} | Queue: {tick_queue.qsize()} | Unique: {len(seen)}")
    finally:
        print("Shutting down...")
        feed.stop()
        while True:
            try:
                writer.add(tick_queue.get_nowait())
            except queue.Empty:
                break
        writer.close()
        print(f"Saved {writer.total} ticks to {db_path}")


if __name__ == "__main__":
    main()

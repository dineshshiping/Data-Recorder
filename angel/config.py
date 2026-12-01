import datetime as _dt
import os as _os

_BASE = _os.path.dirname(_os.path.abspath(__file__))  # paths never depend on the working directory

MODE = "LIVE"  # LIVE | REPLAY
REPLAY_DB_PATH = _os.path.join(_BASE, "recordings", "angel_ticks_sample.db")
REPLAY_SPEED = 1.0

MARKET_OPEN = "09:15"
MARKET_CLOSE = "15:30"
SHUTDOWN_TIME = "15:35"

BATCH_SIZE = 60
BATCH_DELAY_SEC = 0.4
ZOMBIE_TIMEOUT_SEC = 15
DB_FLUSH_TICKS = 500
DB_FLUSH_SEC = 5.0
DEBUG_RAW_TICKS = 3

DATA_DIR = _os.path.join(_BASE, "data")
CORE_DB_PATH = _os.path.join(_BASE, "data", "sniper_core.db")
RECORDINGS_DIR = _os.path.join(_BASE, "recordings")

IST = _dt.timezone(_dt.timedelta(hours=5, minutes=30))

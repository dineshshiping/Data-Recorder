import datetime as _dt

MODE = "LIVE"  # LIVE | REPLAY
REPLAY_DB_PATH = "recordings/ticks_sample.db"
REPLAY_SPEED = 1.0

MARKET_OPEN = "09:15"
MARKET_CLOSE = "15:15"  # Gemini: 15:15 until 2026-12-04; set manually to "15:30" from 2026-12-07
SIGNAL_START = "09:25"
SIGNAL_END = "15:00"    # Gemini: 15:00 until 2026-12-04; set manually to "15:10" from 2026-12-07
BASE_MIN_SCORE = 85.0
TIGHT_MIN_SCORE = 90.0
DAILY_MAX_ALERTS = 5
SHUTDOWN_TIME = "15:35"

BATCH_SIZE = 60
BATCH_DELAY_SEC = 0.4
ZOMBIE_TIMEOUT_SEC = 15
DB_FLUSH_TICKS = 500
DB_FLUSH_SEC = 5.0
DEBUG_RAW_TICKS = 3

DATA_DIR = "data"
CORE_DB_PATH = "data/sniper_core.db"
RECORDINGS_DIR = "recordings"

IST = _dt.timezone(_dt.timedelta(hours=5, minutes=30))  # fixed offset: no tzdata needed on Windows

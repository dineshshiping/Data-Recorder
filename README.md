# Data-Recorder — Kotak Neo Nifty 200 tick recorder + sniper scanner

Kotak Neo से Nifty 200 के 200 शेयर (cash), उनके futures और Nifty 50 का हर tick SQLite में रिकॉर्ड करता है, और उसी data पर
intraday "sniper" scanner चलाता है जो दिन में ज़्यादा से ज़्यादा 5 A+ alerts Telegram पर भेजता है।

> ⚠️ यह **कोई order नहीं डालता**। Alerts सिर्फ़ जानकारी हैं, निवेश सलाह नहीं। Scoring अभी परखी जा रही है;
> असली पैसा लगाने से पहले कई हफ़्ते replay और paper trading से जाँचें।

## Folder / files

| हिस्सा | Files | काम |
|---|---|---|
| Recorder | `record_today.py`, `feed.py`, `auth.py`, `scrip_master.py`, `db.py`, `config.py` | Kotak login (TOTP), WebSocket feed, `recordings/ticks_YYYY-MM-DD.db` |
| EOD | `eod_loader.py` | NSE bhavcopy (delivery) → `data/sniper_core.db` |
| Sniper engine | `candle_engine.py`, `pressure_engine.py`, `pattern_detector.py`, `sniper_filter.py`, `notifier.py`, `main.py` | candles/ATR/RVOL → CLV/CVD/OI/basis → EXPLOSIVE / ABSORPTION / STEALTH → guards + 0–100 score + 20s hold → Telegram |
| जाँच tools | `check_db.py`, `live_check.py` | recording पूरी है या नहीं; बाज़ार के समय live health |
| Review file | `Data-Recorder_core_files.txt` | Gemini audit के लिए 6 core files एक साथ |
| [`deploy/`](deploy/README.md) | systemd setup | हर दिन 08:58 IST अपने-आप recording, reboot के बाद दोबारा, शाम को EOD + compress |
| [`fast_replay/`](fast_replay/README.md) | PyPy launcher | REPLAY ~3× तेज़, नतीजे वही |
| [`cpp_replay/`](cpp_replay/README.md) | C++ REPLAY | पूरा दिन ~5 मिनट में; `compare.sh` से Python के बराबर साबित |
| [`research/`](research/README.md) | ORB SELL tool + lab | Yahoo data पर SELL नियमों की research, paper alerts (engine से अलग) |
| [`angel/`](angel/README.md) | Angel One recorder | सिर्फ़ backup रूप |

`.env`, `recordings/`, `data/`, `logs/`, `venv/` git में नहीं जाते।

## पहली बार setup (Ubuntu VPS)

```
git clone https://github.com/dineshshiping/Data-Recorder.git
cd Data-Recorder
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env && nano .env        # 5 KOTAK_* keys + TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID
python auth.py                           # "Kotak Neo login successful" आना चाहिए
python notifier.py                       # Telegram पर test message
python eod_loader.py                     # पिछले ~21 दिन का EOD data
bash deploy/install.sh                   # हर दिन अपने-आप recording (एक बार)
```
VPS का समय सही होना चाहिए (`timedatectl` में "System clock synchronized: yes")।

## रोज़ (अपने-आप)

| समय (IST) | क्या |
|---|---|
| 08:58 | recording शुरू (Telegram 🟢) |
| 15:35 | recording बंद (Telegram ✅, ticks की गिनती) |
| 18:45 | EOD data, दिन का सार, 3 दिन से पुरानी recordings `.db.gz` |

```
bash deploy/status.sh                    सब ठीक है या नहीं
python live_check.py --once              बाज़ार के समय: कौन से शेयर चुप हैं
python check_db.py                       शाम को: आज की recording पूरी है या नहीं
```
**एक समय में एक ही recorder:** automatic setup चालू हो तो हाथ से `record_today.py` या `main.py --mode LIVE` न चलाएँ
(दोनों एक ही DB में लिखते हैं और Kotak से 2 connection खोलते हैं)। Alerts के साथ चलाना हो तो `deploy/README.md` देखें।

## Replay (पुराने दिन पर scanner)

```
python main.py --mode REPLAY --db recordings/ticks_2026-12-01.db --speed 2 --watch      सामान्य (धीमा)
bash fast_replay/replay.sh --db recordings/ticks_2026-12-01.db --speed 6 --watch       PyPy, ~3× तेज़
bash cpp_replay/replay.sh  --db recordings/ticks_2026-12-01.db --watch                 C++, पूरा दिन ~5 मिनट
bash cpp_replay/compare.sh --db recordings/ticks_2026-12-01.db --start 11:30 --end 12:30   C++ = Python जाँच
```
`.db.gz` हो तो पहले: `gunzip -k recordings/ticks_2026-12-01.db.gz`।
Gemini जब engine की 4 files बदले, तो `cpp_replay` WARNING देगा; `compare.sh` से `IDENTICAL` आने तक C++ नतीजों पर भरोसा न करें।

## ज़रूरी settings (`config.py`)

- `MARKET_CLOSE = "15:15"`, `SIGNAL_END = "15:00"` (4 Dec 2026 तक)। **7 Dec 2026 से हाथ से** `"15:30"` और `"15:10"` करें।
- `BASE_MIN_SCORE 85`, `TIGHT_MIN_SCORE 90` (3 alerts के बाद), `DAILY_MAX_ALERTS 5`, `SHUTDOWN_TIME 15:35`।
- Trading logic के बदलाव Gemini (architect) की audit से ही होते हैं।

## ORB SELL paper alerts (research, engine से अलग)

```
pip install yfinance pandas
python research/orb_sell/orb_sell.py backtest --focus
python research/orb_sell/orb_sell.py live --focus --telegram      या: bash deploy/install.sh --with-orb-paper
```
नियम, नतीजे और सीमाएँ: [`research/README.md`](research/README.md)।

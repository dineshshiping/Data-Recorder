# deploy — हर दिन अपने-आप recording (हमेशा के लिए)

Recorder या engine की कोई file नहीं बदलती। यह सिर्फ़ Linux (systemd) से `record_today.py` को हर दिन चलाता है।

## एक बार setup (VPS पर, root से)

```
cd ~/Data-Recorder
git fetch origin && git reset --hard origin/main
bash deploy/install.sh
```
ORB SELL के paper alerts भी अपने-आप चाहिए हों (पहले `venv/bin/python -m pip install yfinance pandas`):
```
bash deploy/install.sh --with-orb-paper
```

## अपने-आप क्या होता है

| समय (IST) | काम |
|---|---|
| सोम–शुक्र 08:58 | `record_today.py` शुरू, Telegram पर "🟢 started" |
| दिन में recorder crash हो | 60 सेकंड बाद दोबारा शुरू (कुल 3 बार तक), उसी दिन की file में आगे जुड़ता है |
| VPS reboot हो (08:50–15:30 के बीच) | 2 मिनट बाद recording फिर शुरू |
| **Login fail हो** | **दोबारा कोशिश नहीं** (गलत MPIN से account lock हो सकता है), Telegram पर "❌ LOGIN failed" |
| 15:35 | recorder खुद बंद, Telegram पर "✅ finished, Saved N ticks" |
| सोम–शुक्र 18:45 | `eod_loader.py`; आज की recording का सार Telegram पर; 3 दिन से पुरानी recordings `.db.gz` में (जाँच के बाद); disk 5 GB से कम हो तो चेतावनी |
| 09:20 (सिर्फ़ `--with-orb-paper`) | ORB SELL paper alerts, `logs/orb_paper.log` |

- शनिवार/रविवार और `deploy/holidays.txt` में लिखी तारीखों पर कुछ नहीं चलता। NSE छुट्टियाँ उस file में खुद जोड़ें
  (न जोड़ें तो भी नुकसान नहीं: login होगा, ticks 0 आएँगे)।
- अगर पहले से `record_today.py` या `main.py --mode LIVE` चल रहा हो, तो दूसरा recorder शुरू नहीं होता।
- Telegram के लिए `.env` में `TELEGRAM_BOT_TOKEN` और `TELEGRAM_CHAT_ID` होने चाहिए (न हों तो सिर्फ़ log)।
- Logs: `logs/record_YYYY-MM-DD.log`, `logs/evening_YYYY-MM-DD.log`।
- `.db.gz` को replay से पहले खोलें: `gunzip -k recordings/ticks_2026-12-01.db.gz`

## रोज़ के काम

```
bash deploy/status.sh                  सब ठीक है या नहीं (timers, recorder चल रहा है?, आज का log, disk)
systemctl start data-recorder          अभी हाथ से शुरू करना (हाथ से python record_today.py मत चलाइए)
systemctl stop data-recorder           अभी बंद करना (data सहेजकर)
journalctl -u data-recorder -n 50      systemd का log
bash deploy/uninstall.sh               automatic start हटाना (recordings नहीं हटतीं)
```

`record_today.py` की जगह `main.py --mode LIVE` (recording + sniper alerts) चलाना हो:
```
systemctl edit data-recorder
```
खुली file में यह लिखकर save करें, फिर `systemctl daemon-reload`:
```
[Service]
Environment="RECORDER_CMD=/root/Data-Recorder/venv/bin/python -u main.py --mode LIVE"
```

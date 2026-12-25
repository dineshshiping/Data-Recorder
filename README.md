# Data-Recorder

केवल market-data recording repository: **Kotak Neo और Angel One को अलग servers पर चलाकर tick, Level-2 5-depth,
1-minute summary और NSE EOD price/delivery data store करना तथा read-only API से उपलब्ध कराना।**

इस repository में trading strategy, sniper scanner, backtest lab या automatic order code नहीं है।

## Architecture

```text
Kotak server                                  Angel server
Kotak WebSocket                               Angel SmartWebSocketV2
  -> tick + EVERY_PACKET 5-depth                -> tick + EVERY_PACKET 5-depth
  -> live 1-minute summary                      -> live 1-minute summary
  -> daily Parquet/Zstd-6 archive               -> daily Parquet/Zstd-6 archive
  -> NSE EOD price/delivery DB                  -> NSE EOD price/delivery DB
  -> read-only API (localhost:8787)             -> read-only API (localhost:8787)
```

Third server अभी नहीं है। भविष्य में WireGuard/HTTPS के बाद दोनों APIs से incremental या full Parquet data लिया जा सकेगा।
Broker credentials अपने server से बाहर नहीं जाते।

## Repository

```text
auth.py, config.py, db.py, feed.py, scrip_master.py, record_today.py   Kotak tick-only fallback recorder
eod_loader.py                                                          NSE EOD + delivery sync
angel/                                                                 Angel tick-only fallback recorder
full_depth_platform/                                                   production full-depth recorder/API/archive
```

मुख्य setup: [`full_depth_platform/README.md`](full_depth_platform/README.md)

## Kotak server

```bash
git clone https://github.com/dineshshiping/Data-Recorder.git
cd Data-Recorder
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
nano .env
chmod 600 .env
python auth.py
sudo bash full_depth_platform/kotak/install.sh --replace-old
sudo bash full_depth_platform/deploy/status.sh kotak
```

## Angel server

```bash
git clone https://github.com/dineshshiping/Data-Recorder.git
cd Data-Recorder/angel
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
nano .env
chmod 600 .env
python auth.py
cd ..
sudo bash full_depth_platform/angel/install.sh --replace-old
sudo bash full_depth_platform/deploy/status.sh angel
```

## अपने-आप होने वाले काम

| समय (IST) | काम |
|---|---|
| 08:58 Mon–Fri | Source-specific full-depth recorder start |
| 15:35 | Graceful stop, queue flush |
| 15:45 | SQLite integrity, lossless Parquet/Zstd-6, SHA-256 manifest |
| 18:45 | NSE EOD price + delivery sync |

## Data API

API installer अलग 64-hex token बनाता है। उसे chat/GitHub में न भेजें।

```bash
sudo grep DATA_API_TOKEN /etc/full-depth-kotak.env       # Angel server पर angel
TOKEN='secret token'
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/v1/health
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/v1/eod/health
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/v1/sessions
```

API अभी localhost-only है। Public HTTP पर token कभी न भेजें। Future remote consumer के लिए WireGuard recommended है।

## EOD data

`eod_loader.py` official NSE `sec_bhavdata_full` से price, volume, deliverable quantity और delivery percentage लाता है।
Official weekday holidays `data/nse_holidays.txt` में रखें। Fresh long backfill के लिए: `python eod_loader.py --sessions 500`।
Database local रहता है:

```text
data/sniper_core.db
  eod_bhavcopy
  scrip_master
```

नाम `sniper_core.db` पुराने installation compatibility के लिए रखा है; इसमें कोई sniper logic नहीं है। GitHub पर runtime DB नहीं जाती।
API:

```text
GET /v1/eod/health
GET /v1/eod?start=YYYY-MM-DD&end=YYYY-MM-DD&after_date=&after_symbol=&limit=5000
```

## Storage

Synthetic benchmark: 100,000 बदलते tick+depth events का live SQLite 39.2 MB और पाँच lossless Parquet/Zstd files
लगभग 8.1 MB (4.84× छोटी) थीं। 60 लाख events का अनुमान 450–550 MB archive/day/server है। पहला live दिन असली size बताएगा।
Recent DB रखें; verified Parquet archive बनने के बाद पुरानी SQLite हटाने का सुरक्षित command README में है।

## Tests

```bash
source venv/bin/activate
pip install -r full_depth_platform/requirements.txt
pytest -q full_depth_platform/tests
```

Real credentials, `.env`, recordings, EOD DB, logs और API tokens git में नहीं जाते।

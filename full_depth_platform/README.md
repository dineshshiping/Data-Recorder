# Full Depth Platform — Kotak और Angel के अलग servers पर Tick + Level-2 5-Depth + Read-only API

यह folder मौजूदा sniper/trading logic को नहीं बदलता। यह दो अलग machines के लिए है:

```text
Kotak server: Kotak WebSocket -> kotak_full_YYYY-MM-DD.db -> localhost Data API
Angel server: Angel WebSocket -> angel_full_YYYY-MM-DD.db -> localhost Data API
```

Third/central server अभी नहीं है। भविष्य में वह दोनों APIs से incremental rows या पूरी verified Parquet/Zstd files ले सकेगा।
Broker credentials अपने server से बाहर नहीं जाते। API का token broker MPIN/TOTP/API key से अलग है। कोई order endpoint नहीं है।

## क्या store होता है

- `ticks`: LTP, cumulative volume, ATP, best bid/ask, OI, previous close, day high/low। पुराना replay schema compatible है।
- `depth5`: उसी tick का exact `event_id`, receive/exchange time, token/sequence, total buy/sell qty और 5 bid + 5 ask levels।
  हर level में `price`, `quantity`, `orders`।
- `feed_events`: CONNECT, DISCONNECT, RECONNECT, gap seconds।
- `session_meta`: counts, symbols, depth coverage, finalized/integrity status।

Default `EVERY_PACKET` है: broker packet में depth हो तो पूरा snapshot लिखा जाता है। Index में order book नहीं होता।
साथ में `depth_summary_1m` बनती है: OHLC/volume, time-weighted spread/book value/imbalance, packet p90/max spread,
order update/cancel/refill candidates, estimated aggressor volume, liquidity-collapse और missing-data flag। Raw data authoritative रहता है।

Market बंद होने पर पाँच lossless Parquet/Zstd-6 files बनती हैं: `ticks`, `depth`, `summary_1m`, `feed_events`, `session_meta`। Original SQLite INTEGER/REAL/TEXT
values जस के तस रहते हैं; symbol/segment/token पर dictionary encoding रहती है। Row counts, integrity और SHA-256 verify होने के बाद manifest publish होती है।

Integrated benchmark: 100,000 बदलते tick+depth events का SQLite 39.2 MB था; lossless Parquet files कुल 8.11 MB (4.84× छोटी),
जिसमें ticks 1.60 MB, depth 6.22 MB और 3,400 minute summaries 0.29 MB थे। Export 2.1 सेकंड में हुआ।

### Broker reality

- Angel CASH और FUT `SNAP_QUOTE` Mode 3 में 5+5 levels देता है। 25 Dec holiday test में arrays 5/5 मिले; SBIN का last buy level
  ₹1092, qty 1665, orders 9 था। खुले बाजार में पाँच non-zero levels की final validation बाकी है।
- Kotak CASH `subscribe_depth` से DepthLevel(price, quantity, orders) देता है। FUT के लिए नया recorder depth subscription try करता है।
  अगर broker FUT depth न दे तो coverage report सच में 0% दिखाएगी। `KOTAK_FUT_DEPTH=0` से FUT को पुराने scrip mode में रख सकते हैं।

## Disk

EVERY_PACKET SQLite लगभग 2 GB/day/server हो सकती है। Integrated Parquet/Zstd-6 benchmark में archive 4.84× छोटी थी;
60 लाख events का अनुमान लगभग 450–550 MB/day/server (~115–140 GB/250 trading days) है। असली size पहले live दिन पर मापें।
Recent 5 दिन SQLite रखें; verified Parquet archive बनने के बाद पुरानी DB हटाएँ:

```bash
python -m full_depth_platform.common.archive /path/to/recordings --keep-days 5
```

Archive script DB तभी हटाती है जब सभी पाँच Parquet checksums manifest से मिलें। Incremental API के लिए recent
SQLite चाहिए; पुराने पूरे data के लिए Parquet files API से download होंगी। 500 GB disk सुरक्षित शुरुआत है; 1 TB लंबी retention के लिए बेहतर।

## Kotak server setup

पहले पुराना recorder/tmux बंद करें। फिर:

```bash
cd ~/Data-Recorder
git fetch origin
# PR merge होने के बाद: git reset --hard origin/main
source venv/bin/activate
sudo bash full_depth_platform/kotak/install.sh --replace-old
sudo bash full_depth_platform/deploy/status.sh kotak
```

Data: `full_depth_data/kotak/recordings/kotak_full_YYYY-MM-DD.db`

## Angel server setup

Angel credentials केवल `~/Data-Recorder/angel/.env` में (chmod 600)। फिर:

```bash
cd ~/Data-Recorder
cd angel && python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt && cd ..
sudo bash full_depth_platform/angel/install.sh --replace-old
sudo bash full_depth_platform/deploy/status.sh angel
```

Data: `full_depth_data/angel/recordings/angel_full_YYYY-MM-DD.db`

Installer API token सिर्फ़ एक बार terminal पर दिखाता है और `/etc/full-depth-kotak.env` या
`/etc/full-depth-angel.env` (mode 600) में रखता है। उसे chat/GitHub में न डालें।

## Services

हर server पर अपने source के नाम से:

```text
full-depth-kotak-api.service / full-depth-angel-api.service       localhost API, हमेशा चालू
full-depth-*-recorder.timer                                       Mon-Fri 08:58 IST + boot के 2 मिनट बाद
full-depth-*-recorder.service                                     recorder
full-depth-*-finalize.timer                                       Mon-Fri 15:45 IST
full-depth-*-eod.timer                                            Mon-Fri 18:45 IST, NSE EOD price/delivery sync
```

हाथ से:

```bash
sudo systemctl start full-depth-kotak-recorder       # या angel
sudo systemctl stop  full-depth-kotak-recorder       # SIGINT, queue flush
sudo journalctl -u full-depth-kotak-recorder -f
```

एक broker पर पुराना `record_today.py` और नया full-depth recorder एक साथ कभी न चलाएँ: दो WebSockets और duplicate data होंगे।

हर server पर `eod_loader.py` official NSE price/volume/delivery data को `data/sniper_core.db` में रखता है। Runtime DB GitHub में नहीं जाती;
18:45 timer missing recent sessions भरता है और API `/v1/eod` से rows उपलब्ध रहती हैं। Official weekday holidays को
`data/nse_holidays.txt` में `YYYY-MM-DD` लिखें; ordinary weekday पर file missing रहे तो retries के बाद service fail होकर status में दिखेगी।

## API (अभी localhost-only)

Token पढ़ें (किसी को दिखाए बिना):

```bash
sudo grep DATA_API_TOKEN /etc/full-depth-kotak.env
```

Test:

```bash
TOKEN='यहाँ token'
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/v1/health
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8787/v1/sessions
```

Endpoints:

```text
GET  /v1/health
GET  /v1/sessions
GET  /v1/sessions/YYYY-MM-DD/manifest
GET  /v1/ticks?date=YYYY-MM-DD&after_id=0&limit=10000&symbol=SBIN
GET  /v1/depth?date=YYYY-MM-DD&after_event_id=0&limit=5000&symbol=SBIN
GET  /v1/depth-summary?date=YYYY-MM-DD&after_minute_ts=0&after_segment=&after_symbol=
GET  /v1/eod/health
GET  /v1/eod?start=YYYY-MM-DD&end=YYYY-MM-DD&after_date=&after_symbol=&limit=5000
GET  /v1/sessions/YYYY-MM-DD/file                 optional finalized DB/.db.gz
GET  /v1/sessions/YYYY-MM-DD/parquet/ticks
GET  /v1/sessions/YYYY-MM-DD/parquet/depth
GET  /v1/sessions/YYYY-MM-DD/parquet/summary_1m
GET  /v1/sessions/YYYY-MM-DD/parquet/feed_events
GET  /v1/sessions/YYYY-MM-DD/parquet/session_meta
POST /v1/sessions/YYYY-MM-DD/snapshot             live DB की consistent SQLite backup
GET  /v1/sessions/YYYY-MM-DD/snapshot
```

Pagination: response का `next_after` अगली request में दें। पूर्ण दिन के करोड़ों JSON rows न खींचें; तीन verified Parquet files लें।

## भविष्य में remote/third server

अभी API `127.0.0.1:8787` पर है और internet से उपलब्ध नहीं। Third server आने पर WireGuard लगाकर API को केवल private IP
(जैसे `10.20.0.1`) पर bind करें। Bearer token को plain public HTTP पर कभी न भेजें। HTTPS या WireGuard अनिवार्य है।

## Daily finalization

15:45 job:

1. Recorder lock check + SQLite backup
2. Standalone SQLite `integrity_check`
3. Tick/depth/summary row counts
4. Ticks, depth, summary, feed events और session metadata को chunked Parquet + Zstd-6 में export
5. Parquet row-count reopen validation
6. DB और तीनों Parquet files के SHA-256
7. सभी artifacts तैयार होने के बाद manifest atomic publish

चलती WAL database को सीधे copy न करें। Live copy के लिए API snapshot endpoint SQLite backup API इस्तेमाल करता है।

## Tests

```bash
python -m pip install -r full_depth_platform/requirements.txt
pytest -q full_depth_platform/tests
```

Tests event-ID join, five-level normalization, 1-minute summary, API auth/pagination/snapshot/Parquet download,
SQLite atomic finalization और Parquet row counts/checksums जाँचते हैं।

## Uninstall (data नहीं मिटता)

```bash
sudo bash full_depth_platform/deploy/uninstall.sh kotak
sudo bash full_depth_platform/deploy/uninstall.sh angel
```

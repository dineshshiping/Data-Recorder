# Data-Recorder

Kotak Neo, Angel One और OpenAlgo के लिए NSE market-data recorder। हर broker अपने server पर चलता है। Live feed का हर
packet रोज़ की एक SQLite file में बिना नुकसान के लिखा जाता है, और दिन के अंत में वही data checksum-verified Parquet
files बनता है।

| हिस्सा | क्या मिलता है |
|---|---|
| Live data | हर packet का tick, five-level depth, circuit limits, one-minute summaries और feed events |
| दिन के अंत में | Integrity-checked SQLite, छह Parquet/Zstd files और SHA-256 manifest |
| Retention | 5 दिन बाद SQLite हटती है, पर केवल तब जब उसके सारे artifacts verify हों |
| साथ में | Official NSE EQ EOD (delivery सहित), और Upstox या Angel One से पुराना daily/1-minute इतिहास |
| Access | Bearer token वाली read-only HTTP API, केवल loopback या WireGuard पर |
| निगरानी | Telegram पर रोज़ की report, feed चुप होने का alert और failed service का alert |

यह repository केवल data record करती है। इसमें strategy, scanner, backtest, signal या order भेजने वाला कोई code नहीं है।
API की पूरी जानकारी [API.md](API.md) में है। Server पर `GET /v1/help` और `GET /docs` भी हैं।

## Architecture

```text
Kotak recorder server                 Angel recorder server
Kotak Neo WebSocket                   Angel SmartWebSocketV2
        │                                      │
        ▼                                      ▼
SQLite (WAL), एक file प्रति दिन        SQLite (WAL), एक file प्रति दिन
ticks, depth, bands, summaries        ticks, depth, bands, summaries
NSE EQ EOD                            NSE EQ EOD
Parquet/Zstd-6 archive                Parquet/Zstd-6 archive
Read-only API :8787                   Read-only API :8787
Telegram alerts                       Telegram alerts
        │                                      │
        └──────────── WireGuard ───────────────┘
                              │
                              ▼
                       consumer server
              हर source के अलग cursors + local storage
```

Recorder servers source of truth हैं। Consumer server API से pages लेता है, उन्हें अपने database में commit करता है, और
उसके बाद ही cursor आगे बढ़ाता है। Delivery at-least-once है, इसलिए दोबारा आई rows अपनी key से deduplicate होती हैं।
OpenAlgo तीसरे source की तरह अलग server या instance पर चलता है।

## Data

हर source और trading day की एक SQLite file बनती है, जैसे `kotak_full_2026-12-25.db`।

| Table | एक row |
|---|---|
| `ticks` | एक accepted packet: LTP, cumulative volume, ATP, best bid/ask, OI, previous close, day high/low, `last_traded_qty` |
| `depth5` | उसी packet की five-level book: हर level का price, quantity, orders, साथ में exchange time, sequence और `book_valid` |
| `price_bands` | Circuit limits: हर symbol का पहला valid band, फिर केवल असली बदलाव |
| `depth_summary_1m` | एक symbol का बंद minute: OHLC, VWAP, spread, book value, imbalance, aggressor estimate, coverage |
| `feed_events` | Connect, disconnect, reconnect, restart gap, stale feed, warnings, errors, session end |
| `session_meta` | Source, date, counts, depth coverage, finalize status |

`ticks.id` पूरे session की event ID है। `depth5.event_id` और `price_bands.event_id` उसी tick की ID रखते हैं।

### Recording के नियम

- **Lossless:** हर accepted packet एक tick row बनता है। Parquet में SQLite की values बिना बदलाव जाती हैं।
- **Book जैसी आई वैसी:** crossed, one-sided या malformed book न हटाई जाती है, न ठीक की जाती है। वह `book_valid=0` के साथ
  रहती है और spread, liquidity या aggressor की गणना में नहीं आती। Book valid तब है जब हर price finite हो, खाली
  (zero-price) level पर quantity न हो, खाली level किसी भरे level से ऊपर न हो, और best bid < best ask हो।
- **Partial packet:** जो field packet में नहीं आया, वह उसी symbol की पिछली value से भरता है। Cumulative volume कभी पीछे
  नहीं जाता।
- **`last_traded_qty`:** केवल उसी packet की last trade quantity। यह पिछले packet से कभी नहीं भरी जाती। Field न आए या
  गलत हो तो `NULL`, और INDEX में हमेशा `NULL`। यह Delta-V नहीं है; दो packets के बीच का volume `cum_vol` के अंतर से लें।
- **Gap के बाद:** disconnect या restart के बाद पुराना quote या depth तब तक इस्तेमाल नहीं होता जब तक नई valid two-sided
  book न आए।

### खराब values

Broker से आई हर value store होने से पहले जाँची जाती है:

| Value | व्यवहार |
|---|---|
| Time, LTP, volume या OI पढ़ने लायक न हो (NaN, infinity, SQLite की सीमा से बड़ा) | Packet store नहीं होता |
| LTP शून्य या negative, या volume या OI negative | Packet store नहीं होता |
| ATP, bid/ask, previous close या day high/low खराब हो | Tick रहता है, वह value `0` ("नहीं आया") बनती है |
| Depth खराब हो | Tick बिना depth के रहता है |
| Circuit limit खाली, गलत या boolean हो | Tick और depth रहते हैं; उस packet से `price_bands` में कोई row नहीं बनती |

NaN, infinity या negative OI जैसी value किसी symbol की पिछली-value state में कभी नहीं जाती, इसलिए एक खराब packet आगे के
packets को खराब नहीं करता। पहले 20 खराब packets `FEED_WARNING` में अलग-अलग दर्ज होते हैं; उससे ज़्यादा हों तो session
बंद होने पर कुल गिनती भी लिखी जाती है। एक खराब packet बाकी data की writing नहीं रोकता।

### Circuit limits (`price_bands`)

- हर `(segment, symbol)` का पहला valid band `reason=session_start` से, और फिर हर असली बदलाव `reason=changed` से लिखा
  जाता है। हर packet पर row नहीं बनती, इसलिए file size पर लगभग कोई असर नहीं।
- `0`, खाली, negative, non-finite, आधे paise से छोटा, या उल्टा band (`upper <= lower`) "नहीं भेजा" माना जाता है, बदलाव
  नहीं।
- तुलना integer paise में होती है, इसलिए float की छोटी गड़बड़ी नई row नहीं बनाती।
- INDEX के bands नहीं होते। CASH और FUT के bands अलग रहते हैं।
- Recorder restart पर हर symbol का आखिरी band DB से पढ़ा जाता है, इसलिए वही band दोबारा नहीं लिखा जाता।
- Source: Kotak `upper/lower_circuit_limit`; Angel SNAP_QUOTE `upper/lower_circuit_limit` (paise में, 100 से भाग);
  OpenAlgo में broker plugin के fields। पुराने दिनों के circuit limits किसी broker history से नहीं मिलते।

### One-minute summary

Summary केवल बंद और immutable minutes publish करता है। Writer एक watermark (`closed_before`) रखता है। किसी नए minute का
पहला packet, या idle clock, पिछले minute के **सभी symbols** एक transaction में बंद करता है और उसी transaction में
watermark बढ़ाता है। API केवल `minute_ts < closed_before` rows देती है, इसलिए cursor के पीछे कोई row बाद में नहीं जुड़ती
और published row restart पर नहीं बदलती।

- Crash या restart के बाद केवल खुले minutes raw rows से दोबारा बनते हैं।
- Receive clock पीछे जाए तो भी published minute नहीं खुलता; raw tick अपना असली timestamp रखता है।
- `missing_data_flag=1` का अर्थ: disconnect या restart gap, कोई packet नहीं, या (INDEX छोड़कर) 45 seconds से कम
  valid-book observation।

Summaries सुविधा के लिए हैं। Authoritative data raw ticks और depth हैं।

### पुरानी session files

LTQ और circuit limits से पहले बनी session file (schema 1) recorder या finalize के खोलते ही upgrade होती है:
`last_traded_qty` column और `price_bands` table जुड़ते हैं, कोई मौजूदा row नहीं बदलती। Upgrade उसी trading day पर हो तो
`SCHEMA_MIGRATED` feed event बताता है कि LTQ और bands किस समय से record होने लगे।

## रोज़ का schedule (Asia/Kolkata)

| समय | Unit | काम |
|---|---|---|
| 08:58 Mon–Fri, या boot के 2 मिनट बाद | recorder | Login, subscribe, recording शुरू |
| 09:15 | recorder | Market open; feed की चुप्पी यहीं से गिनी जाती है |
| 09:00–15:55, हर 5 मिनट | watch | Market hours में feed चुप हो तो Telegram alert, वापस आने पर message |
| 15:35 | recorder | Queue खाली करके session बंद |
| 15:45 | finalize | Integrity check, standalone SQLite, छह Parquet files, SHA-256 manifest |
| 16:00 | report | Telegram पर दिन की report |
| 16:15 | archive | 5 दिन से पुरानी verified SQLite हटती है |
| 18:45 और 20:15 | EOD | NSE EQ bhavcopy sync (दूसरा run देर से आई file के लिए) |

```text
Live packets
  -> SQLite WAL (synchronous=FULL)
  -> closed-minute summaries
  -> 15:45: standalone integrity-checked SQLite (rollback-journal mode, कोई -wal/-shm नहीं)
  -> छह Parquet/Zstd-6 files: ticks, depth, summary_1m, feed_events, session_meta, price_bands
  -> manifest (row counts, sizes, SHA-256), सबसे आखिर में atomic तरीके से
  -> 5 दिन बाद verified retention cleanup
```

Archive SQLite तभी हटाता है जब manifest की हर file का size और SHA-256 मिल जाए। जिस DB में `price_bands` table है, उसकी
`price_bands` Parquet भी ज़रूरी है। Manifest पढ़ा न जा सके या उसकी कोई entry गलत हो तो वह SQLite रखी जाती है और बाकी
sessions का archive चलता रहता है।

Weekend, `data/nse_holidays.txt` की छुट्टी, या shutdown time के बाद start होने पर recorder बिना login किए बंद हो जाता है।

## Repository files

```text
README.md            setup, architecture और operations
API.md               API और consumer reference
requirements.txt     hash-locked dependency tree
.env.example         .env का template
.gitignore
recorder_common.py   recorders का साझा हिस्सा: settings, login safety, symbol list, feed base class, run loop
kotak_recorder.py    Kotak Neo: login, scrip master, socket और packet parsing
angel_recorder.py    Angel One: login, scrip master, socket और packet parsing
openalgo.py          OpenAlgo recorder
data_server.py       storage, summaries, Parquet, finalize, archive और API
eod_loader.py        NSE EQ EOD loader
telegram_notify.py   Telegram report, feed watch और failure alerts
history_common.py    broker-independent historical downloader (resume, rate limit, storage, export, service)
upstox_history.py    Upstox module for history_common (public daily + intraday candles)
angelone_history.py  Angel One module for history_common
install.sh           systemd install, status, uninstall
test_platform.py     offline test suite
```

Credentials, API tokens, databases, WAL/SHM files, snapshots, Parquet files और logs Git में नहीं जाते (`.gitignore`)।

## Installation

### ज़रूरतें

- Linux और systemd, सही time sync के साथ
- Python 3.11+ और काम करता `python3 -m venv`
- `setpriv` (util-linux); WireGuard address पर bind करना हो तो `iproute2`
- Repository का owner एक अलग non-root account हो, और path में space न हो
- Broker credentials केवल local `.env` में

Installer root-owned repository मना करता है, और recorder चल रहा हो तो virtualenv छूने से पहले रुक जाता है।
Dependencies `pip --require-hashes` से repository owner के रूप में install होती हैं। `requirements.txt` पूरे tree
(47 packages; numpy के दो Python-version pins) का version और file SHA-256 तय करता है। Install के बाद virtualenv root का
हो जाता है, ताकि service account उसे बदल न सके। Services `UMask=0027` और read-only system के साथ चलती हैं; `data/`,
`logs/` और recordings directories mode `0750` हैं।

### Setup

```bash
git clone https://github.com/dineshshiping/Data-Recorder.git
cd Data-Recorder
cp .env.example .env
chmod 600 .env
nano .env
```

`.env` में केवल उस broker की details भरें जो यह server record करेगा। Credentials chat, logs या GitHub में न डालें।
`data/nse_holidays.txt` में NSE की official छुट्टियाँ `YYYY-MM-DD` में, एक line में एक, भरें; `#` के बाद comment लिख
सकते हैं। `.env` और holiday file UTF-8 में हों; शुरुआत का BOM अपने-आप हट जाता है।

### Kotak server

```dotenv
KOTAK_CONSUMER_KEY=
KOTAK_MOBILE_NUMBER=+91...
KOTAK_UCC=
KOTAK_MPIN=
KOTAK_TOTP_SECRET=
```

```bash
sudo bash install.sh install kotak --replace-old
sudo bash install.sh status kotak
```

- Kotak SDK अपनी log file नहीं लिखता; उसकी censored warnings केवल journald में जाती हैं।
- Scrip master की किसी row की expiry पढ़ने लायक न हो तो केवल वह row छूटती है; बाकी futures subscribe होते हैं।

### Angel server

```dotenv
ANGEL_API_KEY=
ANGEL_CLIENT_CODE=
ANGEL_PIN=
ANGEL_TOTP_SECRET=
```

```bash
sudo bash install.sh install angel --replace-old
sudo bash install.sh status angel
```

Angel SmartAPI SDK की दो असुरक्षित defaults यहाँ बंद हैं:

- SDK feed WebSocket बिना certificate check (`CERT_NONE`) खोलता है। Recorder वही connection certifi chain और hostname
  verification के साथ खोलता है, क्योंकि उसमें JWT, API key, client code और feed token जाते हैं।
- SDK failed requests पर PIN, TOTP और API key अपनी log file में लिखता है। Recorder हर SDK object बनने के बाद वह file
  handler हटाता है और SDK logging `CRITICAL` पर रखता है।

### OpenAlgo server

OpenAlgo में broker configure और login करने के बाद:

```dotenv
OPENALGO_API_KEY=
OPENALGO_WS_URL=ws://127.0.0.1:8765
OPENALGO_INSTRUMENTS_FILE=
```

```bash
sudo bash install.sh install openalgo --replace-old
sudo bash install.sh status openalgo
```

- Plain `ws://` केवल `127.0.0.1`/`::1` पर चलता है। Remote OpenAlgo के लिए certificate-verified `wss://` ज़रूरी है।
- `OPENALGO_INSTRUMENTS_FILE` एक optional CSV है (`exchange,symbol,segment`)। Rows `(segment, symbol)` से पहचानी जाती
  हैं, इसलिए एक symbol दो exchanges पर हो तो अलग segment दें (जैसे `CASH` और `BSE_CASH`), नहीं तो recorder start नहीं
  होता। Depth row के `token` में exchange रहता है (`NSE:SBIN`)।
- CSV न हो तो Nifty 200 cash subscribe होता है। List हर सात दिन refresh होती है। नई list तभी cache बनती है जब उसमें
  कम-से-कम 150 symbols हों और कोई खराब byte न हो; refresh fail हो तो पिछली valid list चलती है।
- `{"status":"error"}` frame, अधूरा या गलत subscription acknowledgement connection failure माना जाता है; कारण
  `FEED_ERROR` या `SUBSCRIPTION_ERROR` में दिखता है। Acknowledgement का इंतज़ार आखिरी subscribe batch भेजने के बाद से
  गिना जाता है।
- Market hours में subscribed feed `OPENALGO_STALE_SEC` (default 30 s) तक चुप रहे तो `STALE_FEED` लिखकर reconnect होता
  है। चुप्पी आखिरी packet, connect और 09:15 market open में से सबसे बाद वाले समय से गिनी जाती है, इसलिए 08:58 का connect
  09:15 पर stale नहीं माना जाता।
- JSON object के अलावा कोई भी message (`[]`, `null`, number) `FEED_WARNING` बनकर छूट जाता है।
- हर broker plugin पूरी five-level depth, LTQ या circuit limits नहीं देता; जो field नहीं आता, वह record नहीं होता।

References: [OpenAlgo brokers](https://docs.openalgo.in/connect-brokers/brokers),
[OpenAlgo WebSockets](https://docs.openalgo.in/api-documentation/v1/websockets)

### Telegram updates

`telegram_notify.py` तीन तरह के messages भेजता है:

| Message | कब |
|---|---|
| दिन की report | 16:00 IST: ticks, symbols, depth coverage, circuit bands, disconnects और gap, restarts, warnings, Parquet files, latest EOD, free disk |
| Feed silent alert | Market hours में `TELEGRAM_STALE_SEC` (default 300 s) तक कोई tick न आए; वापस आने पर "recording again" |
| Failure alert | Recorder, API, finalize, archive या EOD service fail हो (systemd `OnFailure=`), ठीक करने की command के साथ |

- Trading day पर recording file न मिले तो report alert देती है। Weekend और listed छुट्टियों पर चुप रहती है।
- Report में "finalized" और ✅ तभी आता है जब manifest publish हो चुका हो और उसकी हर Parquet file disk पर सही size के साथ
  हो। Archived session की कोई Parquet file गायब या बदली हो, या manifest पढ़ा न जा सके, तो report ❌ से शुरू होती है।
- Server 16:00 पर बंद था तो timer अगली बार चलने पर पिछले trading day की report भेजता है।
- Telegram rate limit (HTTP 429) पर `retry_after` जितना रुककर दोबारा कोशिश होती है; यह value न हो या पढ़ी न जा सके तो
  5 seconds।
- Messages में केवल counts और समय होते हैं। Bot token कभी print या log नहीं होता। Script केवल local files पढ़ता है।

Setup:

1. Telegram में `@BotFather` से bot बनाएँ और token लें।
2. Bot को एक message भेजें, फिर `https://api.telegram.org/bot<token>/getUpdates` खोलकर `chat.id` लें।
3. `.env` में भरें:

   ```dotenv
   TELEGRAM_BOT_TOKEN=
   TELEGRAM_CHAT_ID=
   TELEGRAM_STALE_SEC=300
   ```

4. जाँचें:

   ```bash
   venv/bin/python telegram_notify.py test
   venv/bin/python telegram_notify.py report --date 2026-12-24
   ```

Installer Telegram units हमेशा बनाता है। Token न हो तो वे कुछ नहीं भेजते और सफल exit करते हैं, इसलिए token बाद में जोड़ने
पर reinstall की ज़रूरत नहीं।

### Consumer server के लिए WireGuard

```text
consumer server         10.20.0.1
Kotak recorder server   10.20.0.2
Angel recorder server   10.20.0.3
```

हर recorder की `.env` में उसका अपना WireGuard address लिखें (Kotak पर `DATA_API_HOST=10.20.0.2`, Angel पर
`DATA_API_HOST=10.20.0.3`) और installer दोबारा चलाएँ। Installer address को local WireGuard interface पर जाँचता है;
wildcard, public और LAN address मना करता है; API restart करता है और उसके active होने की पुष्टि करता है। Value में quotes,
inline comment या Windows line ending हों तो भी वह सही पढ़ी जाती है।

```bash
sudo ufw allow in on wg0 from 10.20.0.1 to any port 8787 proto tcp
```

Boot पर WireGuard interface देर से आए तो API service हर 5 seconds पर दोबारा start होती है और interface आते ही चल पड़ती
है। Uvicorn को public interface पर bind न करें। WireGuard के बाहर access चाहिए तो HTTPS/mTLS reverse proxy लगाएँ।

### Optional settings

ये values `.env` में डाल सकते हैं; ज़्यादातर servers पर defaults ही ठीक हैं।

| Variable | Default | काम |
|---|---:|---|
| `DATA_API_HOST` | `127.0.0.1` | API bind address (loopback या exact WireGuard address) |
| `API_MAX_ROWS` | `50000` | एक page की अधिकतम rows |
| `API_STALE_TICK_SEC` | `120` | `/v1/health` कितनी पुरानी tick पर `stale` कहे |
| `API_MAX_DOWNLOAD_BYTES` | 20 GiB | Download की size limit |
| `API_MAX_CONCURRENT_DOWNLOADS` | `2` | एक साथ चलने वाले downloads |
| `FULL_DEPTH_SHUTDOWN_TIME` | `15:35` | Recorder session बंद करने का समय |
| `DEPTH_FLUSH_ROWS` / `DEPTH_FLUSH_SEC` | `1000` / `2` | SQLite commit कितनी rows या seconds पर |
| `DEPTH_QUEUE_MAX` | `200000` | Event queue की क्षमता; भरने पर service fail होती है |
| `DEPTH_CONNECT_MAX_ATTEMPTS` | `10` | Kotak/Angel connect और reconnect attempts |
| `KOTAK_FUT_DEPTH` | `1` | `1` पर Kotak futures की depth भी subscribe होती है |
| `OPENALGO_STALE_SEC` | `30` | OpenAlgo feed कितनी चुप्पी पर reconnect हो |
| `OPENALGO_AUTH_TIMEOUT_SEC` | `20` | OpenAlgo authentication और subscription ack का इंतज़ार |
| `OPENALGO_CONNECT_MAX_ATTEMPTS` | `10` | OpenAlgo connect attempts |
| `SUMMARY_IDLE_GRACE_SEC` | `40` | चुप feed में minute कितनी देर बाद publish हो |
| `EOD_MIN_EQ_ROWS` | `1500` | एक EOD session की न्यूनतम rows |
| `EOD_TODAY_DEADLINE` | `20:00` | इस IST समय से पहले आज की bhavcopy न मिले तो failure नहीं (अभी publish नहीं हुई) |

### नया broker जोड़ना

Recorder की सारी सुरक्षा `recorder_common.py` में एक जगह है: market hours, partial packet का carry-forward, खराब values को
आगे न ले जाना, LTQ और circuit limits को carry न करना, bounded queue, reconnect और DISCONNECT/RECONNECT events, login
refusal पर exit 78, holiday जाँच और रोज़ का run loop। नए broker की file (जैसे `xyz_recorder.py`) में केवल ये चार चीज़ें
लिखनी होती हैं:

1. **Login:** `.env` keys (`read_credentials`) और एक login function। Broker credentials refuse करे तो
   `refusal(message, broker_text)` raise करें, और पूरा login `login("XYZ", env, attempt)` से चलाएँ। यह अधिकतम दो
   कोशिशें करता है और errors में secrets छिपाता है।
2. **Instruments:** broker के scrip master से `cash` (symbol → token) और `futures()` (symbol → `[(expiry, token)]`)
   बनाकर `instrument_rows(...)` को दें, और `load_symbol_maps(cache_path, fetch_rows)` से रोज़ का cache पाएँ।
3. **Feed:** `BrokerFeed` का subclass, जिसमें `BROKER` नाम और `_login()`, `_connect(on_ready)`, `_close_ws()`,
   `_is_dead()` हों। ज़रूरत हो तो `_heartbeat()`, `_before_start()` और `_shutdown()` भी।
4. **Packet:** हर packet को `handle_packet()` के अंदर parse करें, tick fields (`ltp`, `cum_vol`, `atp`, `best_bid`,
   `best_ask`, `oi`, `prev_close`, `day_high`, `day_low`; जो न आए वह `None`) बनाएँ और
   `emit_tick(key, info, ts, new, extras, depth)` बुलाएँ। `extras` में LTQ और circuit limits, और `depth` में
   `make_depth(...)` बनाने वाला function दें।

`main()` में केवल `run_recorder("XYZ", "XYZ", get_authenticated_client, symbol_maps, XyzFeed)` रहता है। फिर `install.sh`
में source का नाम और `.env.example` में keys जोड़ें। `kotak_recorder.py` (asyncio SDK) और `angel_recorder.py` (thread
वाला WebSocket) दो पूरे उदाहरण हैं।

## API quick start

Installer हर source का अलग 64-hex token `/etc/data-recorder-SOURCE.env` में रखता है; reinstall पर वही token रहता है।
Consumer server पर token secret store या mode-0600 file में रखें।

```bash
export BASE=http://10.20.0.2:8787
export TOKEN='<kotak-token>'

curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/health"
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/price-bands?date=2026-12-25"
```

सभी endpoints, fields, cursors, errors, downloads और consumer लिखने का तरीका [API.md](API.md) में है।

## NSE EOD

`eod_loader.py` official NSE `sec_bhavdata_full` से हर `SERIES=EQ` row लेता है: OHLC, traded quantity, delivery quantity
और delivery percent। Session तभी complete माना जाता है जब:

- columns और requested date सही हों, और कोई symbol दोबारा न हो;
- OHLC finite और positive हो, low ≤ open, close ≤ high हो; volume और delivery quantity finite और negative न हों;
  delivery quantity traded quantity से ज़्यादा न हो; delivery percent `0..100` हो;
- कम-से-कम 1,500 rows हों; अगले verified session की rows के 98% से कम न हों; और सबसे नए दिन के लिए पिछले verified
  session की rows के 90% से कम न हों;
- stored row count verification record से बिल्कुल मिले।

एक भी row गलत हो तो पूरी file reject होती है; आधा session कभी save नहीं होता। जो weekday holiday list में नहीं है, उसका
missing bhavcopy छुट्टी नहीं माना जाता। Verification न मिले तो `/v1/eod` HTTP `409` देता है। EOD database
rollback-journal mode में है, क्योंकि sandboxed API उसे ऐसी directory से read-only खोलती है जहाँ `-shm` नहीं बन सकती।

```bash
venv/bin/python eod_loader.py                  # हाल के 21 sessions
venv/bin/python eod_loader.py --sessions 500   # लंबा backfill
```

Consumer server पर एक source का EOD primary और दूसरे का comparison/failover रखें। दोनों `/v1/eod/health` पर `status=ok`
और एक ही latest date दिखाएँ।

## पुराना इतिहास: broker से historical candles

`history_common.py` एक broker-independent downloader है। हर broker की अपनी छोटी file है, जिसमें सिर्फ़ उस broker का
login, instrument list, candle request, errors और rate limit है:

| File | Broker | Login | ज़रूरत |
|---|---|---|---|
| `upstox_history.py` | Upstox | नहीं (public API) | Python 3.9+, सिर्फ़ standard library (Parquet export के लिए `venv`) |
| `angelone_history.py` | Angel One SmartAPI | `.env` से, TOTP के साथ | `venv` (SmartAPI SDK); futures/options में OI नहीं आता (API नहीं देती) |

Download, रुकने पर वहीं से आगे चलना, retry, दोबारा login, storage, stats, Parquet export और systemd service सब brokers के
लिए एक जैसे हैं, और हर broker की commands भी एक जैसी हैं।

### Commands

```bash
python3 upstox_history.py run --groups equity index futures             # Nifty 200, 10 indices, सभी futures
venv/bin/python angelone_history.py run --groups equity --index "NIFTY 200"
venv/bin/python angelone_history.py run --symbols RELIANCE TCS --timeframe 1d
python3 upstox_history.py search "nifty 2"                              # symbol, index या contract ढूँढें
python3 upstox_history.py stats                                         # क्या भरा है, gaps, failing chunks
python3 upstox_history.py run --groups equity index --refetch-gaps      # जिन दिनों का minute data नहीं मिला
venv/bin/python upstox_history.py export --timeframe 1m                 # Parquet, एक file प्रति instrument
python3 history_common.py --broker angelone stats                       # वही commands, common launcher से
```

| Option | अर्थ |
|---|---|
| `--groups` | `equity` = Nifty 200 (या `--symbols-file`), `index` = broker की 10 मुख्य indices, `futures`, `idxopt` (NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50 के options), `stkopt` (stock options) |
| `--symbols`, `--index` | कोई भी share या index, नाम से; `--exchange` (default `NSE`) shares का exchange |
| `--timeframe` | `1m` (default), `3m`, `5m`, `10m`, `15m`, `30m`, `1h`, `1d`; intraday run के साथ daily candles भी आती हैं |
| `--from YYYY-MM-DD` | इससे पुराना कुछ नहीं माँगा जाता (default: broker के पास जितना है) |
| `--limit N` | हर group के पहले N instruments (test के लिए) |

### Download कैसे होता है

- **Daily पहले:** intraday run में पहले daily candles आती हैं। उनसे instrument का पहला trading day पता चलता है, इसलिए
  उससे पुराना intraday data नहीं माँगा जाता (नए listing और derivatives)।
- **पीछे की ओर:** आज से पीछे जाते हुए एक-एक window माँगी जाती है। Window broker की सीमा जितनी है: Angel 1-minute के लिए
  30 दिन, Upstox 1-minute के लिए एक calendar month, daily के लिए Upstox में 10 साल और Angel में 2,000 दिन। लगातार 365 दिन
  तक कोई candle न आए तो माना जाता है कि broker के पास उससे पुराना data नहीं है।
- **Final कब:** सबसे नया settled session वह है जो 15:45 IST के बाद पूरा माना जाता है। Window final है जब उसका आखिरी
  trading day इस session से पुराना हो, या यही session हो और उस दिन की candles answer में हों। Expiry की शाम intraday
  answer मिलने पर भी window final होती है। Final window दोबारा कभी नहीं माँगी जाती; खुली window अगली बार market बंद
  होने के बाद पूरी होती है। Expiry की शाम intraday call fail हो तो window उसी शाम के अगले run में दोबारा माँगी जाती है।
- **रुकने पर आगे से:** हर window अपनी progress row के साथ एक transaction में save होती है। Ctrl+C, crash, reboot या बिजली
  जाने के बाद वही command चलाएँ; जो पूरा है वह दोबारा नहीं आता। पिछला run बिना किसी failed window के पूरा हुआ हो और नया
  session न हो (weekend या छुट्टी), तो run कोई candle request भेजे बिना खत्म हो जाता है (Upstox सिर्फ़ holiday list
  पढ़ता है)। आधी रात पार करने वाला run अपने शुरू होने वाले दिन पर ही रहता है।
- **Derivatives:** expired contracts broker की list से हट जाते हैं, इसलिए सबसे पहले expire होने वाले contracts पहले लिए
  जाते हैं। Expiry की शाम आखिरी session intraday endpoint से भी लिया जाता है (Upstox)। एक exchange token दोबारा इस्तेमाल हो
  सकता है, इसलिए हर contract exchange + token + expiry से पहचाना जाता है। Derivative की daily candles पहली बार दिखने पर और
  expiry की शाम ली जाती हैं; Upstox में stock options की expiry शाम वाली daily refresh नहीं होती, क्योंकि हर रात लगभग
  37,000 requests rate limit में नहीं आतीं।
- **Holidays:** `data/nse_holidays.txt` और broker की अपनी list (Upstox की public holiday API)।

### Rate limit और errors

हर broker की अपनी limit है, और हर run में उसका अपना limiter। Requests बराबर दूरी पर जाती हैं, ताकि कोई window अचानक
न भरे।

| Broker | Default | Broker की सीमा | `.env` से बदलना |
|---|---|---|---|
| Upstox | 3/second, 60/minute, 1,850/30 minute | 50/second, 500/minute, 2,000/30 minute | `UPSTOX_HISTORY_RATE_LIMIT=1:3,60:60,1800:1850` |
| Angel One | 2/second, 150/minute, 4,500/hour | 3/second, 180/minute, 5,000/hour | `ANGELONE_HISTORY_RATE_LIMIT=1:2,60:150,3600:4500` |

`<BROKER>_HISTORY_MIN_GAP_SEC` से दो requests के बीच का कम-से-कम समय भी तय कर सकते हैं।

Broker अक्सर अपनी लिखी सीमा से पहले ही "too many requests" देता है (Angel One cloud या shared IP पर ख़ासकर)। हर ऐसे answer
पर limiter requests के बीच का अतिरिक्त समय दोगुना करता है (ज़्यादा से ज़्यादा 30 seconds), और सफल requests के साथ उसे धीरे-धीरे
वापस घटाता है। हर retry log में `[retry] ... waiting 10s (2/8)` दिखता है, ताकि रुका हुआ process अटका हुआ न लगे।

Angel One के लिए `.env` में `ANGELONE_HISTORY_MIN_GAP_SEC=1.5` ज़रूर रखें (`.env.example` में यह पहले से है)। इसके बिना
requests के बीच 0.8 seconds रहते हैं, और Angel One cloud server या shared IP पर इतनी रफ़्तार अक्सर रोक देता है।

- Rate limit (`Retry-After` सहित), network error, timeout, टूटा answer और server error पर 8 बार तक रुककर दोबारा कोशिश।
- Session खत्म होने पर दोबारा login (एक run में अधिकतम 10 बार)।
- गलत PIN या TOTP पर दो कोशिशों के बाद exit 78, ताकि account lock न हो; service भी अपने-आप restart नहीं होती।
- जो window fail हो, वह `errors` में दर्ज होकर अगले run में फिर माँगी जाती है। एक instrument की लगातार 5 windows fail हों
  तो वह अगले run के लिए छोड़ दिया जाता है; कुल लगातार 50 failures पर run exit code 4 से रुकता है।
- 20 मिनट तक कोई request पूरी न हो तो watchdog process को restart करता है। 5 GB से कम disk हो तो network छूने से पहले exit
  code 2। एक database पर एक ही run (lock file, exit code 3)।

### Files और database

हर broker की हर file उसके अपने folder में रहती है, और database किसी दूसरे broker के नाम से खुलने से मना करता है:

```text
history/upstox/upstox_history.db         candles, instruments, progress, errors, downloads
history/upstox/instruments.json          आखिरी सही instrument list (हर run नई लेता है, fail हो तो यही)
history/upstox/parquet/1m/NSE_TCS.parquet + manifest.json (rows, SHA-256)
history/angelone/angelone_history.db     Angel One का सब कुछ, अलग
```

| Table / view | क्या है |
|---|---|
| `instruments` | broker, exchange, symbol, kind (`EQ`, `INDEX`, `FUT`, `CE`, `PE`), broker token, expiry, underlying, strike, lot size, पहली और आखिरी बार कब देखा |
| `candles` | instrument, timeframe, समय, OHLCV, OI और download का समय; `(instrument, timeframe, ts)` primary key है, इसलिए कोई row दो बार नहीं बनती |
| `progress` | हर window की rows, rejected candles, final या नहीं, कब download हुई |
| `errors`, `downloads` | fail हुई windows; हर run का समय, status (`done`, `stopped`, `failed`, `interrupted` = बीच में kill हुआ), requests और candles |
| `v_candles`, `v_coverage` | हर candle broker, exchange, symbol, expiry और IST समय के साथ; हर instrument का पहला और आखिरी candle |

Broker का नाम हर candle row में दोहराने के बजाय `instruments` और database के `meta` में है, क्योंकि 20 करोड़ rows पर यह
लगभग 2 GB बढ़ा देता; `v_candles` और Parquet files में हर row के साथ broker का नाम आता है। गलत candle (शून्य या negative
price, negative volume या OI, window के बाहर का समय, या high/low जो open/close से एक tick, ₹0.05, से ज़्यादा उल्टे हों) store
नहीं होती और `progress.rejected` में गिनी जाती है। एक tick तक की गड़बड़ी broker की rounding है; ऐसी candle जैसी आई वैसी रहती है।
Upstox volume और OI को 32-bit संख्या में भेजता है, इसलिए 2,147,483,647 से बड़ी संख्या (जैसे IDEA की किसी दिन की volume)
negative होकर आती है; Upstox module उसमें 2³² जोड़कर असली संख्या store करता है, download और `import-legacy` दोनों में।
Intraday OI 4,294,967,296 से भी ऊपर जाए (IDEA FUT 29 DEC 26: 6.45 अरब), तो वह दोबारा wrap होता है; तब उसी दिन की daily OI
(जो Upstox सही देता है) से 2³² के पूरे कदम जोड़े जाते हैं, ताकि minute OI उस दिन की daily OI के पास आए। इसके लिए जिस
derivative की OI 1 अरब से ऊपर पहुँचे, उसकी daily candles हर रात दोबारा ली जाती हैं (अभी सिर्फ़ IDEA के futures)।

```sql
SELECT ist, open, high, low, close, volume, oi
FROM v_candles
WHERE symbol = 'RELIANCE' AND timeframe = '1m' AND ist >= '2026-12-24'
ORDER BY ist;
```

### Background service

```bash
sudo python3 upstox_history.py install --user datarecorder --groups equity index futures --start
sudo venv/bin/python angelone_history.py --env-prefix SQ4 install --user datarecorder --groups equity --index "NIFTY 200" --python "$PWD/venv/bin/python"
journalctl -u upstox-history -f            # progress और ETA (Angel: angelone-history)
sudo python3 upstox_history.py uninstall   # service हटाता है, data रहता है
```

Install `run` के वही options service में लिखता है, तुरंत background में download शुरू करता है (`--start`) और हर रात
19:00 IST (`--at HH:MM`) का top-up timer लगाता है। `history/<broker>/` केवल `--user` account की होती है। Installer पहले
जाँचता है कि वह account चुने गए Python से script चला सकता है, और symlink या hard link वाले path पर ownership नहीं बदलता।
Service `ProtectSystem=strict` के साथ चलती है और केवल अपने broker folder में लिख सकती है। Angel की service को `.env` पढ़नी
होती है, इसलिए `--user` repository का owner account हो।

### समय और size (Upstox, लगभग 1 request/second)

| Groups | पहला run | Database |
|---|---:|---:|
| `equity` + `index` | ~4 घंटे | ~9 GB |
| `futures` | ~45 मिनट | ~1 GB |
| `idxopt` | ~10 घंटे | ~5–15 GB |
| `stkopt` | ~40 घंटे | ~10–30 GB |

उसके बाद हर trading day की रात हर instrument के लिए एक-दो requests जाती हैं: cash + futures में लगभग 15 मिनट, options
सहित लगभग 12 घंटे। Angel One से Nifty 200 और index का पूरा 1-minute इतिहास लगभग 6–8 घंटे लेता है। कम-से-कम 50 GB free
disk रखें; Parquet export उसी data के SQLite size का लगभग चौथाई या उससे कम होता है।

### पुराने Upstox database से import

पहले का stand-alone Upstox downloader `history/market_history.db` बनाता था। उसका data एक बार नए database में copy करें:

```bash
python3 upstox_history.py import-legacy --from history/market_history.db
python3 upstox_history.py run --groups equity index futures   # सिर्फ़ जो बचा है वही download होता है
```

पुराना downloader भी calendar month और 10 साल की वही windows इस्तेमाल करता था, इसलिए उसकी finished windows भी import होती
हैं और दोबारा download नहीं होतीं। Import पुरानी file सिर्फ़ पढ़ता है, हर instrument अलग transaction में copy करता है
(बीच में रुके तो दोबारा चलाएँ, कुछ duplicate नहीं होता), और गलत candles छोड़कर उनकी window अगले run के लिए खोल देता है।
उतनी free disk चाहिए जितनी पुरानी file है (और 5 GB)। जिस server पर पुरानी `upstox-history` service चलती थी, वहाँ
`history/` उसी service account की है, इसलिए import उसी account से या `sudo -u <account>` से चलाएँ। Database का folder
`--data-dir` से चुना जाता है, और `run` के साथ `--groups` ज़रूरी है।
पुरानी `upstox-history` service लगी हो तो `install` दोबारा चलाएँ।

### दो brokers के data का मिलान

```bash
python3 history_common.py compare angelone upstox --symbols TCS RELIANCE --index "NIFTY 200" --from 2026-12-01
python3 history_common.py compare angelone upstox --groups equity futures --csv diff.csv
```

दोनों brokers के database में जो instruments हैं, उनकी candles minute-दर-minute मिलाई जाती हैं। Shares exchange और
symbol से, futures underlying और expiry से, options उनके साथ type और strike से पहचाने जाते हैं। Indices का नाम हर broker
अलग लिखता है, इसलिए वे `--index` के नाम से (symbol या name) मिलाए जाते हैं।

हर instrument की एक line आती है: कितनी candles दोनों में हैं, कितनी सिर्फ़ एक broker में, कितनों की price
`--price-tolerance` (default ₹0.05, एक tick) से ज़्यादा अलग है, कितनों की volume `--volume-tolerance` (default 1%) से ज़्यादा,
सबसे बड़ा price फ़र्क और कुल volume का फ़र्क। सिर्फ़ वह समय जाँचा जाता है जो दोनों brokers के पास है, इसलिए किसी एक का लंबा
इतिहास "missing" नहीं गिना जाता। `--csv` हर अलग candle दोनों brokers की values के साथ लिखता है।

### नया broker जोड़ना

नई file `<broker>_history.py` (जैसे `fyers_history.py`) बनाएँ, `history_common.HistoryBroker` का subclass लिखें, आखिर में
`BROKER = FyersHistory` और `main()` रखें (जैसे `angelone_history.py` में)। उसमें चाहिए:

1. `name`, `label`, `rate_limit` (`RateLimit(windows=((1, 3), (60, 150)))`), `chunks` (हर timeframe के लिए एक request की
   सीमा, `("days", 30)` या `("months", 1)`), `earliest` और `default_indices`;
2. `login()`: login या दोबारा login; credentials refuse हों तो `LoginRefused`;
3. `instrument_master()`: broker की `Instrument(exchange, symbol, kind, token, name, expiry, underlying, strike, lot_size)`
   list;
4. `fetch(instrument, timeframe, start, end)`: `(ts, open, high, low, close, volume, oi)` candles, और errors को
   `RateLimited`, `TemporaryError`, `SessionExpired` या `PermanentError` में बदलना।

ज़रूरत हो तो `fetch_today()` (expiry शाम का intraday), `holidays()`, `earliest_for()`, `refresh_daily()`,
`add_arguments()` और `add_commands()` भी। `history_common.py` में कुछ नहीं बदलता; नया broker अपने-आप `history/<broker>/` में
अलग data रखता है और `python3 history_common.py --broker <name>` से भी चलता है।

यह data केवल अपने research के लिए है। Broker या NSE का data आगे बाँटना या publish करना उनकी शर्तों के खिलाफ़ है।

## Operations

```bash
sudo bash install.sh status kotak       # timers, service result, API health, EOD health, disk
sudo bash install.sh uninstall kotak    # units हटाता है; recordings और env file रहते हैं
```

Status command token को process arguments में नहीं दिखाता। Data हटाना हो तो वह अलग से, सोच-समझकर करें।

### गड़बड़ी पर व्यवहार

- **Login refuse:** broker credentials की वजह से login refuse करे तो recorder उसी process में दो बार कोशिश करके exit
  code 78 से रुकता है। Credentials की वजह का अर्थ: message में PIN, MPIN, TOTP, OTP, password या credentials पूरा शब्द हो;
  invalid UCC, mobile, consumer key, API key या client code हो; account/user/client locked या blocked हो; या
  unauthorized हो।
  - systemd उसे अपने-आप restart नहीं करता (`RestartPreventExitStatus=78`), और session के बीच reconnect में भी दोबारा
    login नहीं होता, ताकि account lock न हो। Telegram alert आता है।
  - `.env` ठीक करके `sudo systemctl start data-recorder-SOURCE-recorder.service` चलाएँ।
  - Network error, timeout, rate limit, maintenance, firewall block या server error पर सामान्य restart होता है।
  - Login error print करते समय `.env` की हर credential value `***` से छिप जाती है।
- **Feed:** reconnect attempts सीमित हैं। Kotak/Angel reconnect और OpenAlgo stale feed पर DISCONNECT आखिरी tick, आखिरी
  connect और market open में से सबसे बाद वाले समय पर लिखा जाता है, इसलिए gap में pre-open का समय नहीं गिना जाता। Event
  queue भरने पर recorder चुपचाप packets नहीं छोड़ता; service fail होती है।
- **Restart limit:** `StartLimitBurst=3` प्रति 8 घंटे, यानी सुबह का start और दो automatic restarts। Limit पूरी होने पर
  Telegram message `systemctl reset-failed` की command भी देता है।
- **Packet errors:** तीनों recorders में पहले 20 parsing errors `FEED_WARNING` rows में भी दर्ज होती हैं।
- **बीच में बंद होना:** अधूरा minute publish नहीं होता; restart पर वह raw rows और नए packets से बनता है। Restart न भी हो,
  तो 15:45 का finalize खुले minutes को raw rows से बनाकर publish करता है, और `ended_ts` आखिरी packet का समय रखता है।
- **खराब files:** corrupt `.manifest.json` पर health, manifest और download endpoints `409` देते हैं, और `/v1/sessions`
  उस date को `"error": "unreadable: ..."` के साथ दिखाता है। Corrupt snapshot record पर `404` और finalized session की corrupt
  SQLite के download पर `409` आता है। Archive ऐसी session की SQLite रखता है और बाकी sessions पर चलता रहता है।
- **Live copy:** snapshot API इस्तेमाल करें; live `.db`, `-wal`, `-shm` सीधे copy न करें। पूरे दिन के data के लिए
  verified Parquet सबसे अच्छा है।

## Tests

```bash
source venv/bin/activate
pytest -q test_platform.py
```

Suite को network या broker login नहीं चाहिए। यह इन चीज़ों को जाँचती है: storage और depth linkage, खराब packets और
values, summaries और watermark, crash/restart recovery, LTQ और circuit bands, Parquet की exact round trip, finalize और
manifest, archive का fail-closed व्यवहार, API authentication, pagination, snapshots, verified downloads और corrupt files,
recorders का साझा run loop, login refusal, feeds, stale detection, TLS और log suppression, EOD validation, historical
downloader (Upstox और Angel One, resume, rate limit, derivatives, पुराने database का import, service) और Telegram updates
(mocked HTTP और nakli SmartAPI client पर)।

Live broker packets, असली WireGuard/firewall, systemd activation और power-cut जैसी स्थितियाँ deployment के बाद server पर
एक बार ज़रूर जाँचें:

1. Broker login, subscription और live `ticks`, `depth5`, `price_bands` rows।
2. `DATA_API_HOST`, `ufw` का port 8787 rule, और reboot के बाद API service का active होना।
3. `systemctl list-timers` में सारे timers।
4. `venv/bin/python telegram_notify.py test` और `data/nse_holidays.txt` में official छुट्टियाँ।

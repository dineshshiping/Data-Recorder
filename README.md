# Data-Recorder

Kotak Neo, Angel One और OpenAlgo के लिए NSE market-data recorder। हर broker अपने server पर चलता है और live data
बिना नुकसान के रोज़ की एक SQLite file में रखता है। दिन के अंत में वही data checksum-verified Parquet files बनता है।

एक नज़र में:

- **Live data:** हर packet का tick, five-level depth, circuit limits, one-minute summaries और feed events।
- **दिन के अंत में:** integrity-checked SQLite, छह Parquet/Zstd files और SHA-256 manifest; 5 दिन बाद केवल verified होने
  पर SQLite हटती है।
- **साथ में:** official NSE EOD (delivery सहित) और Upstox से पुराना daily/1-minute इतिहास।
- **Access:** bearer token वाली read-only API, केवल loopback या WireGuard पर।
- **निगरानी:** Telegram पर रोज़ की report, feed बंद होने का alert और failed service का alert।

यह repository केवल data record करती है। इसमें strategy, scanner, backtest, signal या order भेजने वाला कोई code नहीं है।
API की पूरी जानकारी **[API.md](API.md)** में है; server पर `GET /v1/help` और `GET /docs` भी हैं।

## Architecture

```text
Kotak recorder server                 Angel recorder server
Kotak WebSocket                       Angel SmartWebSocketV2
        │                                      │
        ▼                                      ▼
SQLite (WAL) per trading day          SQLite (WAL) per trading day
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
           अलग cursors + अपना local storage
```

Recorder servers source of truth हैं। Consumer server API से pages लेता है, उन्हें अपने database में commit करता है और
उसके बाद ही cursor आगे बढ़ाता है। Delivery at-least-once है, इसलिए दोबारा आई rows key से deduplicate होती हैं।
OpenAlgo को अलग server या instance पर तीसरे source की तरह चलाया जा सकता है।

## Data

हर source और trading day की एक SQLite file बनती है, जैसे `kotak_full_2026-12-25.db`।

| Table | एक row |
|---|---|
| `ticks` | एक accepted packet: LTP, cumulative volume, ATP, best bid/ask, OI, previous close, day high/low, `last_traded_qty` |
| `depth5` | उसी packet की five-level book: हर level का price, quantity, orders, exchange time, sequence, `book_valid` |
| `price_bands` | Circuit limit: हर symbol का पहला valid band, फिर केवल असली बदलाव |
| `depth_summary_1m` | एक symbol का बंद minute: OHLC, VWAP, spread, book value, imbalance, aggressor estimate, coverage |
| `feed_events` | Connect, disconnect, reconnect, restart gap, stale feed, warnings, session end |
| `session_meta` | Source, date, counts, depth coverage, finalize status |

`ticks.id` पूरे session की event ID है; `depth5.event_id` और `price_bands.event_id` उसी tick से जुड़ते हैं।

### नियम

- **Lossless:** हर accepted packet एक tick row बनता है। Parquet में SQLite की values बिना बदलाव जाती हैं।
- **Book जैसी आई वैसी:** crossed, one-sided या malformed book हटाई या ठीक नहीं की जाती; वह `book_valid=0` के साथ रहती
  है और spread, liquidity या aggressor गणना में इस्तेमाल नहीं होती। Valid book के लिए हर price finite हो, खाली
  (zero-price) level पर quantity न हो, खाली level भरे हुए level से ऊपर न हो, और best bid < best ask हो।
- **Partial packet:** जो field packet में नहीं आया, वह उसी symbol की पिछली value से भरता है। Volume कभी पीछे नहीं जाता।
- **`last_traded_qty`:** केवल उसी packet की last trade quantity; पिछले packet से कभी नहीं भरी जाती। Field न आए या गलत हो
  तो `NULL`, INDEX में हमेशा `NULL`। यह Delta-V नहीं है; दो packets के बीच का volume `cum_vol` के अंतर से लें।
- **Gap के बाद:** disconnect या restart के बाद पुराना quote या depth तब तक इस्तेमाल नहीं होता जब तक नई valid two-sided
  book न आए।
- **खराब values:** NaN, infinity या SQLite की सीमा से बड़ा number store नहीं हो सकता, इसलिए:
  - time, LTP, volume या OI खराब हो तो वह packet store नहीं होता;
  - ATP, bid/ask, previous close या day high/low खराब हो तो tick रहता है और वह value `0` ("नहीं आया") बनती है;
  - depth खराब हो तो tick बिना depth के रहता है।

  पहले 20 मामले `FEED_WARNING` में दर्ज होते हैं; 20 से ज़्यादा हों तो session बंद होने पर कुल गिनती भी। एक खराब packet बाकी data की
  writing नहीं रोकता, और खराब value आगे के packets में carry नहीं होती।

### Circuit limits (`price_bands`)

- हर `(segment, symbol)` का पहला valid band `reason=session_start` से और फिर हर असली बदलाव `reason=changed` से लिखा
  जाता है। हर packet पर row नहीं बनती, इसलिए size पर लगभग कोई असर नहीं।
- `0`, खाली, negative, non-finite या उल्टा band (`upper <= lower`) "नहीं भेजा" माना जाता है, बदलाव नहीं।
- तुलना integer paise में होती है, इसलिए float की छोटी गड़बड़ी नई row नहीं बनाती।
- INDEX skip होते हैं; CASH और FUT के bands अलग रहते हैं।
- Restart पर हर symbol का आखिरी band DB से पढ़ा जाता है, इसलिए वही band दोबारा नहीं लिखा जाता।
- Source: Kotak `upper/lower_circuit_limit`; Angel SNAP_QUOTE `upper/lower_circuit_limit` (paise, 100 से भाग); OpenAlgo में
  broker plugin के fields। पुराने दिनों के circuit limits किसी broker history से नहीं मिलते।

### One-minute summary

Summary केवल बंद और immutable minutes publish करता है। Writer एक watermark (`closed_before`) रखता है: किसी minute का पहला
packet या idle clock पिछले minute के **सभी symbols** एक transaction में बंद करता है और उसी transaction में watermark
बढ़ाता है। API केवल `minute_ts < closed_before` rows देती है, इसलिए cursor के पीछे कोई row बाद में नहीं जुड़ती और
published row restart पर नहीं बदलती। Crash या restart के बाद केवल खुले minutes raw rows से दोबारा बनते हैं। Receive clock
पीछे जाए तो भी published minute नहीं खुलता; raw tick अपना असली timestamp रखता है।

`missing_data_flag=1` का अर्थ: disconnect या restart gap, कोई packet नहीं, या (INDEX छोड़कर) 45 seconds से कम valid-book
observation। Summaries सुविधा के लिए हैं; authoritative data raw ticks और depth हैं।

### LTQ और circuit limits से पहले बनी files

ऐसी session file (schema 1) recorder या finalize खोलते ही upgrade होती है: `last_traded_qty` column और `price_bands` table
जुड़ते हैं, कोई row नहीं बदलती। Upgrade उसी दिन हो तो `SCHEMA_MIGRATED` feed event बताता है कि LTQ और bands किस समय से
record होने लगे।

## रोज़ का schedule (Asia/Kolkata)

| समय | Unit | काम |
|---|---|---|
| 08:58 Mon–Fri, या boot के 2 मिनट बाद | recorder | Login, subscribe, recording शुरू |
| 09:00–15:55, हर 5 मिनट | watch | Market hours में feed चुप हो तो Telegram alert, वापस आने पर message |
| 15:35 | recorder | Queue खाली करके session बंद |
| 15:45 | finalize | Integrity check, standalone SQLite, छह Parquet files, SHA-256 manifest |
| 16:00 | report | Telegram पर दिन की report |
| 16:15 | archive | 5 दिन से पुरानी SQLite, केवल verified artifacts होने पर, हटती है |
| 18:45 और 20:15 | EOD | NSE EQ bhavcopy sync (दूसरा run देर से आई file के लिए) |

```text
Live packets
  -> SQLite WAL (synchronous=FULL)
  -> closed-minute summaries
  -> 15:45: standalone integrity-checked SQLite (rollback-journal mode, कोई -wal/-shm नहीं)
  -> six Parquet/Zstd-6 files: ticks, depth, summary_1m, feed_events, session_meta, price_bands
  -> manifest (row counts, sizes, SHA-256), सबसे आखिर में atomic तरीके से लिखा
  -> 5 दिन बाद verified retention cleanup
```

Archive SQLite तभी हटाता है जब manifest की हर file का size और SHA-256 मिल जाए; जिस DB में `price_bands` table है, उसकी
`price_bands` Parquet भी ज़रूरी है। ज़रा भी शंका हो तो SQLite रखी जाती है। Weekend, `data/nse_holidays.txt` की छुट्टी, या
shutdown time के बाद start होने पर recorder बिना login किए बंद हो जाता है।

## Repository files

```text
README.md            setup, architecture और operations
API.md               API और consumer reference
requirements.txt     hash-locked dependency tree
.gitignore
.env.example         .env का template
recorder_common.py   recorders का साझा हिस्सा: settings, login safety, symbol list, feed base class, run loop
kotak_recorder.py    Kotak Neo recorder (केवल Kotak का login, scrip master, socket और packet parsing)
angel_recorder.py    Angel One recorder (केवल Angel का login, scrip master, socket और packet parsing)
openalgo.py          OpenAlgo recorder
data_server.py       storage, summaries, Parquet, finalize, archive और API
eod_loader.py        NSE EQ EOD loader
telegram_notify.py   Telegram report, feed watch और failure alerts
upstox_history.py    Upstox historical downloader (daily + 1-minute)
install.sh           systemd install, status, uninstall
test_platform.py     test suite
```

Credentials, API tokens, databases, WAL/SHM, snapshots, Parquet files और logs Git में नहीं जाते (`.gitignore`)।

## Installation

### ज़रूरतें

- Linux और systemd, सही time sync के साथ
- Python 3.11+ और काम करता `python3 -m venv`
- `setpriv` (util-linux); WireGuard address पर bind करना हो तो `iproute2`
- Repository का owner अलग non-root account हो, और path में space न हो
- Broker credentials केवल local `.env` में

Installer root-owned repository मना करता है और recorder चल रहा हो तो virtualenv छूने से पहले रुक जाता है। Dependencies
`pip --require-hashes` से repository owner के रूप में install होती हैं: `requirements.txt` पूरे tree (47 packages; numpy के दो
Python-version pins) का version और file SHA-256 तय करता है। Install के बाद virtualenv root का हो जाता है, ताकि service
account उसे बदल न सके। Services `UMask=0027` से और read-only system के साथ चलती हैं; `data/`, `logs/` और recordings
directories mode `0750` हैं।

### Setup

```bash
git clone https://github.com/dineshshiping/Data-Recorder.git
cd Data-Recorder
cp .env.example .env
chmod 600 .env
nano .env
```

`.env` में केवल उस broker की details भरें जो यह server record करेगा। Credentials chat, logs या GitHub में न डालें।
`data/nse_holidays.txt` में NSE की official छुट्टियाँ `YYYY-MM-DD` (एक line में एक) भरें।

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

Kotak SDK अपनी log file नहीं लिखता; उसकी censored warnings केवल journald में जाती हैं।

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

- Plain `ws://` केवल `127.0.0.1`/`::1` पर चलता है; remote OpenAlgo के लिए certificate-verified `wss://` ज़रूरी है।
- `OPENALGO_INSTRUMENTS_FILE` optional CSV है (`exchange,symbol,segment`)। Rows `(segment, symbol)` से पहचानी जाती हैं, इसलिए
  एक symbol दो exchanges पर हो तो अलग segment दें (जैसे `CASH` और `BSE_CASH`), नहीं तो recorder start नहीं होता। Depth row
  के `token` में exchange रहता है (`NSE:SBIN`)।
- CSV न हो तो Nifty 200 cash subscribe होता है। List हर सात दिन refresh होती है, और नई list तभी cache बनती है जब उसमें
  कम-से-कम 150 symbols हों और कोई खराब byte न हो; refresh fail हो तो पिछली valid list चलती है।
- `{"status":"error"}` frame या अधूरा subscription acknowledgement connection failure माना जाता है; कारण `FEED_ERROR` में
  दिखता है। Acknowledgement का इंतज़ार आखिरी subscribe batch भेजने के बाद से गिना जाता है।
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

- Report trading day पर recording file न मिलने पर भी alert देती है; weekend और listed छुट्टियों पर चुप रहती है।
- "Finalized" तभी लिखा जाता है जब manifest publish हो चुका हो और उसकी हर Parquet file disk पर सही size के साथ हो।
- Server 16:00 पर बंद था तो timer अगली बार चलने पर पिछले trading day की report भेजता है।
- Messages में केवल counts और समय होते हैं; bot token कभी print या log नहीं होता। Script केवल local files पढ़ता है।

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

Installer Telegram units हमेशा बनाता है; token न हो तो वे कुछ नहीं भेजते और सफल exit करते हैं। Token बाद में जोड़ने पर
reinstall की ज़रूरत नहीं।

### Consumer server के लिए WireGuard

```text
consumer server         10.20.0.1
Kotak recorder server   10.20.0.2
Angel recorder server   10.20.0.3
```

हर recorder की `.env` में उसका अपना WireGuard address लिखें (Kotak पर `DATA_API_HOST=10.20.0.2`, Angel पर
`DATA_API_HOST=10.20.0.3`) और installer दोबारा चलाएँ। Installer address को local WireGuard interface पर जाँचता है,
wildcard, public और LAN address मना करता है, API restart करता है और उसके active होने की पुष्टि करता है। Value में quotes,
inline comment या Windows line ending हों तो भी वह सही पढ़ी जाती है।

```bash
sudo ufw allow in on wg0 from 10.20.0.1 to any port 8787 proto tcp
```

Uvicorn को public interface पर bind न करें। WireGuard के बाहर access चाहिए तो HTTPS/mTLS reverse proxy लगाएँ।

### नया broker जोड़ना

Recorder की सारी सुरक्षा `recorder_common.py` में एक जगह है: market hours, partial packet का carry-forward, LTQ और
circuit limits को आगे न ले जाना, bounded queue, reconnect और DISCONNECT/RECONNECT events, login refusal पर exit 78, holiday
जाँच और रोज़ का run loop। नए broker की file (जैसे `xyz_recorder.py`) में केवल ये चार चीज़ें लिखनी होती हैं:

1. **Login:** `.env` keys (`read_credentials`) और एक login function। Broker credentials refuse करे तो
   `refusal(message, broker_text)` raise करें, और पूरे login को `login("XYZ", env, attempt)` से चलाएँ; यह अधिकतम दो
   कोशिशें करता है और errors में secrets छिपाता है।
2. **Instruments:** broker के scrip master से `cash` (symbol → token) और `futures()` (symbol → `[(expiry, token)]`) बनाकर
   `instrument_rows(...)` को दें, और `load_symbol_maps(cache_path, fetch_rows)` से रोज़ का cache पाएँ।
3. **Feed:** `BrokerFeed` का subclass, जिसमें `BROKER` नाम और `_login()`, `_connect(on_ready)`, `_close_ws()`,
   `_is_dead()` हों। ज़रूरत हो तो `_heartbeat()`, `_before_start()` और `_shutdown()` भी।
4. **Packet:** हर packet को `handle_packet()` के अंदर parse करें, tick fields (`ltp`, `cum_vol`, `atp`, `best_bid`,
   `best_ask`, `oi`, `prev_close`, `day_high`, `day_low`) बनाएँ और `emit_tick(key, info, ts, new, extras, depth)` बुलाएँ।
   `extras` में LTQ और circuit limits, और `depth` में `make_depth(...)` बनाने वाला function दें।

`main()` में केवल `run_recorder("XYZ", "XYZ", get_authenticated_client, symbol_maps, XyzFeed)` रहता है। फिर `install.sh` में
source का नाम और `.env.example` में keys जोड़ें। `kotak_recorder.py` (asyncio SDK) और `angel_recorder.py` (thread वाला
WebSocket) दो पूरे उदाहरण हैं।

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

सभी endpoints, fields, cursors, errors, downloads और consumer लिखने का तरीका **[API.md](API.md)** में है।

## NSE EOD

`eod_loader.py` official NSE `sec_bhavdata_full` से हर `SERIES=EQ` row लेता है: OHLC, traded quantity, delivery quantity और
delivery percent। Session तभी complete माना जाता है जब:

- columns और requested date सही हों, और कोई symbol दोबारा न हो;
- OHLC finite और positive हो, low ≤ open, close ≤ high हो, volume और delivery quantity finite और negative न हों, delivery
  quantity traded quantity से ज़्यादा न हो, और delivery percent `0..100` हो;
- कम-से-कम 1,500 rows हों; अगले verified session की rows के 98% से कम न हों, और सबसे नए दिन के लिए पिछले verified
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

## Upstox से पुराना इतिहास

`upstox_history.py` Upstox का public historical data एक SQLite database में download करता है। Login, token या extra package
नहीं चाहिए; Python 3.9+ standard library काफ़ी है।

| Group | Instruments | Daily | 1-minute |
|---|---|---|---|
| `equity` | Nifty 200 | लगभग 2000 से | 2022-01-03 से |
| `index` | Nifty 50, Bank, Fin, Midcap Select, Next 50, 100, 200, 500, India VIX, Sensex | 1990 से | 2022-01-03 से |
| `futures` | सभी live NSE futures (OI सहित) | listing से, expiry की शाम final | listing से |
| `idxopt` | NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50 के सभी live options (OI सहित) | listing से, expiry की शाम final | listing से |
| `stkopt` | सभी live stock options (OI सहित) | पहली बार दिखने पर | listing से |

Upstox 1-second data केवल पिछले trading day का देता है, इसलिए इतिहास 1-minute में है। Expired contracts public API में नहीं
रहते, इसलिए derivatives nearest-expiry first लिए जाते हैं और expiry की शाम का run आखिरी session intraday endpoint से भी
लेता है। इस तरह हर contract का पूरा इतिहास आगे से जमा होता रहता है। Stock options की daily candles केवल पहली बार ली जाती
हैं (हर रात लगभग 37,000 requests rate limit में नहीं आतीं); उनका पूरा data 1-minute table में है।

### Background service

```bash
sudo python3 upstox_history.py install --user datarecorder --start
journalctl -u upstox-history -f            # progress और ETA
python3 upstox_history.py stats            # क्या भरा है, gaps और failing chunks
sudo python3 upstox_history.py uninstall   # service हटाता है, database रहता है
```

Install तुरंत background में पूरा download शुरू करता है (SSH बंद होने या reboot के बाद भी) और हर रात 19:00 IST का top-up
timer लगाता है। Database `history/market_history.db` में बनता है, और `history/` directory केवल `--user` account की होती है।
Installer पहले जाँचता है कि वह account चुने गए Python से script चला सकता है, और symlink या hard link वाले path पर
ownership नहीं बदलता। Service `ProtectSystem=strict` के साथ चलती है और केवल `history/` में लिख सकती है। `stats` उस user से
भी चलता है जो `history/` में लिख नहीं सकता।

### Manual run

```bash
python3 upstox_history.py run                                 # सभी groups
python3 upstox_history.py run --groups equity index futures   # चुने हुए groups
python3 upstox_history.py run --refetch-gaps                  # जिन trading days का minute data नहीं मिला
```

Ctrl+C सुरक्षित है; वही command दोबारा चलाने पर काम वहीं से आगे चलता है और पूरा काम दोबारा नहीं होता। पूरा run अपने
शुरू होने के समय से चलता है, इसलिए देर से शुरू हुआ या आधी रात पार करने वाला run भी उसी दिन expire हुए contracts का
आखिरी session लेता है। Chunk तभी final माना
जाता है जब उसके data में आखिरी settled trading day मौजूद हो। जिस रात नया session नहीं (weekend या Upstox holiday list की
छुट्टी), run तुरंत खत्म हो जाता है।

### समय और size (लगभग 1 request/second)

| Groups | पहला run | Database |
|---|---:|---:|
| `equity` + `index` | ~4 घंटे | ~9 GB |
| `futures` | ~45 मिनट | ~1 GB |
| `idxopt` | ~10 घंटे | ~5–15 GB |
| `stkopt` | ~40 घंटे | ~10–30 GB |

सभी groups का पहला run लगभग 2–3 दिन लेता है। उसके बाद हर trading day की रात हर instrument के लिए चालू महीने की एक request
जाती है: cash + futures लगभग 15 मिनट, options सहित लगभग 12 घंटे (करीब 43,000 live contracts)। कम-से-कम 50 GB free disk
रखें।

### सुरक्षा

- हर chunk अपनी progress row के साथ एक transaction में commit होता है।
- Request rate Upstox की 50/second, 500/minute और 2000/30-minute limits से नीचे रहती है।
- Network error, टूटा response, timeout, HTTP 429 (`Retry-After` सहित) और 5xx पर retry होता है।
- एक chunk की error `errors` table में दर्ज होकर skip होती है और अगले run में फिर try होती है; लगातार 50 failures पर run exit
  code 4 से रुकता है।
- 20 मिनट तक कोई request पूरी न हो तो watchdog process restart करता है।
- Exchange tokens दोबारा इस्तेमाल होते हैं, इसलिए हर contract instrument key + expiry से अलग पहचाना जाता है।
- एक database पर एक ही run (lock file); stop signal पर current request पूरी करके रुकता है।
- 5 GB से कम disk हो तो network छूने से पहले exit code 2 से रुकता है।

Tables: `instruments`, `candles_1d`, `candles_1m`, `progress`, `errors`। Views `v_candles_1d` और `v_candles_1m` में IST समय,
symbol और expiry मिलते हैं।

```sql
SELECT ist, open, high, low, close, volume, oi
FROM v_candles_1m
WHERE trading_symbol = 'RELIANCE' AND ist >= '2026-12-24'
ORDER BY ist;
```

यह data केवल अपने research के लिए है। Upstox/NSE data आगे बाँटना या publish करना उनकी शर्तों के खिलाफ़ है।

## Operations

```bash
sudo bash install.sh status kotak       # timers, service result, API health, EOD health, disk
sudo bash install.sh uninstall kotak    # units हटाता है; recordings और env file रहते हैं
```

Status command token को process arguments में नहीं दिखाता। Data हटाना हो तो वह अलग से, सोच-समझकर करें।

### गड़बड़ी पर व्यवहार

- **Login refuse:** broker credentials की वजह से login refuse करे, तो recorder उसी process में दो बार कोशिश करके exit code
  78 से रुकता है। Credentials की वजह यानी message में PIN, MPIN, TOTP, OTP, password या credentials पूरा शब्द हो; invalid
  UCC, mobile, consumer key, API key या client code हो; account/user/client locked या blocked हो; या unauthorized हो।
  - systemd उसे अपने-आप restart नहीं करता (`RestartPreventExitStatus=78`), और session के बीच reconnect में भी दोबारा login
    नहीं होता, ताकि account lock न हो। Telegram alert आता है।
  - `.env` ठीक करके `sudo systemctl start data-recorder-SOURCE-recorder.service` चलाएँ।
  - Network error, timeout, rate limit, maintenance, firewall block या server error पर सामान्य restart होता है।
  - Login error print करते समय `.env` की हर credential value `***` से छिप जाती है।
- **Feed:** reconnect attempts सीमित हैं। Event queue भरने पर recorder चुपचाप packets नहीं छोड़ता; service fail होती है।
- **Restart limit:** `StartLimitBurst=3` प्रति 8 घंटे, यानी सुबह का start और दो automatic restarts। Limit पूरी होने पर
  Telegram message `systemctl reset-failed` की command भी देता है।
- **Packet errors:** तीनों recorders में पहले 20 parsing errors `FEED_WARNING` rows में भी दर्ज होती हैं।
- **बीच में बंद होना:** अधूरा minute publish नहीं होता; restart पर वह raw rows और नए packets से बनता है। Restart न भी हो,
  तो 15:45 का finalize खुले minutes को raw rows से बनाकर publish करता है और `ended_ts` आखिरी packet का समय रखता है।
- **Live copy:** snapshot API इस्तेमाल करें; live `.db`, `-wal`, `-shm` सीधे copy न करें। पूरे दिन के data के लिए
  verified Parquet सबसे अच्छा है।

## Tests

```bash
source venv/bin/activate
pytest -q test_platform.py
```

Suite को network या broker login नहीं चाहिए। इसमें storage और depth linkage, खराब packets, summaries और watermark,
crash/restart recovery, LTQ और circuit bands, Parquet की exact round trip, finalize और manifest, archive का fail-closed
व्यवहार, API authentication, pagination, snapshots और verified downloads, recorders का साझा run loop, login refusal, feeds, TLS और log
suppression, EOD validation, Upstox downloader और Telegram updates (दोनों mocked HTTP पर) जाँचे जाते हैं।

Live broker packets, असली WireGuard/firewall, systemd activation और power-cut जैसी स्थितियाँ deployment के बाद server पर एक
बार ज़रूर जाँचें।

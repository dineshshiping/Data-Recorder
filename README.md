# Data-Recorder

Kotak Neo, Angel One और OpenAlgo के लिए market-data recorder। हर broker अपने server पर चलता है और NSE का live data
lossless तरीके से रोज़ की SQLite file में रखता है: ticks, five-level depth, circuit limits, one-minute summaries और
feed events। दिन के अंत में वही data checksum-verified Parquet/Zstd files में बदलता है। साथ में official NSE EOD
(delivery सहित) और Upstox से पुराना इतिहास भी आता है। सारा data एक authenticated, read-only API से मिलता है।

यह repository केवल data record करती है। इसमें strategy, scanner, backtest, signal या order भेजने वाला कोई code नहीं है।

- API reference: **[API.md](API.md)**
- Server पर interactive help: `GET /v1/help` और `GET /docs`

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
        │                                      │
        └──────────── WireGuard ───────────────┘
                              │
                              ▼
                     consumer server
           अलग cursors + अपना local storage
```

Kotak और Angel servers source of truth हैं। Consumer server API से pages खींचता है, उन्हें अपने database में commit
करता है और उसके बाद ही cursor आगे बढ़ाता है। Delivery at-least-once है, इसलिए दोबारा आई rows key से deduplicate होती हैं।
OpenAlgo को अलग server या instance पर तीसरे source की तरह चलाया जा सकता है।

## क्या record होता है

हर source और trading day के लिए एक SQLite file बनती है, जैसे `kotak_full_2026-12-25.db`।

| Table | एक row का अर्थ |
|---|---|
| `ticks` | हर accepted packet का normalized tick: LTP, cumulative volume, ATP, best bid/ask, OI, OHLC fields, `last_traded_qty` |
| `depth5` | उसी packet की five-level book: हर level का price, quantity, order count, exchange time, sequence, `book_valid` |
| `price_bands` | Circuit limit: हर symbol का पहला valid band और उसके बाद केवल असली बदलाव |
| `depth_summary_1m` | हर symbol का बंद हो चुका minute: OHLC, VWAP, spread, book value, imbalance, aggressor estimate, coverage |
| `feed_events` | Connect, disconnect, reconnect, restart gap, stale feed, warnings, session end |
| `session_meta` | Source, date, counts, depth coverage, finalize status |

`ticks.id` पूरे session की event ID है। `depth5.event_id` और `price_bands.event_id` उसी tick से जुड़ते हैं।

### Data के नियम

- **Lossless:** broker का हर accepted packet एक tick row बनता है। Parquet export SQLite की values बिना बदलाव रखता है।
- **Book:** crossed, one-sided या malformed book हटाई या ठीक नहीं की जाती। वह `book_valid=0` के साथ रहती है और
  spread, liquidity या aggressor गणना में इस्तेमाल नहीं होती।
- **Book की जाँच:** दोनों तरफ़ level 1 पर price हो, levels के बीच खाली level न हो, बिना price वाले level पर quantity
  या orders न हों, और हर value finite हो। NaN, infinity, गलत text या 64-bit से बड़ी value `NULL` के रूप में रहती है
  और book को `book_valid=0` बनाती है; पूरा packet नहीं छूटता।
- **Partial packets:** जो field packet में नहीं आया, वह उसी symbol की पिछली value से भरता है। Volume कभी पीछे नहीं जाता।
- **Store न हो सकने वाले ticks:** finite LTP या सही cumulative volume के बिना tick नहीं लिखा जाता; बाकी fields की ऐसी
  value 0 बनती है। दोनों पहले 20 बार (फिर हर 1000वीं बार) `FEED_WARNING` में दर्ज होते हैं। इससे एक खराब packet
  आगे की हर flush को नहीं रोक सकता।
- **`last_traded_qty`:** केवल उसी packet की last trade quantity। यह कभी पिछले packet से नहीं भरी जाती; field न आए या
  गलत हो तो `NULL`। INDEX में हमेशा `NULL`। यह Delta-V नहीं है; दो packets के बीच का volume `cum_vol` के अंतर से लें।
- **Gap के बाद:** disconnect या restart के बाद पुराना quote/depth तब तक इस्तेमाल नहीं होता जब तक नई valid two-sided
  book न आए।

### Circuit limits (`price_bands`)

- हर `(segment, symbol)` का पहला valid band `reason=session_start` से और बाद में हर असली बदलाव `reason=changed` से
  लिखा जाता है। हर packet पर row नहीं बनती, इसलिए size पर लगभग कोई असर नहीं।
- `0`, खाली, negative, non-finite या उल्टा band (`upper <= lower`) "नहीं भेजा" माना जाता है, बदलाव नहीं।
- तुलना integer paise में होती है, इसलिए float की छोटी गड़बड़ी नई row नहीं बनाती।
- INDEX skip होते हैं। CASH और FUT के bands अलग रखे जाते हैं।
- Recorder restart होने पर हर symbol का आखिरी band DB से पढ़ा जाता है, इसलिए वही band दोबारा नहीं लिखा जाता।
- Source: Kotak `upper/lower_circuit_limit`; Angel SNAP_QUOTE `upper/lower_circuit_limit` (paise, 100 से भाग);
  OpenAlgo में broker plugin के field। पुराने दिनों के circuit limits किसी broker history से नहीं मिलते।

### One-minute summary

Summary केवल बंद और immutable minutes publish करता है। Writer एक watermark (`closed_before`) रखता है: किसी minute
का पहला packet या idle clock पिछले minute के **सभी symbols** को एक transaction में बंद करता है और उसी transaction में
watermark बढ़ाता है। API केवल `minute_ts < closed_before` rows देती है, इसलिए cursor के पीछे कोई row बाद में नहीं
जुड़ती और published row restart पर नहीं बदलती। Crash या restart के बाद केवल खुले minutes raw rows से दोबारा बनते हैं।
Receive clock पीछे जाए तो भी published minute नहीं खुलता; raw tick अपना असली timestamp रखता है।

`missing_data_flag=1` का अर्थ: disconnect या restart gap, कोई packet नहीं, या (INDEX छोड़कर) 45 seconds से कम
valid-book observation। Summaries सुविधा के लिए हैं; authoritative data raw ticks और depth हैं।

### पिछले version की files

पिछले version से बनी session file (schema 1) recorder या finalize खोलते ही अपने-आप upgrade होती है: `last_traded_qty`
column और `price_bands` table जुड़ते हैं, कोई पुरानी row नहीं बदलती। उसी दिन upgrade हो तो `SCHEMA_MIGRATED` feed
event बताता है कि LTQ और bands किस समय से record होने लगे।

## रोज़ का schedule (Asia/Kolkata)

| समय | Unit | काम |
|---|---|---|
| 08:58 Mon–Fri, या boot के 2 मिनट बाद | recorder | Login, subscribe, recording शुरू |
| 15:35 | recorder | Queue खाली करके session बंद |
| 15:45 | finalize | Integrity check, standalone SQLite (rollback journal, WAL नहीं), छह Parquet files, SHA-256 manifest |
| 16:15 | archive | 5 दिन से पुरानी SQLite, केवल verified Parquet मिलने पर हटती है |
| 18:45, 21:15 | EOD | NSE EQ bhavcopy sync (देर से आई file के लिए दूसरा run) |

Data का सफ़र:

```text
Live packets
  -> SQLite WAL (synchronous=FULL)
  -> closed-minute summaries
  -> 15:45: standalone integrity-checked SQLite
  -> six Parquet/Zstd-6 files: ticks, depth, summary_1m, feed_events, session_meta, price_bands
  -> manifest (row counts, sizes, SHA-256), सबसे आखिर में atomic तरीके से लिखा
  -> 5 दिन बाद verified retention cleanup
```

Archive SQLite तभी हटाता है जब manifest की हर file का size और SHA-256 मिल जाए। जिस DB में `price_bands` table है,
उसके लिए `price_bands` Parquet भी ज़रूरी है। कोई भी शंका हो तो SQLite रखी जाती है।

Weekend, `data/nse_holidays.txt` में दी गई छुट्टी, या shutdown time के बाद start होने पर recorder बिना login किए बंद
हो जाता है।

## Repository files

```text
README.md            setup, architecture और operations
API.md               API और consumer reference
requirements.txt     hash-locked dependency tree
.gitignore
.env.example         .env का template
kotak_recorder.py    Kotak Neo recorder
angel_recorder.py    Angel One recorder
openalgo.py          OpenAlgo recorder
data_server.py       storage, summaries, Parquet, finalize, archive और API
eod_loader.py        NSE EQ EOD loader
install.sh           systemd install, status, uninstall
test_platform.py     test suite
upstox_history.py    Upstox historical downloader (daily + 1-minute)
```

Credentials, API tokens, databases, WAL/SHM, snapshots, Parquet files और logs Git में नहीं जाते (`.gitignore`)।

## Requirements

- Linux और systemd, सही time sync के साथ
- Python 3.11+ और काम करता `python3 -m venv`
- `setpriv` (util-linux); WireGuard address पर bind करना हो तो `iproute2`
- Repository का owner एक अलग non-root account हो, और path में space न हो
- Broker credentials केवल local `.env` में

Installer root-owned repository को मना करता है और recorder चल रहा हो तो virtualenv छूने से पहले रुक जाता है।
Dependencies `pip --require-hashes` से repository owner के रूप में install होती हैं: `requirements.txt` पूरे tree
(47 packages; numpy के दो Python-version pins) का version और file SHA-256 तय करता है। Install के बाद virtualenv root
का हो जाता है, ताकि service account उसे बदल न सके। Services `UMask=0027` से चलती हैं; `data/`, `logs/` और recordings
directories mode `0750` हैं।

## Setup

```bash
git clone https://github.com/dineshshiping/Data-Recorder.git
cd Data-Recorder
cp .env.example .env
chmod 600 .env
nano .env
```

`.env` में केवल उस broker की details भरें जो यह server record करेगा। Credentials chat, logs या GitHub में न डालें।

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
  handler हटाता है और SDK logging को `CRITICAL` पर रखता है।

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
- `OPENALGO_INSTRUMENTS_FILE` एक optional CSV है (`exchange,symbol,segment`)। Rows `(segment, symbol)` से पहचानी जाती हैं,
  इसलिए एक ही symbol दो exchanges पर हो तो अलग segment दें (जैसे `CASH` और `BSE_CASH`), नहीं तो recorder start नहीं
  होता। Depth row के `token` में exchange रहता है (`NSE:SBIN`)।
- CSV न हो तो Nifty 200 cash subscribe होता है। List हर सात दिन refresh होती है, और नई list तभी cache बनती है जब उसमें
  कम-से-कम 150 symbols हों; refresh fail हो तो पिछली valid list चलती है।
- OpenAlgo का `{"status":"error"}` frame या अधूरा subscription acknowledgement तुरंत connection failure माना जाता है; कारण
  `FEED_ERROR` में दिखता है।
- हर broker plugin पूरी five-level depth, LTQ या circuit limits नहीं देता। जो field नहीं आता, वह record नहीं होता।

References: [OpenAlgo brokers](https://docs.openalgo.in/connect-brokers/brokers),
[OpenAlgo WebSockets](https://docs.openalgo.in/api-documentation/v1/websockets)

## Consumer server के लिए WireGuard

Example addresses:

```text
consumer server         10.20.0.1
Kotak recorder server   10.20.0.2
Angel recorder server   10.20.0.3
```

हर recorder की `.env` में उसका अपना WireGuard address लिखें, जैसे Kotak पर `DATA_API_HOST=10.20.0.2` और Angel पर
`DATA_API_HOST=10.20.0.3`, फिर installer दोबारा चलाएँ। Installer address को local WireGuard interface पर जाँचता है,
wildcard, public और LAN address मना करता है, API restart करता है और उसके active होने की पुष्टि करता है।

```bash
sudo ufw allow in on wg0 from 10.20.0.1 to any port 8787 proto tcp
```

Uvicorn को public interface पर bind न करें। WireGuard के बाहर access चाहिए तो HTTPS/mTLS reverse proxy लगाएँ।

## API quick start

Installer हर source का अलग 64-hex token `/etc/data-recorder-SOURCE.env` में रखता है। Reinstall पर वही token रहता है।
Consumer server पर token secret store या mode-0600 file में रखें।

```bash
export BASE=http://10.20.0.2:8787
export TOKEN='<kotak-token>'

curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/health"
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/price-bands?date=2026-12-25"
```

सभी endpoints, fields, cursors, errors, downloads और consumer का सही तरीका **[API.md](API.md)** में है।

## NSE EOD

`eod_loader.py` official NSE `sec_bhavdata_full` से हर `SERIES=EQ` row लेता है: OHLC, traded quantity, delivery quantity
और delivery percent। Session तभी complete माना जाता है जब:

- columns और requested date सही हों, और कोई symbol दोबारा न हो
- file valid UTF-8 हो
- OHLC finite और positive हों और आपस में मेल खाएँ (high ≥ open, close, low; low ≤ open, close)
- volume और delivery quantity finite और negative न हों, delivery quantity volume से ज़्यादा न हो, delivery percent
  `0..100` हो
- कम-से-कम 1,500 rows हों, और अगले verified session की rows के 98% से कम न हों (सबसे नए दिन के लिए पिछले session से
  तुलना होती है)
- stored row count verification record से बिल्कुल मिले

कोई भी row गलत हो तो पूरी file reject होती है; आधा session कभी save नहीं होता। जो weekday holiday list में नहीं है, उसका
missing bhavcopy holiday नहीं माना जाता। Official holidays `data/nse_holidays.txt` में `YYYY-MM-DD` (एक line में एक,
`#` comments चलते हैं) लिखें; तीनों recorders भी यही file पढ़ते हैं। Verification न मिले तो `/v1/eod` HTTP `409` देता है।

EOD database rollback-journal mode में है, WAL में नहीं: sandboxed API उसे ऐसी directory से read-only खोलती है जहाँ वह
`-shm` file नहीं बना सकती।

```bash
venv/bin/python eod_loader.py                  # हाल के 21 sessions
venv/bin/python eod_loader.py --sessions 500   # लंबा backfill
```

Consumer server पर एक source का EOD primary और दूसरे का comparison/failover रखें। दोनों `/v1/eod/health` पर
`status=ok` और एक ही latest date दिखाएँ।

## Upstox से पुराना इतिहास

`upstox_history.py` Upstox का public historical data एक SQLite database में download करता है। Upstox login, token या
कोई extra package नहीं चाहिए; Python 3.9+ standard library काफ़ी है।

| Group | Instruments | Daily | 1-minute |
|---|---|---|---|
| `equity` | Nifty 200 | लगभग 2000 से | 2022-01-03 से |
| `index` | Nifty 50, Bank, Fin, Midcap Select, Next 50, 100, 200, 500, India VIX, Sensex | 1990 से | 2022-01-03 से |
| `futures` | सभी live NSE futures (OI सहित) | listing से, expiry की शाम final | listing से |
| `idxopt` | NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50 के सभी live options (OI सहित) | listing से, expiry की शाम final | listing से |
| `stkopt` | सभी live stock options (OI सहित) | पहली बार दिखने पर | listing से |

Upstox 1-second data केवल पिछले trading day का देता है, इसलिए इतिहास 1-minute में है। Expired contracts public API
में नहीं रहते, इसलिए derivatives nearest-expiry first लिए जाते हैं, और expiry की शाम का run आखिरी session intraday
endpoint से भी लेता है। इस तरह हर contract का पूरा इतिहास आगे से जमा होता रहता है। Stock options की daily candles
केवल पहली बार ली जाती हैं (हर रात लगभग 37,000 requests rate limit में नहीं आतीं); उनका पूरा data 1-minute table में है।

### Background service

```bash
sudo python3 upstox_history.py install --user datarecorder --start
journalctl -u upstox-history -f        # progress और ETA
python3 upstox_history.py stats        # क्या भरा है, gaps और failing chunks
sudo python3 upstox_history.py uninstall   # service हटाता है, database रहता है
```

Install तुरंत background में पूरा download शुरू करता है (SSH बंद होने या reboot के बाद भी) और हर रात 19:00 IST का
top-up timer लगाता है। Database `history/market_history.db` में बनता है; `history/` directory केवल `--user` account की
होती है। Installer पहले जाँचता है कि वह account चुने गए Python से script चला सकता है, और symlink या hard link वाले path
पर ownership नहीं बदलता।

### Manual run

```bash
python3 upstox_history.py run                                 # सभी groups
python3 upstox_history.py run --groups equity index futures   # चुने हुए groups
python3 upstox_history.py run --refetch-gaps                  # जिन trading days का minute data नहीं मिला
```

Ctrl+C सुरक्षित है; वही command दोबारा चलाने पर काम वहीं से आगे चलता है, और पूरा काम दोबारा नहीं होता। कोई chunk तभी
final माना जाता है जब उसके data में आखिरी settled trading day मौजूद हो। जिस रात नया session नहीं (weekend या Upstox
holiday list की छुट्टी), run तुरंत खत्म हो जाता है।

### समय और size (लगभग 1 request/second)

| Groups | पहला run | Database |
|---|---:|---:|
| `equity` + `index` | ~4 घंटे | ~9 GB |
| `futures` | ~45 मिनट | ~1 GB |
| `idxopt` | ~10 घंटे | ~5–15 GB |
| `stkopt` | ~40 घंटे | ~10–30 GB |

सभी groups का पहला run लगभग 2–3 दिन लेता है। उसके बाद हर trading day की रात हर instrument के लिए चालू महीने की एक
request जाती है: cash + futures लगभग 15 मिनट, options सहित लगभग 12 घंटे (करीब 43,000 live contracts)। कम-से-कम
50 GB free disk रखें।

### सुरक्षा

- हर chunk अपनी progress row के साथ एक transaction में commit होता है।
- Request rate Upstox की 50/second, 500/minute और 2000/30-minute limits से नीचे रहती है।
- Network error, टूटा response, timeout, HTTP 429 (`Retry-After` सहित) और 5xx पर retry होता है।
- एक chunk की error `errors` table में दर्ज होकर skip होती है और अगले run में फिर try होती है। लगातार 50 failures पर run
  exit code 4 से रुकता है।
- 20 मिनट तक कोई request पूरी न हो तो watchdog process restart करता है।
- Exchange tokens दोबारा इस्तेमाल होते हैं, इसलिए हर contract instrument key + expiry से अलग पहचाना जाता है।
- एक database पर एक ही run (lock file)। Stop signal पर current request पूरी करके रुकता है।
- 5 GB से कम disk हो तो network छूने से पहले exit code 2 से रुकता है।

Tables: `instruments`, `candles_1d`, `candles_1m`, `progress`, `errors`। Views `v_candles_1d` और `v_candles_1m` में IST
समय, symbol और expiry मिलते हैं।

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

Status command token को process arguments में नहीं दिखाता। Data हटाना हो तो वह अलग, सोच-समझकर करें।

Failure पर व्यवहार:

- Reconnect attempts सीमित हैं। Event queue भरने पर recorder चुपचाप packets नहीं छोड़ता; service fail होती है और यह
  journal में दिखता है।
- systemd restart सीमित हैं (`StartLimitBurst=3` प्रति 8 घंटे: सुबह का start और दो automatic restarts)।
- Broker ने login मना किया (गलत PIN/MPIN/TOTP) तो एक दिन में कुल 2 ही ऐसे attempts होते हैं, restarts और session
  refresh मिलाकर। गिनती `data/kotak_login_guard.json` / `data/angel_login_guard.json` में रहती है; network error
  नहीं गिना जाता। Limit पूरी होने पर recorder exit status 78 से रुकता है और systemd उसे restart नहीं करता
  (`RestartPreventExitStatus=78`)। `.env` ठीक करके save करते ही गिनती reset होती है; फिर service खुद start करें।
- Packet parsing की errors पहले 20 बार `FEED_WARNING` rows में भी दर्ज होती हैं (तीनों recorders में)।
- Session के बीच exit होने पर अधूरा minute publish नहीं होता; restart पर वह raw rows और नए packets से बनता है।
- Recorder restart न भी हो, तो 15:45 का finalize खुले minutes को raw rows से बनाकर publish करता है और `ended_ts`
  आखिरी packet का समय रखता है।
- Live copy चाहिए तो snapshot API इस्तेमाल करें; live `.db`, `-wal`, `-shm` सीधे copy न करें। पूरे दिन के data के
  लिए verified Parquet सबसे अच्छा है।

## Tests

```bash
source venv/bin/activate
pytest -q test_platform.py
```

Suite को network या broker login नहीं चाहिए। यह इन चीज़ों को जाँचती है: storage और depth linkage, crossed/one-sided books,
summaries और watermark, crash/restart recovery, Parquet की exact round trip, finalize और manifest, archive का fail-closed
व्यवहार, LTQ और circuit bands (storage, restart, migration, API), API authentication, pagination और verified downloads,
तीनों recorders के parsers, queues, TLS और log suppression, EOD validation, और Upstox downloader (mocked HTTP)।

Live broker packets, असली WireGuard/firewall, systemd activation और power-cut जैसी स्थितियाँ deployment के बाद server पर
एक बार ज़रूर जाँचें।

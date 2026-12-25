# Full Depth Platform — Kotak और Angel के अलग servers पर Tick + Level-2 5-Depth + Read-only API

यह folder मौजूदा sniper/trading logic को नहीं बदलता। यह दो अलग machines के लिए है:

```text
Kotak server: Kotak WebSocket -> kotak_full_YYYY-MM-DD.db -> localhost Data API
Angel server: Angel WebSocket -> angel_full_YYYY-MM-DD.db -> localhost Data API
```

Third/central server अभी नहीं है। भविष्य में वह दोनों APIs से incremental rows या पूरी verified `.db.gz` file ले सकेगा।
Broker credentials अपने server से बाहर नहीं जाते। API का token broker MPIN/TOTP/API key से अलग है। कोई order endpoint नहीं है।

## क्या store होता है

- `ticks`: LTP, cumulative volume, ATP, best bid/ask, OI, previous close, day high/low। पुराना replay schema compatible है।
- `depth5`: उसी tick का exact `event_id`, receive/exchange time, token/sequence, total buy/sell qty और 5 bid + 5 ask levels।
  हर level में `price`, `quantity`, `orders`।
- `feed_events`: CONNECT, DISCONNECT, RECONNECT, gap seconds।
- `session_meta`: counts, symbols, depth coverage, finalized/integrity status।

Default `EVERY_PACKET` है: broker packet में depth हो तो पूरा snapshot लिखा जाता है। Index में order book नहीं होता।

Sandbox benchmark: 100,000 tick+depth events 4.5 सेकंड में लिखे (लगभग 22,000 events/sec), DB 33.7 MB
(लगभग 337 bytes/event, index सहित)। 60 लाख events का uncompressed अनुमान लगभग 2.0 GB है; असली depth/strings पर अलग हो सकता है।

### Broker reality

- Angel CASH और FUT `SNAP_QUOTE` Mode 3 में 5+5 levels देता है। 25 Dec holiday test में arrays 5/5 मिले; SBIN का last buy level
  ₹1092, qty 1665, orders 9 था। खुले बाजार में पाँच non-zero levels की final validation बाकी है।
- Kotak CASH `subscribe_depth` से DepthLevel(price, quantity, orders) देता है। FUT के लिए नया recorder depth subscription try करता है।
  अगर broker FUT depth न दे तो coverage report सच में 0% दिखाएगी। `KOTAK_FUT_DEPTH=0` से FUT को पुराने scrip mode में रख सकते हैं।

## Disk

EVERY_PACKET depth भारी है: लगभग 1.5–4 GB प्रति trading day प्रति server का अनुमान। पहला पूरा दिन देखकर असली size मापें।
कम से कम 500 GB, बेहतर 1 TB/server। 15:45 पर `.db.gz` बनती है, लेकिन uncompressed DB अपने-आप delete नहीं होती।
पुरानी verified DB हटाकर compressed copy रखने के लिए:

```bash
python -m full_depth_platform.common.archive /path/to/recordings --keep-days 5
```

Compressed archive API `/file` से download हो सकती है; incremental query के लिए DB uncompressed चाहिए।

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
```

हाथ से:

```bash
sudo systemctl start full-depth-kotak-recorder       # या angel
sudo systemctl stop  full-depth-kotak-recorder       # SIGINT, queue flush
sudo journalctl -u full-depth-kotak-recorder -f
```

एक broker पर पुराना `record_today.py` और नया full-depth recorder एक साथ कभी न चलाएँ: दो WebSockets और duplicate data होंगे।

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
GET  /v1/sessions/YYYY-MM-DD/file            finalized DB या .db.gz
POST /v1/sessions/YYYY-MM-DD/snapshot        live DB की consistent SQLite backup
GET  /v1/sessions/YYYY-MM-DD/snapshot
```

Pagination: response का `next_after` अगली request में दें। पूर्ण दिन के करोड़ों JSON rows न खींचें; finalized `.db.gz` file लें।

## भविष्य में remote/third server

अभी API `127.0.0.1:8787` पर है और internet से उपलब्ध नहीं। Third server आने पर WireGuard लगाकर API को केवल private IP
(जैसे `10.20.0.1`) पर bind करें। Bearer token को plain public HTTP पर कभी न भेजें। HTTPS या WireGuard अनिवार्य है।

## Daily finalization

15:45 job:

1. WAL checkpoint
2. SQLite `integrity_check`
3. Row counts + depth coverage
4. external manifest JSON
5. DB SHA-256
6. `.db.gz`, gzip integrity check + SHA-256

चलती WAL database को सीधे copy न करें। Live copy के लिए API snapshot endpoint SQLite backup API इस्तेमाल करता है।

## Tests

```bash
python -m pip install -r full_depth_platform/requirements.txt
pytest -q full_depth_platform/tests
```

Tests event-ID join, five-level normalization, exact DB rows, API authentication/pagination/snapshot, SQLite integrity और gzip restore जाँचते हैं।

## Uninstall (data नहीं मिटता)

```bash
sudo bash full_depth_platform/deploy/uninstall.sh kotak
sudo bash full_depth_platform/deploy/uninstall.sh angel
```

# Data-Recorder API

| | |
|---|---|
| Version | **1.2** |
| Transport | HTTP, केवल loopback या WireGuard पर |
| Authentication | हर source का अलग bearer token |
| Access | Read-only |
| Delivery | Cursor pagination, at-least-once |

हर recorder server (Kotak, Angel या OpenAlgo) की अपनी API है: अपना base URL, token, source name और local data।
API कुछ भी लिखती या order नहीं भेजती; snapshot POST केवल एक backup file बनाता है।

## Quick start

```bash
export BASE=http://10.20.0.2:8787
export TOKEN='<source-specific-token>'

curl --fail --silent --show-error -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
```

Interactive documentation `GET /docs` (Swagger, **Authorize** में token दें) और `GET /openapi.json` पर है। इन्हें भी
केवल loopback या WireGuard से खोलें।

## Authentication

हर `/v1/*` request में:

```http
Authorization: Bearer <token>
```

Installer token `/etc/data-recorder-SOURCE.env` में बनाता है। Kotak और Angel के tokens अलग हैं; उन्हें अलग रखें।
Token न हो या गलत हो तो `401`; server पर token configured न हो तो `503`।

## Conventions

| Item | Format |
|---|---|
| Trade date | `YYYY-MM-DD` |
| Packet time (`ts`, `receive_ts`) | Unix seconds (float) |
| `minute_ts` | Minute की शुरुआत, Unix seconds |
| Server schedule | Asia/Kolkata |
| Symbol | Uppercase |
| Page order | Cursor key ascending |

हर paginated endpoint पर `1 <= limit <= API_MAX_ROWS` (default `50000`); बाहर की value `422` देती है। Date का केवल
format जाँचा जाता है; सही format की लेकिन असंभव date पर `404` या खाली page मिल सकता है।

Numeric cursor वाला response:

```json
{
  "source": "kotak",
  "date": "2026-12-25",
  "rows": [],
  "next_after": 12345,
  "count": 0
}
```

Live session में खाली page का अर्थ "अभी नया data नहीं" है, session का अंत नहीं। Cursor वही रखें और polling जारी रखें।
`count < limit` भी session के अंत की गारंटी नहीं है।

## Errors

| Status | अर्थ |
|---:|---|
| `400` | गलत date format, उल्टी date range या अनजान Parquet kind |
| `401` | Token नहीं या गलत |
| `404` | Session, EOD database, snapshot या artifact नहीं मिला |
| `409` | Unverified EOD, publish न हुआ या बदला हुआ artifact, checksum mismatch, या unsafe file |
| `410` | Session की SQLite retention cleanup में हट चुकी है; उसकी Parquet files लें |
| `413` | Artifact configured size limit से बड़ा |
| `422` | Query parameter गलत |
| `429` | एक साथ चल रहे downloads की limit भरी है |
| `503` | Server पर token configured नहीं |

## Endpoints

| Method | Path | काम |
|---|---|---|
| GET | `/v1/help` | Endpoints, cursors और Parquet kinds की list |
| GET | `/v1/health` | Recorder की हालत और latest counts |
| GET | `/v1/sessions` | सभी sessions, नई पहले |
| GET | `/v1/sessions/{day}/manifest` | Live counts या finalized manifest |
| GET | `/v1/ticks` | Ticks |
| GET | `/v1/depth` | Five-level books |
| GET | `/v1/price-bands` | Circuit limits (पहला band और बदलाव) |
| GET | `/v1/feed-events` | Feed events |
| GET | `/v1/depth-summary` | बंद हो चुके one-minute summaries |
| GET | `/v1/eod/health` | EOD verification और freshness |
| GET | `/v1/eod` | Verified NSE EQ EOD rows |
| GET | `/v1/sessions/{day}/file` | Finalized SQLite (या optional gzip) |
| GET | `/v1/sessions/{day}/parquet/{kind}` | Verified Parquet file |
| POST | `/v1/sessions/{day}/snapshot` | Live SQLite का consistent backup बनाना |
| GET | `/v1/sessions/{day}/snapshot` | आखिरी snapshot download |

---

## `GET /v1/help`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
```

Response का हिस्सा:

```json
{
  "version": "1.2.0",
  "source": "kotak",
  "authentication": "Authorization: Bearer <source-specific-token>",
  "delivery": "at-least-once; commit rows before persisting next_after",
  "cursors": {
    "ticks": ["after_id"],
    "depth": ["after_event_id"],
    "feed_events": ["after_id"],
    "price_bands": ["after_id"],
    "depth_summary": ["after_minute_ts", "after_segment", "after_symbol"],
    "eod": ["after_date", "after_symbol"]
  },
  "parquet_kinds": ["ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands"],
  "endpoints": ["GET /v1/help", "GET /v1/health", "..."]
}
```

## `GET /v1/health`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/health"
```

| `status` | अर्थ |
|---|---|
| `empty` | अभी कोई recording file नहीं |
| `ok` | Market hours में हाल का packet मिला |
| `stale` | Market hours (`09:15`–`15:30`, Mon–Fri) में आखिरी packet `API_STALE_TICK_SEC` (default 120 s) से पुराना |
| `closed` | Market hours के बाहर, या `data/nse_holidays.txt` में दी गई छुट्टी पर |

मुख्य fields:

```text
source, status, trade_date, finalized
tick_count, depth_count, depth_coverage_pct
first_ts, last_ts, last_tick_age_sec, api_time
```

## `GET /v1/sessions`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions"
```

सभी sessions नई date पहले। Finalized sessions में SQLite और Parquet files के size और SHA-256 होते हैं (पिछले version की
schema-1 sessions में `price_bands` file नहीं होती)। Manual gzip बनाया गया हो तो उसकी जानकारी भी। जो session file पढ़ी नहीं
जा सकती, वह `error` field के साथ दिखती है; बाकी sessions फिर भी मिलते हैं।

## `GET /v1/sessions/{day}/manifest`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-25/manifest"
```

Live session पर current counts और `finalized=false`। Finalized manifest publication का अंतिम निशान है; यह सब files
लिखे जाने के बाद atomic तरीके से लिखा जाता है।

```text
source, trade_date, schema_version, finalized, integrity
file, size_bytes, sha256
gzip_file, gzip_size_bytes, gzip_sha256        (optional; scheduled finalize gzip नहीं बनाता)
tick_count, depth_count, summary_count, valid_depth_count, price_band_count
depth_coverage_pct, first_ts, last_ts
parquet.{kind}.{file, rows, size_bytes, sha256, compression, lossless_sqlite_values}
```

---

## `GET /v1/ticks`

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_id` | `0` | केवल `id > after_id` |
| `limit` | `10000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/ticks?date=2026-12-25&after_id=0&limit=10000"
```

Fields:

```text
id, ts, segment, symbol, ltp, cum_vol, atp
best_bid, best_ask, oi, prev_close, day_high, day_low, last_traded_qty
```

- `id` पूरे session की event ID है; depth और price bands इसी से जुड़ते हैं।
- `last_traded_qty` केवल उसी packet की last trade quantity है (Kotak `last_trade_qty`, Angel `last_traded_quantity`,
  OpenAlgo में plugin के अनुसार `ltq`/`last_traded_quantity`/`last_trade_qty`)। यह पिछले packet से कभी नहीं भरी जाती।
  Field न आए, गलत हो या range से बाहर हो तो `null`; broker ने `0` भेजा तो `0`। INDEX में हमेशा `null`।
- `last_traded_qty` Delta-V नहीं है: दो packets के बीच कई trades हो सकते हैं। Volume के लिए `cum_vol` का अंतर लें।
- Schema-1 sessions में `last_traded_qty` record नहीं हुआ; API वहाँ `null` देती है, और उनकी ticks Parquet में यह
  column नहीं होता।

Dedup key: `(source, trade_date, id)`।

## `GET /v1/depth`

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_event_id` | `0` | केवल `event_id > after_event_id` |
| `limit` | `5000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/depth?date=2026-12-25&after_event_id=0&limit=5000"
```

Fields:

```text
event_id, receive_ts, exchange_ts, segment, symbol, token, sequence_number
levels_received, nonzero_bid_levels, nonzero_ask_levels, total_buy_qty, total_sell_qty, book_valid
bid_price_1..5, bid_qty_1..5, bid_orders_1..5
ask_price_1..5, ask_qty_1..5, ask_orders_1..5
```

`event_id = ticks.id`। Crossed, one-sided या malformed book जैसी आई वैसी रहती है और `book_valid=0` होती है।
Dedup key: `(source, trade_date, event_id)`।

## `GET /v1/price-bands`

Live feed की upper और lower circuit limits। Row केवल दो समय पर बनती है: किसी `(segment, symbol)` का पहला valid band
(`reason=session_start`) और उसके बाद हर असली बदलाव (`reason=changed`)।

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_id` | `0` | केवल `id > after_id` |
| `limit` | `5000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/price-bands?date=2026-12-25&after_id=0&limit=5000"
```

Fields:

```text
id, event_id, ts, segment, symbol, upper_circuit, lower_circuit, reason
```

- `event_id` उस tick का `id` है जिसमें यह band आया; `ts` receive time है।
- `0`, `null`, negative, non-finite या उल्टा band (`upper <= lower`) "नहीं भेजा" माना जाता है, बदलाव नहीं।
- तुलना integer paise में होती है, इसलिए float की छोटी गड़बड़ी नई row नहीं बनाती।
- INDEX के bands नहीं होते। CASH और FUT के bands अलग रखे जाते हैं।
- Recorder restart पर हर symbol का आखिरी band पढ़ा जाता है, इसलिए वही band दोबारा नहीं लिखा जाता।
- Angel में circuit limits केवल SNAP_QUOTE packets में आती हैं। OpenAlgo में यह broker plugin पर निर्भर है।
- Schema-1 sessions में यह table नहीं है; endpoint खाली page देता है। अगर उसी दिन file upgrade हुई, तो
  `SCHEMA_MIGRATED` feed event के बाद की पहली row "यहाँ पहली बार देखा गया band" है, session की असली शुरुआत नहीं।

किसी समय `t` पर band: उस symbol की वह आखिरी row जिसका `ts <= t` हो।
Dedup key: `(source, trade_date, id)`।

## `GET /v1/feed-events`

| Query | Default |
|---|---:|
| `date` | required |
| `after_id` | `0` |
| `limit` | `5000` (`1..API_MAX_ROWS`) |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/feed-events?date=2026-12-25&after_id=0&limit=5000"
```

Fields: `id`, `ts`, `event_type`, `gap_sec`, `message`। Event types:

```text
CONNECT, DISCONNECT, RECONNECT, RESTART_GAP, STALE_FEED
FEED_WARNING, FEED_ERROR, AUTH_ERROR, SUBSCRIPTION_ERROR, SESSION_END, SCHEMA_MIGRATED
```

`SCHEMA_MIGRATED` बताता है कि उसी दिन की schema-1 file इस समय upgrade हुई: इससे पहले के ticks में LTQ नहीं है और
bands इसी समय से record होने लगे। Dedup key: `(source, trade_date, id)`।

## `GET /v1/depth-summary`

केवल बंद और immutable minutes। Writer का committed watermark `closed_before` तय करता है कि कौन-से minutes published
हैं: किसी minute का पहला packet (या idle clock) पिछले minute के सभी symbols को एक transaction में बंद करता है और उसी
transaction में watermark बढ़ाता है। Endpoint केवल `minute_ts < closed_before` rows देता है, इसलिए cursor के पीछे कोई
row बाद में नहीं आती और published row restart पर नहीं बदलती।

Publish कब होता है: live feed में अगले minute के पहले packet के साथ। Feed चुप हो तो minute खत्म होने के 40 seconds
बाद (`SUMMARY_IDLE_GRACE_SEC`); यह समय सबसे धीमे outage detector से लंबा है, ताकि outage वाले minute को
`missing_data_flag=1` मिले। आखिरी minute session बंद होने पर publish होता है।

| Query | Default |
|---|---:|
| `date` | required |
| `after_minute_ts` | `0` |
| `after_segment` | खाली |
| `after_symbol` | खाली |
| `limit` | `5000` (`1..API_MAX_ROWS`) |
| `symbol` | सभी |

```bash
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/depth-summary?date=2026-12-25&after_minute_ts=0&after_segment=&after_symbol="
```

Cursor:

```json
{"next_after": {"minute_ts": 1798151400, "segment": "CASH", "symbol": "SBIN"}}
```

Fields:

```text
Identity:   minute_ts, segment, symbol, first_event_id, last_event_id
Coverage:   packet_count, depth_packet_count, invalid_book_count, observed_seconds, missing_data_flag
Price:      open, high, low, close, volume_start, volume_end, volume_delta, interval_vwap, atp_close
Spread:     spread_bps_time_avg, spread_bps_packet_p90, spread_bps_max
Book:       bid_value_top5_time_avg, ask_value_top5_time_avg, book_imbalance_time_avg, book_imbalance_close
Activity:   bid/ask_avg_order_size_time_avg, bid/ask_update_count, bid/ask_cancel_candidate_count,
            bid/ask_refill_candidate_count, estimated_buy/sell_aggressor_volume, liquidity_collapse_count
```

`missing_data_flag=1`: disconnect या restart gap, कोई packet नहीं, या (INDEX छोड़कर) 45 seconds से कम valid-book
observation। INDEX में depth नहीं होती, इसलिए उस पर observation नियम लागू नहीं।
Dedup key: `(source, minute_ts, segment, symbol)`।

---

## `GET /v1/eod/health`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/eod/health"
```

`status`: `empty` (file या table नहीं), `ok` (latest session 5 दिन से नया), `stale`, या `incomplete` (कोई session
verification में fail, या file पढ़ी नहीं जा सकी)।

```text
rows, sessions, verified_sessions, incomplete_sessions, first_date, last_date, age_days
```

## `GET /v1/eod`

केवल verified NSE `SERIES=EQ` sessions। कोई भी stored session verification में fail हो तो पूरा endpoint `409` देता है।

| Query | Default | अर्थ |
|---|---:|---|
| `after_date` | खाली | Cursor date |
| `after_symbol` | खाली | Cursor symbol |
| `start` | — | इस date से (inclusive) |
| `end` | — | इस date तक (inclusive) |
| `symbol` | सभी | एक symbol का इतिहास |
| `limit` | `5000` | `1..API_MAX_ROWS` |

```bash
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/eod?after_date=&after_symbol=&start=2026-01-01&end=2026-12-31&limit=5000"
```

Cursor: `{"next_after": {"trade_date": "2026-12-25", "symbol": "SBIN"}}`

Fields: `symbol, trade_date, open, high, low, close, tot_vol, deliv_qty, deliv_pct`। Dedup key: `(trade_date, symbol)`।

---

## `GET /v1/sessions/{day}/file`

```bash
curl --fail --remote-name --remote-header-name \
  -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-25/file"
```

Finalized session की standalone, verified SQLite file। Manifest में gzip हो तो `.db.gz` आती है (scheduled finalize gzip
नहीं बनाता)। Live या publish न हुई session पर `409`। Filename, size और SHA-256 manifest से खुद भी मिलाएँ।

Retention cleanup के बाद SQLite नहीं रहती: तब `ticks`, `depth`, `price-bands`, `feed-events`, `depth-summary` और snapshot
POST `410` देते हैं, यह endpoint `404` देता है, और Parquet files मिलती रहती हैं।

## `GET /v1/sessions/{day}/parquet/{kind}`

```text
kind = ticks | depth | summary_1m | feed_events | session_meta | price_bands
```

```bash
curl --fail -H "Authorization: Bearer $TOKEN" -o ticks.parquet \
  "$BASE/v1/sessions/2026-12-25/parquet/ticks"
```

हर finalized session में छह files होती हैं; schema-1 sessions में `price_bands` नहीं होती। Parquet में SQLite की values
बिना बदलाव (lossless) हैं: INTEGER → int64, REAL → float64, TEXT → string, और nullable columns nullable रहते हैं।

Server file को `O_NOFOLLOW` से खोलता है, उसी descriptor पर manifest का size और SHA-256 मिलाता है और वही descriptor
stream करता है। Disk पर कोई copy नहीं बनती, और path बाद में बदल जाए तो भी verified file ही जाती है। Consumer downloaded
bytes का SHA-256 manifest से ज़रूर मिलाए। Size limit और एक साथ downloads की limit लागू हैं; client stream शुरू होने से
पहले disconnect हो जाए तो भी download slot खाली हो जाता है। Binary files gzip-compress नहीं होतीं और `Content-Length`
सही रहता है।

## `POST /v1/sessions/{day}/snapshot`

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-25/snapshot"
```

Live SQLite का integrity-checked backup बनाता है:

```json
{
  "source": "kotak",
  "date": "2026-12-25",
  "file": "kotak_full_2026-12-25.snapshot.db",
  "size_bytes": 65536,
  "sha256": "..."
}
```

Live `.db`, `-wal` और `-shm` files सीधे copy न करें।

## `GET /v1/sessions/{day}/snapshot`

```bash
curl --fail -H "Authorization: Bearer $TOKEN" -o snapshot.db "$BASE/v1/sessions/2026-12-25/snapshot"
```

आखिरी बनाया गया snapshot। यह हर POST पर बदलता है, इसलिए POST response का checksum रखें। पूरे दिन के data के लिए
Parquet बेहतर है।

---

## Consumer कैसे लिखें

हर source और trade date के cursors अलग रखें:

```text
ticks        -> after_id
depth        -> after_event_id
price bands  -> after_id
feed events  -> after_id
summary      -> after_minute_ts + after_segment + after_symbol
EOD          -> after_date + after_symbol
```

हर page के लिए:

1. Saved cursor से page लें।
2. Rows को एक transaction में insert/upsert करें (dedup key से)।
3. Transaction commit करें।
4. Commit के बाद ही पूरा `next_after` save करें।
5. खाली page पर cursor न बदलें; थोड़ी देर बाद फिर poll करें।

Finalized manifest आने के बाद पूरे दिन का data Parquet से लें और checksum मिलाएँ।

### EOD primary और failover

Kotak या Angel में से एक को EOD primary और दूसरे को comparison/failover रखें:

1. दोनों `/v1/eod/health` पर `status=ok` दें।
2. दोनों का `last_date` एक हो।
3. एक ही `(trade_date, symbol)` की rows मिलाकर देखें।
4. दोनों sources को बिना जाँचे एक साथ ingest न करें।

## Security

- API को केवल `127.0.0.1` या exact WireGuard address पर bind करें; public plain HTTP पर token न भेजें।
- Port `8787` केवल consumer के WireGuard peer के लिए खोलें।
- Tokens source-specific हैं; mode-0600 file या secret store में रखें।
- Finalized files का checksum manifest से मिलाएँ।
- Consumer को broker credentials की ज़रूरत नहीं है; उसे केवल read-only token दें।

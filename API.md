# Data-Recorder API

हर recorder server (Kotak, Angel या OpenAlgo) की अपनी API है, जिसका अपना base URL, token, source name और local data है।

| | |
|---|---|
| Transport | HTTP, केवल loopback या WireGuard पर |
| Authentication | हर source का अलग bearer token |
| Access | Read-only |
| Delivery | Cursor pagination, at-least-once |

API market data नहीं बदलती और कोई order नहीं भेजती। Snapshot POST केवल एक backup file बनाता है।

## Quick start

```bash
export BASE=http://10.20.0.2:8787
export TOKEN='<source-specific-token>'

curl --fail --silent --show-error -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
```

Interactive documentation `GET /docs` (Swagger; **Authorize** में token दें) और `GET /openapi.json` पर है। इन्हें भी केवल
loopback या WireGuard से खोलें।

## Authentication

हर `/v1/*` request में यह header चाहिए:

```http
Authorization: Bearer <token>
```

- Installer token `/etc/data-recorder-SOURCE.env` में बनाता है। हर source का token अलग है; उन्हें अलग रखें।
- Token न हो या गलत हो तो `401`। Non-ASCII token भी `401` पाता है।
- Server पर token configured न हो (32 characters से छोटा) तो `503`।
- Token की तुलना constant-time होती है।

## Conventions

| Item | Format |
|---|---|
| Trade date | `YYYY-MM-DD` |
| Packet time (`ts`, `receive_ts`) | Unix seconds (float) |
| `minute_ts` | Minute की शुरुआत, Unix seconds |
| Server schedule | Asia/Kolkata |
| Symbol | Uppercase (query में lowercase भी चलता है) |
| Page order | Cursor key ascending |

- हर paginated endpoint पर `1 <= limit <= API_MAX_ROWS` (default `50000`); इससे बाहर की value `422` देती है।
- Numeric cursor (`after_id`, `after_event_id`, `after_minute_ts`) signed 64-bit range में होना चाहिए; बाहर की value
  `422` देती है।
- Date का केवल format जाँचा जाता है। सही format की असंभव date पर `404` या खाली page मिल सकता है।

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
| `404` | Session, EOD database, snapshot या artifact नहीं मिला; snapshot record पढ़ा न जा सके |
| `409` | Unverified EOD; publish न हुआ, बदला हुआ या unsafe artifact; checksum या size mismatch, या manifest में size न हो; corrupt `.manifest.json`; corrupt, अधूरी या 0-byte SQLite file (हर endpoint पर) |
| `410` | Session की SQLite retention cleanup में हट चुकी है; उसकी Parquet files लें |
| `413` | Artifact configured size limit से बड़ा |
| `422` | Query parameter गलत |
| `429` | एक साथ चल रहे downloads की limit भरी है |
| `503` | Server पर token configured नहीं, उसी समय snapshot बन रहा है (`Retry-After` देखें), या SQLite file उस समय locked है |

Error body FastAPI का standard है: `{"detail": "..."}`।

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
| GET | `/v1/depth-summary` | बंद one-minute summaries |
| GET | `/v1/eod/health` | EOD verification और freshness |
| GET | `/v1/eod` | Verified NSE EQ EOD rows |
| GET | `/v1/sessions/{day}/file` | Finalized SQLite (या optional gzip) |
| GET | `/v1/sessions/{day}/parquet/{kind}` | Verified Parquet file |
| POST | `/v1/sessions/{day}/snapshot` | Live SQLite का consistent backup बनाना |
| GET | `/v1/sessions/{day}/snapshot` | आखिरी snapshot का verified download |

---

## Service

### `GET /v1/help`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
```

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

### `GET /v1/health`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/health"
```

सबसे नई session file की हालत:

| `status` | अर्थ |
|---|---|
| `empty` | अभी कोई recording file नहीं |
| `ok` | Market hours में हाल का packet मिला |
| `stale` | Market hours (`09:15`–`15:30`, Mon–Fri) में आखिरी packet `API_STALE_TICK_SEC` (default 120 s) से पुराना, या अभी तक कोई packet नहीं |
| `closed` | Market hours के बाहर, या `data/nse_holidays.txt` में दी गई छुट्टी (`holiday: true`) |

```text
source, status, holiday, trade_date, finalized
tick_count, depth_count, depth_coverage_pct
first_ts, last_ts, last_tick_age_sec, api_time
```

- Session में अभी कोई tick नहीं हो तो `first_ts`, `last_ts` और `last_tick_age_sec` `null` होते हैं।
- Live session में `depth_coverage_pct` अब तक के CASH/FUT ticks पर गिना जाता है।
- सबसे नई session का `.manifest.json` या SQLite file corrupt हो तो `409`।

---

## Sessions

### `GET /v1/sessions`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions"
```

सभी sessions, नई date पहले। Finalized sessions में SQLite और Parquet files के size और SHA-256 होते हैं, और manual gzip
बना हो तो उसकी जानकारी भी। कोई session file या manifest पढ़ा न जा सके तो endpoint fail नहीं होता; उस date की entry में
`"error": "unreadable: ..."` आता है।

### `GET /v1/sessions/{day}/manifest`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-25/manifest"
```

Live session पर current counts और `finalized=false`। Finalized manifest publication का अंतिम निशान है: सारी files लिखे जाने
के बाद ही यह atomic तरीके से लिखा जाता है। Manifest पढ़ा न जा सके या JSON object न हो तो `409`।

```text
source, trade_date, schema_version, finalized, integrity
file, size_bytes, sha256
gzip_file, gzip_size_bytes, gzip_sha256        (optional; scheduled finalize gzip नहीं बनाता)
tick_count, depth_count, summary_count, valid_depth_count, price_band_count
depth_coverage_pct, first_ts, last_ts
parquet.{kind}.{file, rows, size_bytes, sha256, compression, lossless_sqlite_values}
```

---

## Market data

### `GET /v1/ticks`

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_id` | `0` | केवल `id > after_id` |
| `limit` | `10000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/ticks?date=2026-12-25&after_id=0&limit=10000"
```

```text
id, ts, segment, symbol, ltp, cum_vol, atp
best_bid, best_ask, oi, prev_close, day_high, day_low, last_traded_qty
```

- `id` पूरे session की event ID है; depth और price bands इसी से जुड़ते हैं।
- हर stored tick में `ltp > 0`, और `cum_vol` और `oi` negative नहीं होते। Partial packet के missing fields उसी symbol की
  पिछली value से भरे होते हैं। ATP, bid/ask, previous close या day high/low में `0` का अर्थ "नहीं आया" है।
- `last_traded_qty` केवल उसी packet की last trade quantity है: Kotak `last_trade_qty`, Angel `last_traded_quantity`,
  OpenAlgo में plugin के अनुसार `ltq`/`last_traded_quantity`/`last_trade_qty`। यह पिछले packet से कभी नहीं भरी जाती।
  Field न आए, गलत हो या range से बाहर हो तो `null`; broker ने `0` भेजा तो `0`; INDEX में हमेशा `null`।
- `last_traded_qty` Delta-V नहीं है, क्योंकि दो packets के बीच कई trades हो सकते हैं। Volume के लिए `cum_vol` का अंतर लें।
- LTQ से पहले बनी (schema 1) sessions में API `null` देती है, और उनकी ticks Parquet में यह column नहीं होता।

Dedup key: `(source, trade_date, id)`।

### `GET /v1/depth`

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_event_id` | `0` | केवल `event_id > after_event_id` |
| `limit` | `5000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/depth?date=2026-12-25&after_event_id=0&limit=5000"
```

```text
event_id, receive_ts, exchange_ts, segment, symbol, token, sequence_number
levels_received, nonzero_bid_levels, nonzero_ask_levels, total_buy_qty, total_sell_qty, book_valid
bid_price_1..5, bid_qty_1..5, bid_orders_1..5
ask_price_1..5, ask_qty_1..5, ask_orders_1..5
```

- `event_id = ticks.id`।
- Crossed, one-sided या malformed book जैसी आई वैसी रहती है, `book_valid=0` के साथ।
- Exchange time, sequence या totals पढ़ने लायक न हों तो वे `null` होते हैं।

Dedup key: `(source, trade_date, event_id)`।

### `GET /v1/price-bands`

Live feed की upper और lower circuit limits। Row केवल दो समय पर बनती है: किसी `(segment, symbol)` का पहला valid band
(`reason=session_start`), और उसके बाद हर असली बदलाव (`reason=changed`)।

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_id` | `0` | केवल `id > after_id` |
| `limit` | `5000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/price-bands?date=2026-12-25&after_id=0&limit=5000"
```

```text
id, event_id, ts, segment, symbol, upper_circuit, lower_circuit, reason
```

- `event_id` उस tick का `id` है जिसमें यह band आया; `ts` receive time है।
- `0`, `null`, खाली, negative, non-finite, आधे paise से छोटा, या उल्टा band (`upper <= lower`) "नहीं भेजा" माना जाता है,
  बदलाव नहीं।
- तुलना integer paise में होती है, इसलिए float की छोटी गड़बड़ी नई row नहीं बनाती।
- INDEX के bands नहीं होते। CASH और FUT के bands अलग रहते हैं।
- Recorder restart पर हर symbol का आखिरी band पढ़ा जाता है, इसलिए वही band दोबारा नहीं लिखा जाता।
- Angel में circuit limits केवल SNAP_QUOTE packets में आती हैं; OpenAlgo में यह broker plugin पर निर्भर है।
- Schema 1 sessions में यह table नहीं होती, इसलिए endpoint खाली page देता है। File उसी trading day पर upgrade हुई हो तो
  `SCHEMA_MIGRATED` event के बाद की पहली row "यहाँ पहली बार देखा गया band" है, session की असली शुरुआत नहीं।

किसी समय `t` पर band: उस symbol की वह आखिरी row जिसका `ts <= t` हो। Dedup key: `(source, trade_date, id)`।

### `GET /v1/feed-events`

| Query | Default |
|---|---:|
| `date` | required |
| `after_id` | `0` |
| `limit` | `5000` (`1..API_MAX_ROWS`) |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/feed-events?date=2026-12-25&after_id=0&limit=5000"
```

Fields: `id`, `ts`, `event_type`, `gap_sec`, `message`।

| `event_type` | अर्थ |
|---|---|
| `CONNECT` | Recorder process ने recording शुरू की (OpenAlgo में: process का पहला सफल authentication) |
| `DISCONNECT` | Feed टूटा; `ts` gap की शुरुआत है, जिसमें pre-open का समय नहीं गिना जाता |
| `RECONNECT` | Feed वापस आया; `gap_sec` पिछले DISCONNECT से |
| `RESTART_GAP` | Recorder process restart के बीच का gap |
| `STALE_FEED` | OpenAlgo: subscribed feed market hours में चुप रहा; reconnect से पहले |
| `FEED_WARNING` | खराब packet या message: पहले 20 अलग-अलग, उससे ज़्यादा हों तो session बंद होने पर कुल गिनती |
| `FEED_ERROR` | OpenAlgo: socket error या proxy का error frame |
| `AUTH_ERROR` | OpenAlgo: authentication refuse हुआ |
| `SUBSCRIPTION_ERROR` | OpenAlgo: subscription acknowledgement fail, अधूरा या malformed |
| `SESSION_END` | Session बंद हुआ |
| `SCHEMA_MIGRATED` | उसी दिन की schema 1 file इस समय upgrade हुई: इससे पहले के ticks में LTQ नहीं है, और bands इसी समय से record होने लगे |

Dedup key: `(source, trade_date, id)`।

### `GET /v1/depth-summary`

केवल बंद और immutable minutes। Writer का committed watermark `closed_before` तय करता है कि कौन-से minutes published हैं।
किसी minute का पहला packet (या idle clock) पिछले minute के सभी symbols एक transaction में बंद करता है और उसी transaction
में watermark बढ़ाता है। Endpoint केवल `minute_ts < closed_before` rows देता है, इसलिए cursor के पीछे कोई row बाद में नहीं
आती और published row restart पर नहीं बदलती।

Publish का समय:

- Live feed में अगले minute के पहले packet के साथ।
- Feed चुप हो तो minute खत्म होने के 40 seconds बाद (`SUMMARY_IDLE_GRACE_SEC`)। यह सबसे धीमे outage detector से लंबा है,
  ताकि outage वाले minute को `missing_data_flag=1` मिले।
- आखिरी minute session बंद होने पर।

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

```json
{"next_after": {"minute_ts": 1798151400, "segment": "CASH", "symbol": "SBIN"}}
```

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

## EOD

### `GET /v1/eod/health`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/eod/health"
```

| `status` | अर्थ |
|---|---|
| `empty` | Database या table अभी नहीं, या table में अभी कोई row नहीं |
| `ok` | सारे sessions verified, और latest session 5 दिन से नया |
| `stale` | सारे sessions verified, पर latest session 5 दिन से पुराना |
| `incomplete` | कोई stored session verification में fail, या उसका verification record नहीं |

```text
rows, sessions, verified_sessions, incomplete_sessions, first_date, last_date, age_days
```

### `GET /v1/eod`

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

## Files

सभी downloads एक ही तरह verify होते हैं:

1. Manifest या record में checksum हो, और size एक non-negative integer हो; नहीं तो `409`।
2. Server file को directory descriptor के सापेक्ष `O_NOFOLLOW` से खोलता है, इसलिए symlink उसे कहीं और नहीं ले जा सकता।
3. उसी descriptor पर जाँचता है कि file regular है और उसका size दर्ज size से मिलता है। Directory या दूसरी तरह की file
   `409` पाती है।
4. उसी descriptor पर SHA-256 मिलाता है और वही descriptor stream करता है। Disk पर कोई copy नहीं बनती, और path बाद में बदल
   जाए तो भी verified file ही जाती है।

- Hash पूरा होने से पहले कोई byte नहीं भेजा जाता, इसलिए कई GB की file पर पहला byte आने में कुछ seconds लग सकते हैं।
  Client का read timeout उसी हिसाब से रखें।
- Size limit (`413`, default 20 GiB) और एक साथ downloads की limit (`429`, default 2) लागू हैं। Client stream शुरू होने से
  पहले disconnect हो जाए तो भी download slot और descriptor खाली होते हैं; किसी rejection पर descriptor खुला नहीं रहता।
- Binary files gzip-compress नहीं होतीं और `Content-Length` सही रहता है।
- Consumer downloaded bytes का SHA-256 खुद भी मिलाए।

### `GET /v1/sessions/{day}/file`

```bash
curl --fail --remote-name --remote-header-name \
  -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-25/file"
```

Finalized session की standalone, verified SQLite file। यह rollback-journal mode में है, इसलिए खोलने के लिए `-wal`/`-shm`
नहीं चाहिए। Manifest में gzip हो तो `.db.gz` आती है (scheduled finalize gzip नहीं बनाता)।

`409` कब आता है:

- Session live है या publish नहीं हुई।
- Manifest corrupt है।
- Finalize के बाद DB दोबारा खुला (नए manifest का इंतज़ार करें)।
- SQLite file पढ़ी न जा सके या corrupt हो।

Retention cleanup के बाद SQLite नहीं रहती। तब `ticks`, `depth`, `price-bands`, `feed-events`, `depth-summary` और snapshot
POST `410` देते हैं, और Parquet files मिलती रहती हैं। यह endpoint तब `404` देता है; manifest में gzip हो और `.db.gz` बची
हो तो verified `.db.gz` आती रहती है।

### `GET /v1/sessions/{day}/parquet/{kind}`

```text
kind = ticks | depth | summary_1m | feed_events | session_meta | price_bands
```

```bash
curl --fail -H "Authorization: Bearer $TOKEN" -o ticks.parquet \
  "$BASE/v1/sessions/2026-12-25/parquet/ticks"
```

- हर finalized session में छह files होती हैं। अपवाद: जो schema 1 session `price_bands` से पहले finalize हो चुकी थी, उसमें
  `price_bands` file नहीं होती। Schema 1 की जो file बाद में finalize होती है, वह upgrade होकर छह files बनाती है (खाली
  `price_bands` सहित)।
- Parquet में SQLite की values बिना बदलाव हैं: INTEGER → int64, REAL → float64, TEXT → string, और nullable columns
  nullable रहते हैं।
- Manifest नहीं मिला या उसमें यह kind नहीं है तो `404`। Manifest corrupt है, या उसकी Parquet entry गलत है, तो `409`।

### `POST /v1/sessions/{day}/snapshot`

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-25/snapshot"
```

Live SQLite का integrity-checked backup, rollback-journal mode में। Size और SHA-256 एक record में दर्ज होते हैं, जिससे GET
download को मिलाता है।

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

### `GET /v1/sessions/{day}/snapshot`

```bash
curl --fail -H "Authorization: Bearer $TOKEN" -o snapshot.db "$BASE/v1/sessions/2026-12-25/snapshot"
```

आखिरी बनाया गया snapshot, ऊपर लिखे verified download से।

| Status | कब |
|---:|---|
| `404` | POST नहीं हुआ, या snapshot record पढ़ा न जा सके या JSON object न हो |
| `409` | Snapshot file record से न मिले, missing हो या symlink हो |
| `503` | उसी समय नया snapshot बन रहा है; `Retry-After: 5` |

Snapshot हर POST पर बदलता है, इसलिए POST response का checksum रखें। पूरे दिन के data के लिए Parquet बेहतर है।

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
- Consumer को broker credentials की ज़रूरत नहीं; उसे केवल read-only token दें।

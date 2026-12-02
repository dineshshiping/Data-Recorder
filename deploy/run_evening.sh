#!/usr/bin/env bash
# Evening job (data-recorder-eod.timer, Mon-Fri 18:45 IST):
#  1. NSE EOD bhavcopy -> data/sniper_core.db (python eod_loader.py)
#  2. today's recording summary to Telegram (ticks, first/last time, stocks)
#  3. recordings older than KEEP_DAYS days -> .db.gz (checked with gzip -t before the .db is removed). Never deletes data.
#  4. disk space warning below MIN_FREE_GB
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$HERE")"
cd "$REPO" || exit 1
source "$HERE/common.sh"
DAY="$(today)"
LOG="$REPO/logs/evening_${DAY}.log"
mkdir -p "$REPO/logs"
KEEP_DAYS="${KEEP_DAYS:-3}"
MIN_FREE_GB="${MIN_FREE_GB:-5}"
log() { echo "[$(TZ=Asia/Kolkata date '+%F %T')] [EVENING] $*" | tee -a "$LOG"; }

if [ "$(dow)" -gt 5 ]; then echo "weekend, nothing to do"; exit 0; fi

log "EOD bhavcopy..."
if ${EOD_CMD:-$PY -u eod_loader.py} >>"$LOG" 2>&1; then eod="EOD ok"; else eod="EOD FAILED (see logs/evening_${DAY}.log)"; fi
log "$eod"

summary="$("$PY" - "$REPO/recordings/ticks_${DAY}.db" <<'EOF'
import datetime as dt, os, sqlite3, sys
p = sys.argv[1]
if not os.path.exists(p):
    print("no recording today"); sys.exit()
c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
n, t0, t1, s = c.execute("select count(*), min(ts), max(ts), count(distinct symbol) from ticks").fetchone()
ist = dt.timezone(dt.timedelta(hours=5, minutes=30))
f = lambda t: dt.datetime.fromtimestamp(t, ist).strftime("%H:%M:%S") if t else "-"
print(f"{n:,} ticks | {f(t0)} - {f(t1)} | {s} symbols | {os.path.getsize(p) / 1e6:.0f} MB")
EOF
)"
log "recording: $summary"

zipped=0
for f in "$REPO"/recordings/ticks_*.db; do
    [ -e "$f" ] || continue
    d="$(basename "$f" .db)"; d="${d#ticks_}"
    [ "$d" = "$DAY" ] && continue
    age=$(( ( $(date -d "$DAY" +%s) - $(date -d "$d" +%s 2>/dev/null || echo 0) ) / 86400 ))
    [ "$age" -lt "$KEEP_DAYS" ] && continue
    [ -e "$f.gz" ] && { log "skip $f (.gz already exists)"; continue; }
    "$PY" -c "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('PRAGMA wal_checkpoint(TRUNCATE)'); c.close()" "$f" \
        && gzip -k -6 "$f" && gzip -t "$f.gz" && rm -f "$f" "$f-wal" "$f-shm" && zipped=$((zipped + 1)) \
        && log "compressed $(basename "$f") -> $(du -h "$f.gz" | cut -f1)" || log "compress FAILED for $f (original kept)"
done

free_gb=$(df -P -BG "$REPO" | awk 'NR==2 {gsub("G","",$4); print $4}')
used="$(du -sh "$REPO/recordings" 2>/dev/null | cut -f1)"
log "disk: ${free_gb} GB free | recordings ${used} | compressed today: ${zipped}"
msg="📊 Evening $DAY: $summary | $eod | free disk ${free_gb} GB (recordings ${used})"
[ "${free_gb:-0}" -lt "$MIN_FREE_GB" ] && msg="$msg ⚠️ LOW DISK: less than ${MIN_FREE_GB} GB free!"
tg "$msg"

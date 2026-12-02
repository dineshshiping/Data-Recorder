#!/usr/bin/env bash
# Daily Kotak recording. Started by systemd (data-recorder.timer): Mon-Fri 08:58 IST and 2 min after every boot.
#  - only Mon-Fri, only between 08:50 and 15:30 IST; skips dates in deploy/holidays.txt
#  - never starts a second recorder (record_today.py or main.py --mode LIVE already running -> exit)
#  - crash during the day -> restart (max 3 starts); after a reboot it continues in the same day's DB file
#  - LOGIN / .env failure -> NO retry (repeated bad MPIN can lock the Kotak account)
#  - Telegram messages on start / problem / finish (TELEGRAM_* in .env, optional)
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$HERE")"
cd "$REPO" || exit 1
source "$HERE/common.sh"

DAY="$(today)"
LOG="$REPO/logs/record_${DAY}.log"
mkdir -p "$REPO/logs"
MAX_STARTS="${MAX_STARTS:-3}"
RESTART_WAIT="${RESTART_WAIT:-60}"
RECORDER_CMD="${RECORDER_CMD:-$PY -u record_today.py}"
log() { echo "[$(TZ=Asia/Kolkata date '+%F %T')] [AUTO] $*" | tee -a "$LOG"; }
STOPPING=""
trap 'STOPPING=1' INT TERM   # systemctl stop / shutdown: let the recorder flush, then leave without restarting

if [ "$(dow)" -gt 5 ]; then echo "weekend, nothing to do"; exit 0; fi
if [ "$(hhmm)" -lt 850 ] || [ "$(hhmm)" -ge 1530 ]; then echo "outside 08:50-15:30 IST, nothing to do"; exit 0; fi
if [ -f "$HERE/holidays.txt" ] && grep -qx "$DAY" "$HERE/holidays.txt"; then
    log "holiday listed in deploy/holidays.txt, not recording"; exit 0
fi
already_running() {  # only real python processes count (not e.g. "nano record_today.py" or "tail ... record_today.py")
    ps -eo comm=,args= | awk '$1 ~ /^python/ && ($0 ~ /record_today\.py/ || $0 ~ /main\.py --mode LIVE/)' | grep -q .
}
if already_running; then
    log "a recorder is already running (record_today.py or main.py LIVE), not starting a second one"
    exit 0
fi

starts=0
while [ "$starts" -lt "$MAX_STARTS" ]; do
    starts=$((starts + 1))
    mark=0
    [ -f "$LOG" ] && mark=$(wc -l <"$LOG")
    log "start $starts/$MAX_STARTS: $RECORDER_CMD"
    [ "$starts" -eq 1 ] && tg "🟢 Auto recording started ($DAY $(TZ=Asia/Kolkata date +%H:%M) IST)."
    $RECORDER_CMD >>"$LOG" 2>&1
    rc=$?
    if [ -n "$STOPPING" ]; then
        log "stop requested (systemctl stop / shutdown). Recorder exited $rc, not restarting."
        exit 0
    fi
    run_out="$(tail -n +"$((mark + 1))" "$LOG")"
    saved="$(echo "$run_out" | grep -o 'Saved [0-9]* ticks' | tail -1)"
    if echo "$run_out" | grep -q "login failed\|Missing/empty in .env\|must start with +91"; then
        log "LOGIN / .env problem (exit $rc). Not retrying, to protect the Kotak account."
        tg "❌ Auto recording: Kotak LOGIN failed. Not retrying. Check .env / MPIN / TOTP, then start by hand."
        exit 1
    fi
    if [ "$rc" -eq 0 ] && [ "$(hhmm)" -ge 1534 ]; then
        log "finished normally. $saved"
        tg "✅ Auto recording finished ($DAY). ${saved:-no ticks saved}"
        exit 0
    fi
    if [ "$(hhmm)" -ge 1530 ]; then
        log "stopped (exit $rc) near the close, not restarting. $saved"
        tg "ℹ️ Auto recording stopped (exit $rc) near the close. ${saved}"
        exit 0
    fi
    log "recorder stopped early (exit $rc). Restart in ${RESTART_WAIT}s. $saved"
    tg "⚠️ Auto recording stopped early (exit $rc) at $(TZ=Asia/Kolkata date +%H:%M). Restarting ($starts/$MAX_STARTS)."
    sleep "$RESTART_WAIT"
done
log "gave up after $MAX_STARTS starts"
tg "❌ Auto recording gave up after $MAX_STARTS starts. See logs/record_${DAY}.log"
exit 1

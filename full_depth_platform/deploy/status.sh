#!/usr/bin/env bash
set -uo pipefail
SRC="${1:-kotak}"
UNIT="full-depth-$SRC"
ENV="/etc/full-depth-$SRC.env"
[ -f "$ENV" ] || { echo "missing $ENV"; exit 1; }
set -a; source "$ENV"; set +a
echo "== $SRC | $(TZ=Asia/Kolkata date '+%F %T IST')"
for x in api recorder finalize.timer eod.timer; do printf '%-32s %s\n' "$UNIT-$x" "$(systemctl is-active "$UNIT-$x" 2>/dev/null)"; done
systemctl list-timers --all | grep -E "NEXT|$UNIT" || true
echo "== last EOD service result"
systemctl show "$UNIT-eod.service" -p Result -p ExecMainStatus -p ActiveEnterTimestamp --no-pager 2>/dev/null || true
ls -lh "$RECORDINGS_DIR"/*"$(TZ=Asia/Kolkata date +%F)"*.db 2>/dev/null || echo "no DB today"
curl -s -H "Authorization: Bearer $DATA_API_TOKEN" http://127.0.0.1:8787/v1/health || true
echo
echo "== EOD health"
curl -s -H "Authorization: Bearer $DATA_API_TOKEN" http://127.0.0.1:8787/v1/eod/health || true
echo
df -h "$RECORDINGS_DIR" | tail -1
du -sh "$RECORDINGS_DIR" 2>/dev/null

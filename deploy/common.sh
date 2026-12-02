# shared helpers (sourced). Needs REPO set.
PY="$REPO/venv/bin/python"
[ -x "$PY" ] || PY="$(command -v python3)"

# IST clock (FAKE_* only for testing)
hhmm() {
    if [ -n "${FAKE_HHMM_FILE:-}" ]; then cat "$FAKE_HHMM_FILE"; return; fi
    echo "${FAKE_HHMM:-$(TZ=Asia/Kolkata date +%H%M)}" | sed 's/^0*//;s/^$/0/'
}
dow() { echo "${FAKE_DOW:-$(TZ=Asia/Kolkata date +%u)}"; }          # 1 = Monday ... 7 = Sunday
today() { echo "${FAKE_DATE:-$(TZ=Asia/Kolkata date +%F)}"; }

# Telegram message using TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID from .env. Silent if not configured.
tg() {
    [ -n "${TG_DRY:-}" ] && { echo "[TG] $*"; return 0; }
    local tok chat
    tok="$(grep -E '^TELEGRAM_BOT_TOKEN=' "$REPO/.env" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"'"'"' \r')"
    chat="$(grep -E '^TELEGRAM_CHAT_ID=' "$REPO/.env" 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"'"'"' \r')"
    if [ -z "$tok" ] || [ -z "$chat" ]; then return 0; fi
    curl -s -m 10 -o /dev/null "https://api.telegram.org/bot${tok}/sendMessage" \
        --data-urlencode "chat_id=${chat}" --data-urlencode "text=$*" || true
}

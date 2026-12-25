#!/usr/bin/env bash
# One server at a time:
#   bash full_depth_platform/deploy/install.sh kotak [--replace-old]
#   bash full_depth_platform/deploy/install.sh angel [--replace-old]
set -euo pipefail
SRC="${1:-}"
REPLACE="${2:-}"
[ "$SRC" = kotak ] || [ "$SRC" = angel ] || { echo "usage: $0 kotak|angel [--replace-old]"; exit 2; }
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$(dirname "$HERE")")"
SYSTEMD_DIR="${SYSTEMD_DIR:-/etc/systemd/system}"
ENV_DIR="${ENV_DIR:-/etc}"
USER_NAME="$(stat -c %U "$REPO")"
if [ "$SRC" = kotak ]; then
    PY="${PYTHON_BIN:-$REPO/venv/bin/python}"; BROKER_ENV="${BROKER_ENV_FILE:-$REPO/.env}"; PREFIX="kotak_full_"
    REC="$REPO/full_depth_data/kotak/recordings"; RECORDER="$REPO/full_depth_platform/kotak/recorder.py"
else
    PY="${PYTHON_BIN:-$REPO/angel/venv/bin/python}"; BROKER_ENV="${BROKER_ENV_FILE:-$REPO/angel/.env}"; PREFIX="angel_full_"
    REC="$REPO/full_depth_data/angel/recordings"; RECORDER="$REPO/full_depth_platform/angel/recorder.py"
fi
[ -x "$PY" ] || { echo "missing venv: $PY"; exit 1; }
[ -f "$BROKER_ENV" ] || { echo "missing broker .env: $BROKER_ENV"; exit 1; }
if pgrep -af "record_today.py|main.py --mode LIVE|full_depth_platform/.*/recorder.py" | grep -v "install.sh" >/dev/null; then
    echo "A recorder is running. Stop it before installing the replacement."; exit 1
fi
if [ "${DRY_RUN:-0}" != 1 ] && { systemctl is-enabled data-recorder.timer >/dev/null 2>&1 || systemctl is-active data-recorder.service >/dev/null 2>&1; }; then
    if [ "$REPLACE" != "--replace-old" ]; then
        echo "Old automatic recorder is enabled. Re-run with --replace-old to disable it safely."; exit 1
    fi
    systemctl disable --now data-recorder.timer 2>/dev/null || true
    systemctl stop data-recorder.service 2>/dev/null || true
fi
if [ "${SKIP_PIP:-0}" != 1 ]; then
    "$PY" -m pip install -q -r "$REPO/full_depth_platform/requirements.txt"
fi
install -d -o "$USER_NAME" -g "$(id -gn "$USER_NAME")" "$REC" "$REC/snapshots" "$REPO/logs"
TOKEN="$("$PY" -c 'import secrets; print(secrets.token_hex(32))')"
ENV_FILE="$ENV_DIR/full-depth-${SRC}.env"
cat >"$ENV_FILE" <<EOF
DATA_SOURCE=$SRC
FILE_PREFIX=$PREFIX
RECORDINGS_DIR=$REC
FULL_DEPTH_RECORDINGS_DIR=$REC
SNAPSHOT_DIR=$REC/snapshots
DATA_API_TOKEN=$TOKEN
API_MAX_ROWS=50000
COMPRESS_FINAL=0
EXPORT_PARQUET=1
FULL_DEPTH_MARKET_CLOSE=15:30
FULL_DEPTH_SHUTDOWN_TIME=15:35
PYTHONPATH=$REPO
EOF
chmod 600 "$ENV_FILE"
UNIT="full-depth-${SRC}"
cat >"$SYSTEMD_DIR/${UNIT}-recorder.service" <<EOF
[Unit]
Description=$SRC tick plus every-packet five-depth recorder
After=network-online.target time-sync.target
Wants=network-online.target
[Service]
Type=simple
User=$USER_NAME
WorkingDirectory=$REPO
EnvironmentFile=$ENV_FILE
ExecStart=$PY -u $RECORDER
KillSignal=SIGINT
TimeoutStopSec=120
Restart=no
EOF
cat >"$SYSTEMD_DIR/${UNIT}-recorder.timer" <<EOF
[Unit]
Description=Start $SRC full-depth recorder Mon-Fri 08:58 IST and after boot
[Timer]
OnCalendar=Mon..Fri *-*-* 08:58:00 Asia/Kolkata
OnBootSec=2min
Unit=${UNIT}-recorder.service
[Install]
WantedBy=timers.target
EOF
cat >"$SYSTEMD_DIR/${UNIT}-api.service" <<EOF
[Unit]
Description=$SRC read-only full-depth data API
After=network-online.target
[Service]
Type=simple
User=$USER_NAME
WorkingDirectory=$REPO
EnvironmentFile=$ENV_FILE
ExecStart=$PY -m uvicorn full_depth_platform.common.api:app --host 127.0.0.1 --port 8787
Restart=on-failure
RestartSec=5
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$REC
[Install]
WantedBy=multi-user.target
EOF
cat >"$SYSTEMD_DIR/${UNIT}-finalize.service" <<EOF
[Unit]
Description=Finalize $SRC full-depth session and write checksum
[Service]
Type=oneshot
User=$USER_NAME
WorkingDirectory=$REPO
EnvironmentFile=$ENV_FILE
ExecStart=$PY -m full_depth_platform.common.finalize_today
EOF
cat >"$SYSTEMD_DIR/${UNIT}-finalize.timer" <<EOF
[Unit]
Description=Finalize $SRC session Mon-Fri 15:45 IST
[Timer]
OnCalendar=Mon..Fri *-*-* 15:45:00 Asia/Kolkata
Persistent=true
Unit=${UNIT}-finalize.service
[Install]
WantedBy=timers.target
EOF
if [ "${DRY_RUN:-0}" = 1 ]; then
    echo "DRY_RUN: units and environment file written; systemctl skipped"
else
    systemctl daemon-reload
    systemctl enable --now "${UNIT}-api.service" "${UNIT}-recorder.timer" "${UNIT}-finalize.timer"
fi
echo
printf 'Installed %s. API: http://127.0.0.1:8787\n' "$SRC"
printf 'DATA_API_TOKEN (save privately): %s\n' "$TOKEN"
echo "Test: curl -H 'Authorization: Bearer TOKEN' http://127.0.0.1:8787/v1/health"
echo "Recorder: systemctl start ${UNIT}-recorder"

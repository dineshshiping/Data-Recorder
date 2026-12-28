#!/usr/bin/env bash
# Install, inspect or remove the systemd services of one recorder source.
#
#   sudo bash install.sh install   kotak|angel|openalgo [--replace-old]
#   sudo bash install.sh status    kotak|angel|openalgo
#   sudo bash install.sh uninstall kotak|angel|openalgo
#
# install creates the hash-locked virtualenv, /etc/data-recorder-SOURCE.env (API token, paths) and
# fourteen units: recorder (weekday 08:58 IST), API (loopback or WireGuard only), finalize (15:45),
# archive (16:15, keeps 5 days of SQLite), EOD (18:45 and 20:15) and the Telegram updates: day
# report (16:00), feed watch (every 5 minutes in market hours) and an alert for any failed unit.
# The Telegram units do nothing until TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are set in .env.
# The repository must belong to a dedicated non-root account; services run as that account with
# a read-only system.
# --replace-old also disables units left by earlier setups on this server.
# uninstall removes the units only; recordings and the env file stay.
set -euo pipefail

ACTION="${1:-}"
SRC="${2:-}"
FLAG="${3:-}"
if [[ ! "$SRC" =~ ^(kotak|angel|openalgo)$ ]]; then
  echo "usage: $0 install|status|uninstall kotak|angel|openalgo [--replace-old]"
  exit 2
fi
if [[ $EUID -ne 0 ]]; then
  echo "run with sudo"
  exit 2
fi

BASE="$(cd "$(dirname "$0")" && pwd)"
[[ "$BASE" != *" "* ]] || { echo "repository path must not contain spaces"; exit 2; }
UNIT="data-recorder-$SRC"
ENV_FILE="/etc/$UNIT.env"
PY="$BASE/venv/bin/python"
RECORDINGS="$BASE/full_depth_data/$SRC/recordings"
SYSTEMD_DIR="/etc/systemd/system"

if [[ "$ACTION" == "status" ]]; then
  [[ -f "$ENV_FILE" ]] || { echo "not installed"; exit 1; }
  # Safe to source: install writes this file from validated values only.
  set -a
  source "$ENV_FILE"
  set +a
  systemctl list-timers --all | grep -E "NEXT|$UNIT" || true
  systemctl show "$UNIT-recorder.service" -p ActiveState -p Result -p ExecMainStatus --no-pager || true
  systemctl show "$UNIT-eod.service" -p Result -p ExecMainStatus --no-pager 2>/dev/null || true
  api_get() {
    local path="$1"
    curl --silent --show-error --config - <<EOF
header = "Authorization: Bearer $DATA_API_TOKEN"
url = "http://$DATA_API_HOST:8787$path"
EOF
  }
  api_get /v1/health || true
  echo
  api_get /v1/eod/health || true
  echo
  df -h "$RECORDINGS_DIR" | tail -1
  exit
fi

if [[ "$ACTION" == "uninstall" ]]; then
  for suffix in \
    recorder.timer recorder.service api.service finalize.timer finalize.service \
    archive.timer archive.service eod.timer eod.service \
    report.timer report.service watch.timer watch.service notify@.service; do
    systemctl disable --now "$UNIT-$suffix" 2>/dev/null || true
    rm -f "$SYSTEMD_DIR/$UNIT-$suffix"
  done
  systemctl daemon-reload
  echo "services removed; recordings and $ENV_FILE kept"
  exit
fi

[[ "$ACTION" == "install" ]] || { echo "unknown action"; exit 2; }

# --- Preconditions ---
RUN_UID="$(stat -c %u "$BASE")"
RUN_GID="$(stat -c %g "$BASE")"
if [[ "$RUN_UID" -eq 0 ]]; then
  echo "repository must be owned by a dedicated non-root account before installation"
  echo "example: sudo chown -R datarecorder:datarecorder $BASE"
  exit 2
fi
[[ -f "$BASE/.env" ]] || {
  echo "create $BASE/.env from .env.example first"
  exit 1
}
command -v setpriv >/dev/null || { echo "setpriv (util-linux) is required"; exit 1; }
# Root never follows a link that the service account could have planted: chown/chmod on a link
# would hand its target (for example a file in /etc) to that account.
refuse_link() {
  local path
  for path in "$@"; do
    if [[ -L "$path" ]]; then
      echo "refusing to continue: $path is a symbolic link"
      exit 1
    fi
  done
}
# Runs a command as the service account; anything inside directories that the services can
# write (recordings, data) is created this way, so a planted link gains nothing.
as_service() {
  setpriv --reuid="$RUN_UID" --regid="$RUN_GID" --clear-groups "$@"
}
refuse_link "$BASE/.env" "$BASE/venv" "$BASE/data" "$BASE/logs" "$BASE/full_depth_data" \
  "$BASE/full_depth_data/$SRC"
# A running recorder may be using the virtualenv, so stop here before touching it.
# Only Python processes count, so an editor with a recorder file open does not block the install.
if pgrep -af "python[0-9.]* .*(record_today|kotak_recorder|angel_recorder|openalgo)\.py" \
  | grep -v install.sh >/dev/null; then
  echo "stop the running recorder first"
  exit 1
fi

# --- Virtualenv ---
[[ -x "$PY" ]] || python3 -m venv "$BASE/venv"
chown -R "$RUN_UID:$RUN_GID" "$BASE/venv"
# pip runs as the service account; every package version and file hash is pinned.
as_service "$PY" -m pip install --quiet --disable-pip-version-check --no-cache-dir --require-hashes \
  -r "$BASE/requirements.txt"
# Afterwards root owns the virtualenv, so the service account cannot modify it.
chown -R root:root "$BASE/venv"
chmod -R go-w "$BASE/venv"
chmod 600 "$BASE/.env"

# --- API bind address ---
# Allowed: 127.0.0.1, or an exact private IPv4 that is assigned to a WireGuard interface.
# Tolerates spaces, quotes, a trailing comment and Windows line endings.
RAW_API_HOST="$(sed -n 's/^[[:space:]]*DATA_API_HOST[[:space:]]*=//p' "$BASE/.env" | tail -1 \
  | tr -d '\r' | sed -e 's/[[:space:]]#.*$//' -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e "s/^[\"']//" -e "s/[\"']$//")"
RAW_API_HOST="${RAW_API_HOST:-127.0.0.1}"
API_HOST="$({ API_HOST_VALUE="$RAW_API_HOST" python3 - <<'PY'
import ipaddress
import os

value = os.environ["API_HOST_VALUE"].strip()
ip = ipaddress.ip_address(value)
allowed = ip.is_loopback or any(
    ip in network
    for network in (
        ipaddress.ip_network("10.0.0.0/8"),
        ipaddress.ip_network("172.16.0.0/12"),
        ipaddress.ip_network("192.168.0.0/16"),
    )
)
if ip.version != 4 or ip.is_unspecified or not allowed:
    raise SystemExit("DATA_API_HOST must be 127.0.0.1 or an exact private WireGuard IPv4 address")
print(ip)
PY
} 2>&1)" || { echo "$API_HOST"; exit 1; }

API_INTERFACE="lo"
if [[ "$API_HOST" != "127.0.0.1" ]]; then
  command -v ip >/dev/null || { echo "iproute2 is required for WireGuard validation"; exit 1; }
  API_INTERFACE=""
  while read -r interface; do
    [[ -n "$interface" ]] || continue
    if ip -o -4 addr show dev "$interface" \
      | awk '{print $4}' | cut -d/ -f1 | grep -Fxq "$API_HOST"; then
      API_INTERFACE="$interface"
      break
    fi
  done < <(ip -o link show type wireguard | awk -F': ' '{print $2}' | cut -d@ -f1)
  [[ -n "$API_INTERFACE" ]] || {
    echo "DATA_API_HOST=$API_HOST is not assigned to a WireGuard interface"
    exit 1
  }
fi

# --- Units from earlier setups (removed only with --replace-old) ---
legacy=(
  data-recorder.timer data-recorder.service data-recorder-eod.timer data-recorder-eod.service
  orb-paper.timer orb-paper.service momentum-paper.timer momentum-paper.service
  full-depth-kotak-api.service full-depth-angel-api.service
  full-depth-kotak-recorder.timer full-depth-angel-recorder.timer
)
if [[ "$FLAG" == "--replace-old" ]]; then
  for old_unit in "${legacy[@]}"; do
    systemctl disable --now "$old_unit" 2>/dev/null || true
    rm -f "$SYSTEMD_DIR/$old_unit"
    rm -rf "$SYSTEMD_DIR/$old_unit.d"
  done
fi

# --- Directories, env file and API token ---
refuse_link "$BASE/.env"
chown -h "$RUN_UID:$RUN_GID" "$BASE/.env"
chmod 600 "$BASE/.env"
# The services cannot write the repository root, so root may create these two parents.
install -d -m 0750 -o "$RUN_UID" -g "$RUN_GID" "$BASE/full_depth_data" "$BASE/full_depth_data/$SRC"
# The recordings, snapshots and data directories are writable by the services: only the service
# account touches anything inside them.
as_service install -d -m 0750 "$RECORDINGS" "$RECORDINGS/snapshots" "$BASE/data" "$BASE/logs"
as_service bash -c '[[ -e "$1" || -L "$1" ]] || printf "%s\n" "# Official NSE holidays, YYYY-MM-DD, one per line" >"$1"' \
  _ "$BASE/data/nse_holidays.txt"

# A reinstall keeps the existing API token so consumers do not need a new one.
TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
if [[ -f "$ENV_FILE" ]]; then
  OLD_TOKEN="$(sed -n 's/^DATA_API_TOKEN=//p' "$ENV_FILE" | head -1)"
  [[ ${#OLD_TOKEN} -ge 64 ]] && TOKEN="$OLD_TOKEN"
fi
PREFIX="${SRC}_full_"
RECORDER="$BASE/${SRC}_recorder.py"
[[ "$SRC" == "openalgo" ]] && RECORDER="$BASE/openalgo.py"

# Written with umask 077 and moved into place, so the token is never readable by other users.
rm -f "$ENV_FILE.tmp"
(umask 077 && cat >"$ENV_FILE.tmp") <<EOF
DATA_SOURCE=$SRC
FILE_PREFIX=$PREFIX
RECORDINGS_DIR=$RECORDINGS
SNAPSHOT_DIR=$RECORDINGS/snapshots
EOD_DB_PATH=$BASE/data/eod.db
DATA_API_TOKEN=$TOKEN
DATA_API_HOST=$API_HOST
DATA_API_INTERFACE=$API_INTERFACE
PYTHONPATH=$BASE
EOF
chmod 600 "$ENV_FILE.tmp"
mv -f "$ENV_FILE.tmp" "$ENV_FILE"

# --- Systemd units ---
cat >"$SYSTEMD_DIR/$UNIT-recorder.service" <<EOF
[Unit]
Description=$SRC raw tick and five-depth recorder
After=network-online.target time-sync.target
Wants=network-online.target
OnFailure=$UNIT-notify@%n.service
StartLimitIntervalSec=8h
# The morning timer start is one of the three, leaving two automatic restarts per day.
StartLimitBurst=3

[Service]
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY -u $RECORDER
KillSignal=SIGINT
TimeoutStopSec=120
Restart=on-failure
RestartSec=30
# Exit 78 = the broker refused the login. A restart would retry a wrong PIN and risk a lockout.
RestartPreventExitStatus=78
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$RECORDINGS $BASE/data $BASE/logs
EOF

cat >"$SYSTEMD_DIR/$UNIT-recorder.timer" <<EOF
[Timer]
OnCalendar=Mon..Fri *-*-* 08:58:00 Asia/Kolkata
OnBootSec=2min
Unit=$UNIT-recorder.service

[Install]
WantedBy=timers.target
EOF

cat >"$SYSTEMD_DIR/$UNIT-api.service" <<EOF
[Unit]
Description=$SRC authenticated read-only data API
After=network-online.target
Wants=network-online.target
OnFailure=$UNIT-notify@%n.service

[Service]
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY -m uvicorn data_server:app --host $API_HOST --port 8787
Restart=on-failure
RestartSec=5
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$RECORDINGS

[Install]
WantedBy=multi-user.target
EOF

cat >"$SYSTEMD_DIR/$UNIT-finalize.service" <<EOF
[Unit]
OnFailure=$UNIT-notify@%n.service

[Service]
Type=oneshot
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY $BASE/data_server.py finalize-today $RECORDINGS --prefix $PREFIX
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$RECORDINGS
EOF

cat >"$SYSTEMD_DIR/$UNIT-finalize.timer" <<EOF
[Timer]
OnCalendar=Mon..Fri *-*-* 15:45:00 Asia/Kolkata
Persistent=true
Unit=$UNIT-finalize.service

[Install]
WantedBy=timers.target
EOF

cat >"$SYSTEMD_DIR/$UNIT-archive.service" <<EOF
[Unit]
OnFailure=$UNIT-notify@%n.service

[Service]
Type=oneshot
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY $BASE/data_server.py archive $RECORDINGS --keep-days 5
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$RECORDINGS
EOF

cat >"$SYSTEMD_DIR/$UNIT-archive.timer" <<EOF
[Timer]
OnCalendar=Mon..Fri *-*-* 16:15:00 Asia/Kolkata
Persistent=true
Unit=$UNIT-archive.service

[Install]
WantedBy=timers.target
EOF

cat >"$SYSTEMD_DIR/$UNIT-eod.service" <<EOF
[Unit]
OnFailure=$UNIT-notify@%n.service

[Service]
Type=oneshot
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY -u $BASE/eod_loader.py
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$BASE/data
EOF

cat >"$SYSTEMD_DIR/$UNIT-eod.timer" <<EOF
[Timer]
OnCalendar=Mon..Fri *-*-* 18:45:00 Asia/Kolkata
# Second run for a bhavcopy that NSE publishes late; complete sessions are not downloaded again.
OnCalendar=Mon..Fri *-*-* 20:15:00 Asia/Kolkata
Persistent=true
Unit=$UNIT-eod.service

[Install]
WantedBy=timers.target
EOF

# --- Telegram updates (no-op until TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are set in .env) ---
cat >"$SYSTEMD_DIR/$UNIT-notify@.service" <<EOF
[Unit]
Description=$SRC Telegram alert for failed unit %i

[Service]
Type=oneshot
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY $BASE/telegram_notify.py failed %i
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
EOF

for job in report watch; do
  cat >"$SYSTEMD_DIR/$UNIT-$job.service" <<EOF
[Unit]
Description=$SRC Telegram $job

[Service]
Type=oneshot
User=$RUN_UID
Group=$RUN_GID
WorkingDirectory=$BASE
EnvironmentFile=$ENV_FILE
ExecStart=$PY $BASE/telegram_notify.py $job
NoNewPrivileges=true
UMask=0027
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=$RECORDINGS $BASE/data
EOF
done

cat >"$SYSTEMD_DIR/$UNIT-report.timer" <<EOF
[Timer]
OnCalendar=Mon..Fri *-*-* 16:00:00 Asia/Kolkata
Persistent=true
Unit=$UNIT-report.service

[Install]
WantedBy=timers.target
EOF

cat >"$SYSTEMD_DIR/$UNIT-watch.timer" <<EOF
[Timer]
OnCalendar=Mon..Fri *-*-* 09..15:00/5:00 Asia/Kolkata
AccuracySec=30s
Unit=$UNIT-watch.service

[Install]
WantedBy=timers.target
EOF

systemctl daemon-reload
systemctl enable "$UNIT-api.service"
systemctl enable --now \
  "$UNIT-recorder.timer" "$UNIT-finalize.timer" "$UNIT-archive.timer" "$UNIT-eod.timer" \
  "$UNIT-report.timer" "$UNIT-watch.timer"
# Restart so a reinstall picks up the new env file and bind address.
systemctl restart "$UNIT-api.service"
systemctl is-active --quiet "$UNIT-api.service" || {
  echo "$UNIT-api.service failed to start"
  exit 1
}
echo "installed $SRC; API is bound to $API_HOST:8787"
echo "API token saved in $ENV_FILE"
echo "status: sudo bash install.sh status $SRC"

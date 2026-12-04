#!/usr/bin/env bash
# One-time setup of automatic daily recording (systemd). Run as root from anywhere:
#   bash deploy/install.sh                 recording (Mon-Fri 08:58 IST + after every reboot) + evening job (18:45 IST)
#   bash deploy/install.sh --with-orb-paper  also ORB SELL paper alerts (Mon-Fri 09:20 IST, needs: pip install yfinance pandas)
#   bash deploy/install.sh --with-momentum   also momentum paper tracker (Mon-Fri 19:00 IST); both flags can be combined
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$HERE")"
UNIT_DIR="${UNIT_DIR:-/etc/systemd/system}"
RUN_USER="$(stat -c %U "$REPO")"
PY="$REPO/venv/bin/python"
[ -x "$PY" ] || { echo "venv not found at $REPO/venv (create it first)"; exit 1; }
[ -f "$REPO/.env" ] || { echo ".env not found in $REPO"; exit 1; }
chmod +x "$HERE"/*.sh
mkdir -p "$REPO/logs"
[ -f "$HERE/holidays.txt" ] || cp "$HERE/holidays.example.txt" "$HERE/holidays.txt"

unit() { cat >"$UNIT_DIR/$1"; echo "  wrote $UNIT_DIR/$1"; }
echo "[INSTALL] repo $REPO, user $RUN_USER"
unit data-recorder.service <<EOF
[Unit]
Description=Data-Recorder: Kotak Neo Nifty 200 tick recording (record_today.py)
After=network-online.target time-sync.target
Wants=network-online.target

[Service]
Type=simple
User=$RUN_USER
WorkingDirectory=$REPO
ExecStart=/bin/bash $HERE/run_recorder.sh
KillSignal=SIGINT
TimeoutStopSec=90
EOF
unit data-recorder.timer <<EOF
[Unit]
Description=Start Data-Recorder Mon-Fri 08:58 IST and after every boot

[Timer]
OnCalendar=Mon..Fri *-*-* 08:58:00 Asia/Kolkata
OnBootSec=2min
Unit=data-recorder.service

[Install]
WantedBy=timers.target
EOF
unit data-recorder-eod.service <<EOF
[Unit]
Description=Data-Recorder evening job: EOD bhavcopy, summary, compress old recordings
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=$RUN_USER
WorkingDirectory=$REPO
ExecStart=/bin/bash $HERE/run_evening.sh
EOF
unit data-recorder-eod.timer <<EOF
[Unit]
Description=Data-Recorder evening job Mon-Fri 18:45 IST

[Timer]
OnCalendar=Mon..Fri *-*-* 18:45:00 Asia/Kolkata
Persistent=true
Unit=data-recorder-eod.service

[Install]
WantedBy=timers.target
EOF

TIMERS="data-recorder.timer data-recorder-eod.timer"
if [ "${1:-}" = "--with-orb-paper" ] || [ "${2:-}" = "--with-orb-paper" ]; then
    "$PY" -c "import yfinance, pandas" 2>/dev/null || { echo "first run: $PY -m pip install yfinance pandas"; exit 1; }
    unit orb-paper.service <<EOF
[Unit]
Description=ORB SELL paper alerts (research/orb_sell, reads the day's recording, no orders)
After=network-online.target data-recorder.service

[Service]
Type=simple
User=$RUN_USER
WorkingDirectory=$REPO
ExecStart=$PY -u $REPO/research/orb_sell/orb_sell.py live --focus --telegram
StandardOutput=append:$REPO/logs/orb_paper.log
StandardError=append:$REPO/logs/orb_paper.log
RuntimeMaxSec=25200
EOF
    unit orb-paper.timer <<EOF
[Unit]
Description=ORB SELL paper alerts Mon-Fri 09:20 IST

[Timer]
OnCalendar=Mon..Fri *-*-* 09:20:00 Asia/Kolkata
Unit=orb-paper.service

[Install]
WantedBy=timers.target
EOF
    TIMERS="$TIMERS orb-paper.timer"
fi

if [ "${1:-}" = "--with-momentum" ] || [ "${2:-}" = "--with-momentum" ]; then
    "$PY" -c "import yfinance, pandas" 2>/dev/null || { echo "first run: $PY -m pip install yfinance pandas"; exit 1; }
    unit momentum-paper.service <<EOF
[Unit]
Description=Momentum portfolio paper tracker (research/momentum, no orders)
After=network-online.target

[Service]
Type=oneshot
User=$RUN_USER
WorkingDirectory=$REPO
ExecStart=$PY -u $REPO/research/momentum/momentum.py track --telegram
StandardOutput=append:$REPO/logs/momentum.log
StandardError=append:$REPO/logs/momentum.log
EOF
    unit momentum-paper.timer <<EOF
[Unit]
Description=Momentum paper tracker Mon-Fri 19:00 IST (logs new picks every ~21 trading days)

[Timer]
OnCalendar=Mon..Fri *-*-* 19:00:00 Asia/Kolkata
Persistent=true
Unit=momentum-paper.service

[Install]
WantedBy=timers.target
EOF
    TIMERS="$TIMERS momentum-paper.timer"
fi

if command -v systemd-analyze >/dev/null; then
    systemd-analyze calendar "Mon..Fri *-*-* 08:58:00 Asia/Kolkata" | grep -E "Next elapse|in UTC" || true
fi
systemctl daemon-reload
systemctl enable --now $TIMERS
echo
echo "[INSTALL] done. Next runs:"
systemctl list-timers --all | grep -E "NEXT|data-recorder|orb-paper|momentum-paper" || true
timedatectl 2>/dev/null | grep -E "synchronized|NTP service" || true
echo "Check any time with:  bash deploy/status.sh"

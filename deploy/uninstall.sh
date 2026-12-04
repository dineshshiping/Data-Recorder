#!/usr/bin/env bash
# Removes the automatic start (systemd units). Recordings, logs and code are NOT touched.
set -uo pipefail
UNIT_DIR="${UNIT_DIR:-/etc/systemd/system}"
for t in data-recorder.timer data-recorder-eod.timer orb-paper.timer momentum-paper.timer; do
    systemctl disable --now "$t" 2>/dev/null && echo "disabled $t"
done
echo "note: a recording that is running now is NOT stopped. Stop it with: systemctl stop data-recorder"
for u in data-recorder.service data-recorder.timer data-recorder-eod.service data-recorder-eod.timer orb-paper.service orb-paper.timer momentum-paper.service momentum-paper.timer; do
    [ -f "$UNIT_DIR/$u" ] && rm -f "$UNIT_DIR/$u" && echo "removed $UNIT_DIR/$u"
done
systemctl daemon-reload

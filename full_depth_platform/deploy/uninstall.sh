#!/usr/bin/env bash
# Removes services only; recordings and API token file are not deleted.
set -uo pipefail
SRC="${1:-}"
[ "$SRC" = kotak ] || [ "$SRC" = angel ] || { echo "usage: $0 kotak|angel"; exit 2; }
U="full-depth-$SRC"
for x in recorder.timer finalize.timer eod.timer api.service recorder.service finalize.service eod.service; do systemctl disable --now "$U-$x" 2>/dev/null || true; done
rm -f /etc/systemd/system/$U-{recorder.service,recorder.timer,api.service,finalize.service,finalize.timer,eod.service,eod.timer}
systemctl daemon-reload
echo "Services removed. Data and /etc/full-depth-$SRC.env were kept."

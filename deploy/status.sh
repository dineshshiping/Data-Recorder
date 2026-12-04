#!/usr/bin/env bash
# Quick health view: timers, running recorder, today's log tail, disk.
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$HERE")"
DAY="$(TZ=Asia/Kolkata date +%F)"
echo "== now $(TZ=Asia/Kolkata date '+%a %F %H:%M:%S') IST"
echo "== timers"
systemctl list-timers --all 2>/dev/null | grep -E "NEXT|data-recorder|orb-paper|momentum-paper" || echo "systemd timers not installed"
echo "== services"
for s in data-recorder data-recorder-eod orb-paper momentum-paper; do
    printf "  %-20s %s\n" "$s" "$(systemctl is-active "$s" 2>/dev/null)"
done
echo "== recorder process"
pgrep -af "record_today.py|main.py --mode LIVE" | grep -v pgrep || echo "  not running"
echo "== today's recording"
ls -lh "$REPO/recordings/ticks_${DAY}.db" 2>/dev/null || echo "  no file yet"
echo "== last 8 lines of logs/record_${DAY}.log"
tail -8 "$REPO/logs/record_${DAY}.log" 2>/dev/null || echo "  no log yet"
echo "== disk"
df -h "$REPO" | tail -1
du -sh "$REPO/recordings" 2>/dev/null

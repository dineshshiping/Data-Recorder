#!/usr/bin/env bash
# Fast C++ REPLAY. Same options as main.py REPLAY (speed is always max):
#   bash cpp_replay/replay.sh --db recordings/ticks_2026-12-01.db [--start HH:MM] [--end HH:MM] [--symbols A,B] [--watch]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
PY="$(command -v python || command -v python3)"
bash "$HERE/build.sh"

plan_args=()
bin_args=()
while [ $# -gt 0 ]; do
    case "$1" in
        --watch) bin_args+=("--watch"); shift ;;
        --db|--start|--end|--symbols) plan_args+=("$1" "$2"); shift 2 ;;
        --speed) shift 2 ;;  # C++ always runs at max speed
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
done

mkdir -p "$HERE/out"
PLAN="$HERE/out/plan.tsv"
"$PY" "$HERE/plan.py" "${plan_args[@]}" --out "$PLAN"
exec "$HERE/build/replay_bin" "$PLAN" "${bin_args[@]}"

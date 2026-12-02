#!/usr/bin/env bash
# Runs Python and C++ replay on the same DB and checks they are identical.
# Uses PyPy from fast_replay/ when installed (Python side ~3x faster), else the normal python.
#   bash cpp_replay/compare.sh --db recordings/ticks_2026-12-01.db [--start HH:MM --end HH:MM] [--symbols A,B]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$HERE")"
bash "$HERE/build.sh"
if [ -x "$REPO/fast_replay/pypy/bin/pypy3" ]; then
    PYTHONPATH="$REPO/fast_replay/lib" exec "$REPO/fast_replay/pypy/bin/pypy3" -u "$HERE/compare.py" "$@"
fi
PY="$(command -v python || command -v python3)"
exec "$PY" -u "$HERE/compare.py" "$@"

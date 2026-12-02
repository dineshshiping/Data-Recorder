#!/usr/bin/env bash
# Fast REPLAY with PyPy. Same options as main.py:
#   bash fast_replay/replay.sh --db recordings/ticks_2026-12-01.db --speed 0 --watch
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
if [ ! -x "$HERE/pypy/bin/pypy3" ]; then
    echo "PyPy not installed. Run once:  bash fast_replay/setup_pypy.sh" >&2
    exit 1
fi
PYTHONPATH="$HERE/lib" exec "$HERE/pypy/bin/pypy3" -u "$HERE/run_replay.py" "$@"

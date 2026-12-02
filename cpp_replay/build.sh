#!/usr/bin/env bash
# Builds cpp_replay/build/replay_bin. Needs: g++ and SQLite headers
#   Ubuntu/Debian:  apt install -y g++ libsqlite3-dev
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
BIN="$HERE/build/replay_bin"
mkdir -p "$HERE/build"

if ! command -v g++ >/dev/null 2>&1; then
    echo "g++ not found. Install once:  apt install -y g++ libsqlite3-dev" >&2
    exit 1
fi
if ! echo '#include <sqlite3.h>' | g++ -x c++ -fsyntax-only - >/dev/null 2>&1; then
    echo "sqlite3.h not found. Install once:  apt install -y libsqlite3-dev" >&2
    exit 1
fi

need=0
[ -x "$BIN" ] || need=1
for f in "$HERE"/*.cpp "$HERE"/*.hpp; do
    [ "$f" -nt "$BIN" ] && need=1
done
if [ "$need" = 1 ]; then
    echo "[BUILD] compiling C++ replay..."
    # -ffp-contract=off: no fused multiply-add, so float results match Python bit for bit
    g++ -O2 -std=c++17 -ffp-contract=off -o "$BIN" "$HERE/replay.cpp" -lsqlite3
    echo "[BUILD] OK: $BIN"
fi

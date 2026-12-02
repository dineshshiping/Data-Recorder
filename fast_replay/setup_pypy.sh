#!/usr/bin/env bash
# One-time setup: PyPy 3.11 (x86_64 Linux) + the 4 small libraries replay needs.
# Everything stays inside fast_replay/ (pypy/ and lib/ are git-ignored). Run from anywhere:
#   bash fast_replay/setup_pypy.sh
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
VER="pypy3.11-v7.3.20-linux64"
URL="https://downloads.python.org/pypy/${VER}.tar.bz2"
SHA256="1410db3a7ae47603e2b7cbfd7ff6390b891b2e041c9eb4f1599f333677bccb3e"  # from pypy.org/checksums.html

cd "$HERE"
if [ "$(uname -m)" != "x86_64" ]; then
    echo "This script is for x86_64 Linux only (found $(uname -m))." >&2
    exit 1
fi

if [ ! -x "pypy/bin/pypy3" ]; then
    echo "[SETUP] Downloading ${VER} (~33 MB)..."
    curl -fSL -o pypy.tar.bz2 "$URL"
    echo "${SHA256}  pypy.tar.bz2" | sha256sum -c -
    tar xjf pypy.tar.bz2
    rm -rf pypy && mv "$VER" pypy
    rm -f pypy.tar.bz2
fi

echo "[SETUP] Installing replay libraries into fast_replay/lib ..."
./pypy/bin/pypy3 -m ensurepip >/dev/null 2>&1 || true
./pypy/bin/pypy3 -m pip install -q --disable-pip-version-check --target lib python-dotenv requests pyotp

PYTHONPATH="$HERE/lib" ./pypy/bin/pypy3 -c "import dotenv, requests, pyotp, sqlite3; print('[SETUP] OK:', __import__('sys').version.split()[0], 'PyPy ready')"
echo "[SETUP] Run replay with:  bash fast_replay/replay.sh --db recordings/ticks_YYYY-MM-DD.db --speed 0 --watch"

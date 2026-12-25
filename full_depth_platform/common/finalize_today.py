#!/usr/bin/env python3
"""Finalize every unfinalized session (handles missed persistent timers after a reboot)."""
from __future__ import annotations

import json
import os
from pathlib import Path

from .finalize import finalize


def main():
    prefix = os.environ["FILE_PREFIX"]
    rec = Path(os.environ["RECORDINGS_DIR"])
    found = 0
    for path in sorted(rec.glob(f"{prefix}????-??-??.db")):
        if path.with_suffix(".manifest.json").exists():
            continue
        try:
            result = finalize(path, os.getenv("COMPRESS_FINAL", "0") == "1", os.getenv("EXPORT_PARQUET", "1") == "1")
            print(json.dumps(result, indent=2)); found += 1
        except BlockingIOError:
            print(f"SKIP active recorder: {path}")
    if not found:
        print("No unfinalized inactive session found.")


if __name__ == "__main__": main()

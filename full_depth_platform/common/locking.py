"""Cross-process exclusive lock preventing recorder/finalizer/archive overlap."""
from __future__ import annotations

import fcntl
from pathlib import Path


class SessionLock:
    def __init__(self, db_path: str | Path, blocking: bool = False):
        self.path = Path(str(db_path) + ".lock")
        self.blocking = blocking
        self.file = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = self.path.open("a+")
        flags = fcntl.LOCK_EX | (0 if self.blocking else fcntl.LOCK_NB)
        try:
            fcntl.flock(self.file.fileno(), flags)
        except Exception:
            self.file.close(); self.file = None
            raise
        return self

    def close(self):
        if self.file:
            fcntl.flock(self.file.fileno(), fcntl.LOCK_UN)
            self.file.close(); self.file = None

    def __enter__(self): return self.acquire()
    def __exit__(self, *_): self.close()

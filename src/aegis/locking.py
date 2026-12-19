"""Cross-process runner lock: at most one process at a time processes runs for a data folder.

Why: ``RunManager.recover`` re-queues runs left RUNNING, assuming their process
died. That is only true if no other AEGIS process is alive and working on them.
Holding this lock proves it: whoever holds it is the only process that can have
runs in flight, so anything else marked RUNNING is orphaned.

The lock is an OS file lock (``msvcrt.locking`` on Windows, ``fcntl.flock``
elsewhere). The OS releases it when the process exits, even on a crash or kill,
so a stale lock file never blocks recovery.
"""

from __future__ import annotations

import os
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:  # pragma: no cover - exercised on POSIX only
    import fcntl

_LOCK_OFFSET = 1024  # lock a byte past the pid text so other processes can still read the pid


class ProcessLock:
    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self._fh = None

    @property
    def held(self) -> bool:
        return self._fh is not None

    def try_acquire(self) -> bool:
        """Take the lock without waiting. True if this object now holds it."""
        if self._fh is not None:
            return True
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)
        fh = open(self.path, "r+b")  # noqa: SIM115 - kept open while the lock is held
        try:
            if os.name == "nt":
                fh.seek(_LOCK_OFFSET)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:  # pragma: no cover
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            return False
        fh.seek(0)
        fh.write(f"{os.getpid():<16}".encode())  # fixed width: overwrites the previous holder's pid
        fh.flush()
        self._fh = fh
        return True

    def release(self) -> None:
        fh, self._fh = self._fh, None
        if fh is None:
            return
        try:
            if os.name == "nt":
                fh.seek(_LOCK_OFFSET)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:  # pragma: no cover
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()

    def holder_pid(self) -> int | None:
        """Best-effort pid of the current holder (for messages only)."""
        try:
            text = self.path.read_bytes()[:16].decode(errors="ignore").strip()
            return int(text) if text.isdigit() else None
        except OSError:
            return None

    def __enter__(self) -> ProcessLock:
        if not self.try_acquire():
            raise LockHeld(self)
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


class LockHeld(RuntimeError):
    def __init__(self, lock: ProcessLock) -> None:
        pid = lock.holder_pid()
        super().__init__(f"another AEGIS process{f' (pid {pid})' if pid else ''} is already processing runs "
                         f"for this data folder ({lock.path.parent})")
        self.pid = pid


def runner_lock_for(db_path: Path | str) -> ProcessLock:
    """The runner lock that guards the data folder holding ``db_path``."""
    return ProcessLock(Path(db_path).with_name("runner.lock"))

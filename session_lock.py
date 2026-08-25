from __future__ import annotations

import os
from pathlib import Path
from typing import Any


class SessionInUseError(RuntimeError):
    """Raised when another process already owns a Telethon session lock."""


def effective_session_file(session_path: Path) -> Path:
    value = str(session_path)
    if not value.lower().endswith(".session"):
        value += ".session"
    return Path(value).resolve(strict=False)


class SessionProfileLock:
    """Hold a non-blocking OS lock beside one selected Telethon session."""

    def __init__(self, session_path: Path, owner_name: str) -> None:
        self.session_file = effective_session_file(session_path)
        self.lock_path = Path(f"{self.session_file}.worker.lock")
        self.owner_name = owner_name
        self._file: Any | None = None

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_file = self.lock_path.open("a+b")
        try:
            lock_file.seek(0, os.SEEK_END)
            if lock_file.tell() == 0:
                lock_file.write(b"\0")
                lock_file.flush()
            lock_file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(
                    lock_file.fileno(),
                    fcntl.LOCK_EX | fcntl.LOCK_NB,
                )
        except (OSError, BlockingIOError) as error:
            lock_file.close()
            raise SessionInUseError(
                "The selected Telegram session is already in use by another "
                "process. Stop that process before starting worker-1."
            ) from error
        self._file = lock_file

    def release(self) -> None:
        if self._file is None:
            return
        try:
            self._file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self._file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
        finally:
            self._file.close()
            self._file = None

    def __enter__(self) -> SessionProfileLock:
        self.acquire()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.release()

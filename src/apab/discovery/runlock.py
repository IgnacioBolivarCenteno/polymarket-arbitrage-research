"""One discovery or verification process per data directory: ``<data_dir>/discovery.lock``.

The same mechanism as the monitor's lock (``apab.monitor.MonitorLock``): an exclusive ``flock``
the kernel drops when the holding process ends (a crash or ``kill -9`` included), so it never
goes stale; the file keeps the holder's pid for the message and is never deleted. Two
``apab discover llm`` / ``discover verify`` runs on one data directory would analyse the same
unseen group twice and share one call budget without knowing it.
"""

from __future__ import annotations

import contextlib
import os
import time
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows: no flock
    fcntl = None  # type: ignore[assignment]

DISCOVERY_LOCK_FILENAME = "discovery.lock"  # in general.data_dir
_POLL_S = 0.5


class DiscoveryBusy(RuntimeError):
    """Another discovery or verification run holds the data directory's lock."""


class DiscoveryLock:
    """Exclusive lock on ``path`` held while a discovery / verification run works."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self._fd: int | None = None

    def acquire(self, wait_s: float = 0.0) -> None:
        """Take the lock, waiting up to ``wait_s`` seconds for the holder to finish. Raises
        :class:`DiscoveryBusy` when it is still held then, OSError when it cannot be taken."""
        if fcntl is None:
            raise OSError("file locks (fcntl) are not available on this platform")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + max(0.0, wait_s)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        os.lseek(fd, 0, os.SEEK_SET)
                        holder = os.read(fd, 32).decode("ascii", "replace").strip() or "unknown"
                        raise DiscoveryBusy(
                            f"another apab discovery or verification run (pid {holder}) holds {self.path}: wait for "
                            "it to finish (or pass --wait-lock SECONDS)") from None
                    time.sleep(min(_POLL_S, max(0.0, deadline - time.monotonic())))
        except BaseException:
            os.close(fd)
            raise
        with contextlib.suppress(OSError):  # the pid only names the holder in the message
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode())
        self._fd = fd

    def release(self) -> None:
        if self._fd is not None:
            fd, self._fd = self._fd, None
            os.close(fd)  # releases the lock

    def __enter__(self) -> DiscoveryLock:
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


def discovery_lock_path(data_dir: str | os.PathLike[str]) -> Path:
    return Path(data_dir) / DISCOVERY_LOCK_FILENAME

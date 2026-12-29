"""Files on disk: recovery at startup, and compaction so the log does not grow forever.

The data directory holds generations. `snapshot-N` is the full state at the moment `wal-N` was
started, so state = snapshot-N + wal-N + any later logs.
"""

import asyncio
import fcntl
import logging
import os
import time
from pathlib import Path

from .state import Job, QueueState
from .wal import LogWriter, decode_all, encode, fsync_dir, write_all

log = logging.getLogger("holdfast")


class CorruptData(Exception):
    """The files are damaged in a way that a crash cannot explain."""


def _generations(directory: Path, prefix: str) -> list[int]:
    return sorted(
        int(p.name.removeprefix(prefix))
        for p in directory.glob(prefix + "*")
        if p.name.removeprefix(prefix).isdigit()
    )


def recover(directory: Path) -> tuple[QueueState, int]:
    """Rebuild state from disk and return it with the newest generation number.

    A crash can leave a half-written record at the end of the newest log. It was never
    acknowledged to anyone, so it is cut off. Damage anywhere else is an error.
    """
    state = QueueState()
    snapshots = _generations(directory, "snapshot-")
    first = snapshots[-1] if snapshots else 0
    if snapshots:
        _load_snapshot(directory / f"snapshot-{first}", state)

    logs = [n for n in _generations(directory, "wal-") if n >= first]
    if logs != list(range(first, first + len(logs))):
        raise CorruptData(f"log files are missing: found generations {logs} after {first}")
    for n in logs:
        path = directory / f"wal-{n}"
        data = path.read_bytes()
        events, good = decode_all(data)
        for event in events:
            state.apply(event)
        if good < len(data):
            if n != logs[-1]:
                raise CorruptData(f"{path} is damaged at byte {good} but is not the newest log")
            log.warning("cutting %d bytes of unfinished record from %s", len(data) - good, path)
            with open(path, "r+b") as f:
                f.truncate(good)
                os.fsync(f.fileno())
    return state, logs[-1] if logs else first


def _load_snapshot(path: Path, state: QueueState) -> None:
    records, _ = decode_all(path.read_bytes())
    if not records or records[0]["jobs"] != len(records) - 1:
        raise CorruptData(f"{path} is damaged")
    for job in records[1:]:
        state.load(Job(**job))


class Store:
    """The state plus the log that makes it durable."""

    def __init__(self, directory: Path, max_batch: int = 4096) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        self.directory = directory
        self._lock = open(directory / "lock", "w")
        try:
            fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._lock.close()
            raise RuntimeError(f"another broker is already using {directory}") from None
        self.state, self.generation = recover(directory)
        path = directory / f"wal-{self.generation}"
        existing = path.stat().st_size if path.exists() else 0
        self.wal = LogWriter(path, max_batch)
        self.wal.size = existing
        self.last_pause = 0.0  # how long the last snapshot blocked the event loop, in seconds

    def commit(self, event: dict) -> None:
        """Change state and append the change to the log. Call `wal.sync()` before telling
        anyone about it."""
        self.wal.append(event)
        self.state.apply(event)

    async def compact(self) -> None:
        """Replace the log so far with a snapshot of the state."""
        started = time.perf_counter()
        # No await between these two steps: the snapshot must hold exactly the records that
        # come before the switch to the new log.
        jobs = self.state.dump()
        old, new = self.generation, self.generation + 1
        self.wal.rotate(self.directory / f"wal-{new}")
        self.generation = new
        self.last_pause = time.perf_counter() - started
        # Turning the jobs into bytes is most of the work, so it happens off the event loop.
        # This is safe because dump() returns copies and payloads are never modified.
        await asyncio.to_thread(self._write_snapshot, new, jobs)
        # The old log may still be receiving its last records. They are all in the snapshot.
        await asyncio.to_thread(self._delete_up_to, old)

    def _write_snapshot(self, generation: int, jobs: list[dict]) -> None:
        data = b"".join([encode({"jobs": len(jobs)}), *map(encode, jobs)])
        tmp = self.directory / "snapshot.tmp"
        fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
        try:
            write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.rename(tmp, self.directory / f"snapshot-{generation}")
        fsync_dir(self.directory)

    def _delete_up_to(self, generation: int) -> None:
        for prefix in ("wal-", "snapshot-"):
            for n in _generations(self.directory, prefix):
                if n <= generation:
                    (self.directory / f"{prefix}{n}").unlink()

    async def close(self) -> None:
        await self.wal.close()
        self._lock.close()

"""The write-ahead log: record framing and the writer that makes records durable.

A record on disk is an 8 byte header (payload length, CRC32 of the payload) and a JSON payload.
"""

import asyncio
import json
import os
import struct
import zlib
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HEADER = struct.Struct(">II")


class LogFailed(Exception):
    """The log could not be written, so nothing can be promised any more."""


def encode(event: dict) -> bytes:
    body = json.dumps(event, separators=(",", ":")).encode()
    return HEADER.pack(len(body), zlib.crc32(body)) + body


def decode_all(data: bytes) -> tuple[list[dict], int]:
    """Decode records up to the first one that is incomplete or fails its checksum.

    Returns the events and the number of bytes that held good records.
    """
    events, pos = [], 0
    while pos + HEADER.size <= len(data):
        length, crc = HEADER.unpack_from(data, pos)
        body = data[pos + HEADER.size : pos + HEADER.size + length]
        # A zero length is never written. Seeing one means the file system extended the file
        # before the crash but did not write its contents.
        if length == 0 or len(body) < length or zlib.crc32(body) != crc:
            break
        events.append(json.loads(body))
        pos += HEADER.size + length
    return events, pos


def fsync_dir(path: Path) -> None:
    """Make a created, renamed or deleted file name durable, not just the file's contents."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


class LogWriter:
    """Appends records and tells callers when they are on disk.

    `append` only buffers. One background task writes the buffer and calls fsync in a thread.
    Records that arrive during that fsync wait for the next one and share it, which is group
    commit. `max_batch=1` turns sharing off, so every record pays for its own fsync.
    """

    def __init__(self, path: Path, max_batch: int = 4096) -> None:
        self.max_batch = max_batch
        self.appended = 0  # number of records accepted so far
        self.durable = 0  # number of records known to be on disk
        self.size = 0  # bytes appended to the current file
        self.fsyncs = 0
        self.error: BaseException | None = None
        self._buffer: deque[bytes | Path] = deque()  # a Path means "switch to this file here"
        self._waiters: deque[tuple[int, asyncio.Future]] = deque()
        self._wake = asyncio.Event()
        self._thread = ThreadPoolExecutor(1, thread_name_prefix="wal")
        self._fd = -1
        self._open(path)
        self._task = asyncio.create_task(self._run())

    def append(self, event: dict) -> None:
        self.check()
        record = encode(event)
        self._buffer.append(record)
        self.appended += 1
        self.size += len(record)
        self._wake.set()

    def rotate(self, path: Path) -> None:
        """Send every record appended after this call to a new file."""
        self.check()
        self._buffer.append(path)
        self.size = 0
        self._wake.set()

    async def sync(self) -> None:
        """Wait until everything appended so far is on disk."""
        self.check()
        if self.durable < self.appended:
            future = asyncio.get_running_loop().create_future()
            self._waiters.append((self.appended, future))
            await future

    def check(self) -> None:
        if self.error:
            raise LogFailed(f"log write failed, restart to recover: {self.error}")

    async def close(self) -> None:
        if not self.error:
            await self.sync()
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        self._thread.shutdown()
        os.close(self._fd)

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                while self._buffer:
                    if isinstance(self._buffer[0], Path):
                        await loop.run_in_executor(self._thread, self._open, self._buffer.popleft())
                        continue
                    batch = self._take_batch()
                    await loop.run_in_executor(self._thread, self._commit, b"".join(batch))
                    self.durable += len(batch)
                    self._release_waiters()
        except Exception as error:
            # After a failed fsync the kernel may drop the dirty pages, so trying again can
            # report success for data that was lost. The only safe move is to stop.
            self.error = error
            self._release_waiters()

    def _take_batch(self) -> list[bytes]:
        batch = []
        while self._buffer and len(batch) < self.max_batch and isinstance(self._buffer[0], bytes):
            batch.append(self._buffer.popleft())
        return batch

    def _release_waiters(self) -> None:
        while self._waiters and (self.error or self._waiters[0][0] <= self.durable):
            _, future = self._waiters.popleft()
            if future.done():  # the caller gave up, for example because its client hung up
                continue
            if self.error:
                future.set_exception(LogFailed(str(self.error)))
            else:
                future.set_result(None)

    # These two run in the writer thread.

    def _open(self, path: Path) -> None:
        if self._fd >= 0:
            os.close(self._fd)
        self._fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
        fsync_dir(path.parent)

    def _commit(self, data: bytes) -> None:
        write_all(self._fd, data)
        os.fsync(self._fd)
        self.fsyncs += 1

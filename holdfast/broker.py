"""The queue's rules: who gets a job, for how long, and what happens when it fails.

Every method follows the same steps: decide, commit the event, wait for the disk, answer.
Between two awaits nothing else runs, so each decision sees a consistent state without locks.
"""

import asyncio
import contextlib
import logging
import random
import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .state import DEAD, DONE, LEASED, Job
from .storage import Store
from .wal import LogFailed

log = logging.getLogger("holdfast")


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


@dataclass(frozen=True)
class Config:
    backoff_base: float = 1.0  # seconds before the first retry; doubles on each one after
    backoff_cap: float = 300.0
    retention: float = 3600.0  # how long done jobs, and so their idempotency keys, are kept
    recovery_grace: float = 5.0  # after a restart, time for workers to renew their leases
    compact_bytes: int = 64 * 1024 * 1024
    sweep_every: float = 0.2
    max_batch: int = 4096  # records per fsync; 1 turns group commit off


class Broker:
    def __init__(
        self,
        directory: Path,
        config: Config | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config = config or Config()
        self.clock = clock
        self.store = Store(Path(directory), self.config.max_batch)
        self.state = self.store.state
        self.totals: dict[tuple[str, str], int] = defaultdict(int)  # (event, queue) -> count
        self._waiting: dict[str, set[asyncio.Event]] = defaultdict(set)
        self._no_expiry_before = clock() + self.config.recovery_grace
        self._sweeper: asyncio.Task | None = None

    def start(self) -> None:
        self._sweeper = asyncio.create_task(self._sweep_forever())

    async def close(self) -> None:
        if self._sweeper:
            self._sweeper.cancel()
            await asyncio.gather(self._sweeper, return_exceptions=True)
        await self.store.close()

    def _commit(self, queue: str, event: dict) -> None:
        self.store.commit(event)
        self.totals[event["t"], queue] += 1

    # Producers

    async def enqueue(
        self,
        queue: str,
        payload: object,
        key: str | None = None,
        delay: float = 0.0,
        max_attempts: int = 5,
    ) -> tuple[Job, bool]:
        """Add a job. Returns it and whether it is new."""
        self.store.wal.check()
        existing_id = self.state.keys.get((queue, key)) if key is not None else None
        if existing_id:
            job = self.state.jobs[existing_id]
            if job.payload != payload:
                raise Conflict("this idempotency key was already used with a different payload")
            # The first request may still be waiting for its fsync. Answering before that
            # finishes would promise a job that a crash could still lose.
            await self.store.wal.sync()
            return job, False

        now = self.clock()
        job = Job(
            id=uuid.uuid4().hex,
            queue=queue,
            payload=payload,
            key=key,
            max_attempts=max_attempts,
            created_at=now,
            run_at=now + delay,
        )
        self._commit(queue, {"t": "enqueue", "job": job.to_dict()})
        stored = self.state.jobs[job.id]
        self._wake_waiters(queue)
        await self.store.wal.sync()
        return stored, True

    # Workers

    async def lease(
        self, queue: str, worker: str, max_jobs: int = 1, lease_for: float = 30.0, wait: float = 0.0
    ) -> list[dict]:
        """Hand out due jobs, waiting up to `wait` seconds for the first one.

        Returns copies, because a job can change again while the lease is being written.
        """
        deadline = time.monotonic() + wait
        while True:
            self.store.wal.check()
            jobs = self._take_due(queue, worker, max_jobs, lease_for)
            remaining = deadline - time.monotonic()
            if jobs or remaining <= 0:
                await self.store.wal.sync()
                return jobs
            await self._wait_for_job(queue, remaining)

    def _take_due(self, queue: str, worker: str, max_jobs: int, lease_for: float) -> list[dict]:
        now = self.clock()
        taken: list[dict] = []
        while len(taken) < max_jobs:
            job = self.state.next_ready(queue)
            if job is None or job.run_at > now:
                break
            self._commit(
                queue,
                {
                    "t": "lease",
                    "id": job.id,
                    "worker": worker,
                    "token": uuid.uuid4().hex,
                    "until": now + lease_for,
                },
            )
            taken.append(job.to_dict())
        return taken

    async def _wait_for_job(self, queue: str, timeout: float) -> None:
        """Sleep until a job may be available: one arrives, or a delayed one falls due."""
        upcoming = self.state.next_ready(queue)
        if upcoming:
            timeout = min(timeout, max(upcoming.run_at - self.clock(), 0.001))
        event = asyncio.Event()
        self._waiting[queue].add(event)
        try:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(event.wait(), timeout)
        finally:
            self._waiting[queue].discard(event)

    def _wake_waiters(self, queue: str) -> None:
        # Wakes every waiting worker, and all but one go back to sleep. Waking only one would
        # lose the job's wake-up if that worker's connection had just dropped.
        for event in self._waiting.get(queue, ()):
            event.set()

    async def heartbeat(self, job_id: str, token: str, lease_for: float = 30.0) -> Job:
        job = self._leased_job(job_id, token)
        until = self.clock() + lease_for
        self._commit(job.queue, {"t": "extend", "id": job_id, "until": until})
        await self.store.wal.sync()
        return job

    async def ack(self, job_id: str, token: str) -> Job:
        job = self.state.jobs.get(job_id)
        if not (job and job.state == DONE and job.token == token):  # else it is a repeated ack
            job = self._leased_job(job_id, token)
            self._commit(job.queue, {"t": "done", "id": job_id, "at": self.clock()})
        await self.store.wal.sync()
        return job

    async def fail(self, job_id: str, token: str, error: str, retry: bool = True) -> Job:
        job = self._leased_job(job_id, token)
        self._retry_or_bury(job, error, retry)
        await self.store.wal.sync()
        return job

    def _leased_job(self, job_id: str, token: str) -> Job:
        """A lease is good until the broker takes it back, even if its time has passed. The
        token then stops matching, which is what shuts out a slow worker."""
        self.store.wal.check()
        job = self.state.jobs.get(job_id)
        if job is None:
            raise NotFound("no such job")
        if job.state != LEASED or job.token != token:
            raise Conflict("the lease was lost")
        return job

    def _retry_or_bury(self, job: Job, error: str, retry: bool = True) -> None:
        now = self.clock()
        if retry and job.attempts < job.max_attempts:
            run_at = now + self._backoff(job.attempts)
            self._commit(job.queue, {"t": "retry", "id": job.id, "run_at": run_at, "error": error})
            self._wake_waiters(job.queue)
        else:
            self._commit(job.queue, {"t": "dead", "id": job.id, "at": now, "error": error})

    def _backoff(self, attempts: int) -> float:
        """Exponential, with the upper half random so failed jobs do not all return at once."""
        # The exponent is limited because 2.0 ** 1024 overflows.
        delay = min(
            self.config.backoff_cap, self.config.backoff_base * 2.0 ** min(attempts - 1, 60)
        )
        return min(delay, self.config.backoff_cap) * random.uniform(0.5, 1.0)

    # Operators

    async def get(self, job_id: str) -> Job:
        self.store.wal.check()
        job = self.state.jobs.get(job_id)
        if job is None:
            raise NotFound("no such job")
        await self.store.wal.sync()
        return job

    async def dead_jobs(self, queue: str, limit: int = 100) -> list[Job]:
        self.store.wal.check()
        dead = [j for j in self.state.jobs.values() if j.queue == queue and j.state == DEAD]
        dead.sort(key=lambda job: job.finished_at, reverse=True)
        await self.store.wal.sync()
        return dead[:limit]

    async def redrive(self, job_id: str) -> Job:
        """Give a dead job a fresh set of attempts."""
        self.store.wal.check()
        job = self.state.jobs.get(job_id)
        if job is None:
            raise NotFound("no such job")
        if job.state != DEAD:
            raise Conflict(f"only dead jobs can be redriven, this one is {job.state}")
        self._commit(job.queue, {"t": "redrive", "id": job_id, "run_at": self.clock()})
        self._wake_waiters(job.queue)
        await self.store.wal.sync()
        return job

    # Housekeeping

    def sweep(self) -> None:
        """Take back expired leases and drop old finished jobs."""
        now = self.clock()
        if now >= self._no_expiry_before:
            while job := self.state.next_expired(now):
                self.totals["lease_expired", job.queue] += 1
                self._retry_or_bury(job, f"lease expired on worker {job.worker}")
        # Bounded, so that a large backlog cannot hold up requests.
        old = self.state.finished_before(now - self.config.retention, limit=1000)
        if old:
            self.store.commit({"t": "purge", "ids": old})

    async def _sweep_forever(self) -> None:
        while True:
            await asyncio.sleep(self.config.sweep_every)
            try:
                self.sweep()
                if self.store.wal.size > self.config.compact_bytes:
                    await self.store.compact()
            except LogFailed:
                return
            except OSError:
                log.exception("compaction failed, the existing log files are still in use")

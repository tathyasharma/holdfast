"""The queue's in-memory state machine.

`QueueState.apply(event)` is the only way state changes. Events carry every value that was
decided at runtime (timestamps, lease tokens, jittered retry times), so replaying the same
events always rebuilds the same state. Nothing in this file reads a clock, uses randomness
or does I/O.
"""

import heapq
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, fields

READY, LEASED, DONE, DEAD = "ready", "leased", "done", "dead"


@dataclass(slots=True)
class Job:
    id: str
    queue: str
    payload: object
    max_attempts: int
    created_at: float
    run_at: float
    key: str | None = None
    state: str = READY
    attempts: int = 0
    worker: str | None = None
    token: str | None = None
    lease_until: float | None = None
    finished_at: float | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        return {name: getattr(self, name) for name in JOB_FIELDS}


JOB_FIELDS = tuple(f.name for f in fields(Job))


class QueueState:
    def __init__(self) -> None:
        self.jobs: dict[str, Job] = {}
        self.keys: dict[tuple[str, str], str] = {}  # (queue, idempotency key) -> job id
        self.counts: dict[str, Counter] = defaultdict(Counter)  # queue -> state -> jobs
        # The two heaps use lazy deletion: a stale entry stays until it reaches the top, and is
        # skipped there because it no longer matches its job.
        self._ready: dict[str, list] = defaultdict(list)  # queue -> [(run_at, seq, job id)]
        self._leases: list = []  # [(lease_until, job id, token)]
        self._finished: deque = deque()  # done jobs in finishing order, for purging
        self._seq = 0  # keeps jobs with the same run_at in arrival order

    # Changing state

    def apply(self, event: dict) -> None:
        getattr(self, "_on_" + event["t"])(event)

    def _on_enqueue(self, e: dict) -> None:
        self.load(Job(**e["job"]))

    def _on_lease(self, e: dict) -> None:
        job = self.jobs[e["id"]]
        self._move(job, LEASED)
        job.attempts += 1
        job.worker, job.token, job.lease_until = e["worker"], e["token"], e["until"]
        heapq.heappush(self._leases, (job.lease_until, job.id, job.token))

    def _on_extend(self, e: dict) -> None:
        job = self.jobs[e["id"]]
        job.lease_until = e["until"]
        heapq.heappush(self._leases, (job.lease_until, job.id, job.token))

    def _on_done(self, e: dict) -> None:
        # The token stays on the job, so a worker that repeats its ack still gets a yes.
        job = self.jobs[e["id"]]
        self._move(job, DONE)
        job.lease_until, job.finished_at, job.error = None, e["at"], None
        self._finished.append((job.finished_at, job.id))

    def _on_retry(self, e: dict) -> None:
        job = self.jobs[e["id"]]
        job.error = e["error"]
        self._make_ready(job, e["run_at"])

    def _on_dead(self, e: dict) -> None:
        job = self.jobs[e["id"]]
        self._move(job, DEAD)
        job.token, job.lease_until = None, None
        job.finished_at, job.error = e["at"], e["error"]

    def _on_redrive(self, e: dict) -> None:
        job = self.jobs[e["id"]]
        job.attempts, job.finished_at = 0, None
        self._make_ready(job, e["run_at"])

    def _on_purge(self, e: dict) -> None:
        for job_id in e["ids"]:
            job = self.jobs.pop(job_id)
            self.counts[job.queue][job.state] -= 1
            if job.key is not None:
                del self.keys[job.queue, job.key]
        while self._finished and self._finished[0][1] not in self.jobs:
            self._finished.popleft()

    def _move(self, job: Job, new_state: str) -> None:
        self.counts[job.queue][job.state] -= 1
        self.counts[job.queue][new_state] += 1
        job.state = new_state

    def _make_ready(self, job: Job, run_at: float) -> None:
        self._move(job, READY)
        job.worker = job.token = job.lease_until = None
        job.run_at = run_at
        self._push_ready(job)

    def _push_ready(self, job: Job) -> None:
        self._seq += 1
        heapq.heappush(self._ready[job.queue], (job.run_at, self._seq, job.id))

    # Asking questions

    def next_ready(self, queue: str) -> Job | None:
        """The job due soonest, which may still be in the future."""
        heap = self._ready.get(queue)
        while heap:
            run_at, _, job_id = heap[0]
            job = self.jobs.get(job_id)
            if job and job.state == READY and job.run_at == run_at:
                return job
            heapq.heappop(heap)
        return None

    def next_expired(self, now: float) -> Job | None:
        while self._leases and self._leases[0][0] <= now:
            until, job_id, token = self._leases[0]
            job = self.jobs.get(job_id)
            if job and job.state == LEASED and (job.token, job.lease_until) == (token, until):
                return job
            heapq.heappop(self._leases)
        return None

    def finished_before(self, cutoff: float, limit: int) -> list[str]:
        ids = []
        for finished_at, job_id in self._finished:
            if finished_at > cutoff or len(ids) == limit:
                break
            ids.append(job_id)
        return ids

    # Snapshots

    def load(self, job: Job) -> None:
        """Add a job in whatever state it is in. Used for new jobs and for snapshots."""
        self.jobs[job.id] = job
        self.counts[job.queue][job.state] += 1
        if job.key is not None:
            self.keys[job.queue, job.key] = job.id
        if job.state == READY:
            self._push_ready(job)
        elif job.state == LEASED:
            heapq.heappush(self._leases, (job.lease_until, job.id, job.token))
        elif job.state == DONE:
            self._finished.append((job.finished_at, job.id))

    def dump(self) -> list[dict]:
        """Every job as a dict. Loading them in this order rebuilds both orderings: arrival
        order for ready jobs and finishing order for done ones."""
        done = [self.jobs[job_id] for _, job_id in self._finished]
        ready = [
            self.jobs[job_id]
            for heap in self._ready.values()
            for run_at, _, job_id in sorted(heap)
            if (job := self.jobs.get(job_id)) and job.state == READY and job.run_at == run_at
        ]
        rest = [job for job in self.jobs.values() if job.state in (LEASED, DEAD)]
        # Keyed by id, because a heap can hold a stale entry that looks the same as the live one.
        unique = {job.id: job for job in (*done, *ready, *rest)}
        return [job.to_dict() for job in unique.values()]

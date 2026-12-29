"""Runs jobs: lease one, keep the lease alive while the handler works, then ack or fail it."""

import logging
import os
import socket
import threading
from collections.abc import Callable

import httpx

from .client import Client, LeaseLost

log = logging.getLogger("holdfast.worker")


class Discard(Exception):
    """Raise from a handler when retrying cannot help. The job goes straight to dead."""


class Worker:
    """Runs one job at a time. Start more processes to run more jobs at once.

    A job can run more than once, for example if the worker dies after doing the work but
    before the ack. Handlers must therefore be safe to repeat; `job["id"]` stays the same.
    """

    def __init__(
        self,
        url: str,
        queue: str,
        handler: Callable[[dict], None],
        lease_for: float = 30.0,
    ) -> None:
        self.client = Client(url)
        self.queue = queue
        self.handler = handler
        self.lease_for = lease_for
        self.name = f"{socket.gethostname()}-{os.getpid()}"
        self._stopping = threading.Event()

    def stop(self, *_: object) -> None:
        """Finish the current job, then return from `run`. Can be used as a signal handler."""
        self._stopping.set()

    def run(self) -> None:
        while not self._stopping.is_set():
            try:
                jobs = self.client.lease(self.queue, self.name, lease_for=self.lease_for, wait=2.0)
                for job in jobs:
                    self._run_job(job)
            except LeaseLost:
                log.warning("lost a lease, someone else will finish that job")
            except httpx.TransportError as error:
                log.warning("broker unreachable: %s", error)

    def _run_job(self, job: dict) -> None:
        finished = threading.Event()
        beat = threading.Thread(target=self._keep_alive, args=(job, finished), daemon=True)
        beat.start()
        try:
            self.handler(job)
        except Discard as error:
            outcome = (str(error), False)
        except Exception as error:
            log.exception("job %s failed", job["id"])
            outcome = (f"{type(error).__name__}: {error}", True)
        else:
            outcome = None
        finally:
            finished.set()
            beat.join()
        if outcome is None:
            self.client.ack(job)
        else:
            self.client.fail(job, *outcome)

    def _keep_alive(self, job: dict, finished: threading.Event) -> None:
        # Three tries per lease, so one lost heartbeat does not lose the job.
        while not finished.wait(self.lease_for / 3):
            try:
                self.client.heartbeat(job, self.lease_for)
            except LeaseLost:
                return
            except httpx.HTTPError as error:
                log.warning("heartbeat for %s failed: %s", job["id"], error)

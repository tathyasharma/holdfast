"""A small client for the HTTP API."""

import time
import uuid

import httpx


class LeaseLost(Exception):
    """The broker gave the job to someone else."""


class Client:
    def __init__(self, url: str = "http://127.0.0.1:8080", retry_for: float = 30.0) -> None:
        self.retry_for = retry_for
        self._http = httpx.Client(base_url=url, timeout=40.0)

    def enqueue(self, queue: str, payload: object, key: str | None = None, **options) -> dict:
        """Add a job. A key is always sent, so repeating the request after a lost reply cannot
        create the job twice."""
        body = {"payload": payload, "key": key or uuid.uuid4().hex, **options}
        return self._post(f"/queues/{queue}/jobs", body)

    def lease(self, queue: str, worker: str, **options) -> list[dict]:
        return self._post(f"/queues/{queue}/lease", {"worker": worker, **options})["jobs"]

    def heartbeat(self, job: dict, lease_for: float) -> None:
        self._post(f"/jobs/{job['id']}/heartbeat", {"token": job["token"], "lease_for": lease_for})

    def ack(self, job: dict) -> None:
        self._post(f"/jobs/{job['id']}/ack", {"token": job["token"]})

    def fail(self, job: dict, error: str, retry: bool = True) -> None:
        body = {"token": job["token"], "error": error[:4000], "retry": retry}
        self._post(f"/jobs/{job['id']}/fail", body)

    def get(self, job_id: str) -> dict:
        return self._http.get(f"/jobs/{job_id}").raise_for_status().json()

    def dead(self, queue: str) -> list[dict]:
        return self._http.get(f"/queues/{queue}/dead").raise_for_status().json()["jobs"]

    def redrive(self, job_id: str) -> dict:
        return self._post(f"/jobs/{job_id}/redrive", {})

    def stats(self) -> dict:
        return self._http.get("/stats").raise_for_status().json()

    def _post(self, path: str, body: dict) -> dict:
        """Post, and try again while the broker is unreachable or restarting."""
        deadline = time.monotonic() + self.retry_for
        pause = 0.05
        while True:
            try:
                response = self._http.post(path, json=body)
                if response.status_code != 503:
                    break
                problem: Exception = httpx.HTTPStatusError(
                    "broker unavailable", request=response.request, response=response
                )
            except httpx.TransportError as error:
                problem = error
            if time.monotonic() + pause > deadline:
                raise problem
            time.sleep(pause)
            pause = min(pause * 2, 1.0)
        if response.status_code == 409 and "lease" in response.text:
            raise LeaseLost(path)
        return response.raise_for_status().json()

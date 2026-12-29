"""The worker against a broker that is really listening."""

import socket
import threading
import time

import pytest
import uvicorn

from holdfast import Client, Discard, Worker
from holdfast.broker import Config
from holdfast.client import Unavailable
from holdfast.server import create_app


@pytest.fixture
def url(tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    app = create_app(tmp_path, Config(backoff_base=0.01, sweep_every=0.05))
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="warning"))
    thread = threading.Thread(target=server.run)
    thread.start()
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    thread.join()


def run_until_settled(url: str, handler, jobs: int, lease_for: float = 30.0) -> dict:
    worker = Worker(url, "q", handler, lease_for)
    thread = threading.Thread(target=worker.run)
    thread.start()
    client = Client(url)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        counts = client.stats()["q"]
        if counts.get("done", 0) + counts.get("dead", 0) == jobs:
            break
        time.sleep(0.02)
    worker.stop()
    thread.join()
    return counts


def test_worker_retries_errors_and_buries_discarded_jobs(url):
    client = Client(url)
    flaky = client.enqueue("q", "flaky")["id"]
    hopeless = client.enqueue("q", "hopeless")["id"]

    def handler(job):
        if job["payload"] == "hopeless":
            raise Discard("no point")
        if job["attempts"] < 3:
            raise RuntimeError("try again")

    assert run_until_settled(url, handler, jobs=2) == {"done": 1, "dead": 1}
    assert client.get(flaky)["attempts"] == 3
    assert client.get(hopeless)["attempts"] == 1
    assert client.dead("q")[0]["error"] == "no point"


def test_heartbeats_carry_a_job_past_its_first_lease(url):
    client = Client(url)
    job_id = client.enqueue("q", None)["id"]
    run_until_settled(url, lambda job: time.sleep(1.2), jobs=1, lease_for=0.5)
    job = client.get(job_id)
    assert (job["state"], job["attempts"]) == ("done", 1)


def test_client_gives_up_when_nothing_is_listening():
    with pytest.raises(Unavailable):
        Client("http://127.0.0.1:9", retry_for=0.1).enqueue("q", None)

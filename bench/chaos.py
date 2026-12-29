"""Crash test. Kills the broker and the workers with SIGKILL, over and over, while jobs flow.

Afterwards every job that the broker accepted must be done, and every one must have been run.
Jobs may run more than once (delivery is at least once), so repeats are counted, not failed.

SIGKILL does not test the fsync calls, because the operating system still holds the written
data. tests/test_storage.py covers that by dropping every byte that was not fsynced.
"""

import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path

from holdfast import Client

CONFIG = {
    "backoff_base": 0.05,
    "recovery_grace": 0.5,
    "sweep_every": 0.05,
    "compact_bytes": 100_000,  # small, so that some kills land during compaction
}


def record_run(job: dict) -> None:
    """The handler: append one line. O_APPEND makes a short line atomic."""
    time.sleep(0.002)
    with open(os.environ["CHAOS_RUNS"], "a") as f:
        f.write(job["id"] + "\n")


def run(jobs: int, kills: int, workers: int, port: int, directory: Path) -> dict:
    url = f"http://127.0.0.1:{port}"
    data, runs = directory / "data", directory / "runs"
    runs.touch()
    env = {**os.environ, "CHAOS_RUNS": str(runs)}
    cli = [sys.executable, "-m", "holdfast.cli", "--url", url]

    def start_broker() -> subprocess.Popen:
        serve = ["serve", "--data", str(data), "--port", str(port), "--config", json.dumps(CONFIG)]
        return subprocess.Popen([*cli, *serve], env=env, stderr=subprocess.DEVNULL)

    def start_worker() -> subprocess.Popen:
        work = ["worker", "chaos", "bench.chaos:record_run", "--lease-for", "1"]
        return subprocess.Popen([*cli, *work], env=env, stderr=subprocess.DEVNULL)

    accepted: list[str] = []

    def produce() -> None:
        client = Client(url, retry_for=20)
        for n in range(jobs):
            job = client.enqueue("chaos", {"n": n}, key=f"job-{n}", max_attempts=50)
            accepted.append(job["id"])
            time.sleep(0.7 * kills / jobs)  # spread the jobs over the whole run of kills

    broker = start_broker()
    fleet = [start_worker() for _ in range(workers)]
    producer = threading.Thread(target=produce)
    producer.start()
    killed: Counter = Counter()
    try:
        for n in range(kills):
            time.sleep(random.uniform(0.2, 1.2))
            killed["while_producing"] += producer.is_alive()
            if n % 2 == 0:
                broker.kill()
                broker.wait()
                broker = start_broker()
                killed["broker"] += 1
            else:
                victim = random.randrange(workers)
                fleet[victim].kill()
                fleet[victim].wait()
                fleet[victim] = start_worker()
                killed["worker"] += 1
        producer.join()
        client = Client(url)
        client.enqueue("last", None)  # waits for the broker if it is still starting
        deadline = time.monotonic() + 60
        while client.stats()["chaos"].get("done", 0) < jobs and time.monotonic() < deadline:
            time.sleep(0.1)
        states = client.stats()["chaos"]
    finally:
        for process in (broker, *fleet):
            process.kill()
            process.wait()

    times_run = Counter(runs.read_text().split())
    return {
        "accepted": len(accepted),
        "distinct_ids": len(set(accepted)),
        "states": states,
        "never_run": sum(1 for job_id in accepted if job_id not in times_run),
        "run_more_than_once": sum(1 for count in times_run.values() if count > 1),
        "broker_kills": killed["broker"],
        "worker_kills": killed["worker"],
        "kills_while_producing": killed["while_producing"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=5000)
    parser.add_argument("--kills", type=int, default=40)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--port", type=int, default=8098)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        result = run(args.jobs, args.kills, args.workers, args.port, Path(tmp))
    print(json.dumps(result, indent=2))
    lost = result["states"] != {"done": args.jobs} or result["never_run"]
    sys.exit("jobs were lost" if lost else 0)

"""Load test. Starts a real broker, drives it over HTTP and prints a table.

Each client repeats one full job cycle: enqueue, lease, ack. Every one of those requests is
answered only after its record is on disk. The clients run in separate processes so that they
do not share a CPU core with the broker.
"""

import argparse
import asyncio
import json
import multiprocessing
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import aiohttp

PORT = 8099
URL = f"http://127.0.0.1:{PORT}"
PAYLOAD = {"to": "someone@example.com", "body": "x" * 200}


async def client(session: aiohttp.ClientSession, name: str, start: float, end: float) -> list:
    """Returns the latency of every request made between start and end."""
    latencies = []

    async def post(path: str, body: dict) -> dict:
        began = time.time()
        async with session.post(URL + path, json=body) as response:
            answer = await response.json()
            assert response.status in (200, 201), answer
        if start <= began and time.time() <= end:
            latencies.append(time.time() - began)
        return answer

    while time.time() < end:
        await post("/queues/bench/jobs", {"payload": PAYLOAD})
        leased = await post("/queues/bench/lease", {"worker": name})
        for job in leased["jobs"]:
            await post(f"/jobs/{job['id']}/ack", {"token": job["token"]})
    return latencies


def client_process(args: tuple) -> list:
    index, clients, start, end = args

    async def run() -> list:
        connector = aiohttp.TCPConnector(limit=0)
        async with aiohttp.ClientSession(connector=connector) as session:
            names = [f"{index}-{i}" for i in range(clients)]
            results = await asyncio.gather(*(client(session, n, start, end) for n in names))
            return [latency for result in results for latency in result]

    return asyncio.run(run())


def read_metrics() -> dict:
    text = urllib.request.urlopen(URL + "/metrics").read().decode()
    return dict(line.rsplit(" ", 1) for line in text.splitlines() if not line.startswith("#"))


def cpu_seconds(pid: int) -> float:
    """CPU time a process has used, from Linux's /proc."""
    user, system = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[11:13]
    return (int(user) + int(system)) / os.sysconf("SC_CLK_TCK")


def run_once(config: dict, clients: int, seconds: float, processes: int, slow_ms: float) -> dict:
    data = tempfile.mkdtemp(prefix="holdfast-bench-", dir=".")
    command = [sys.executable, "-m", "bench.broker", data, str(PORT), json.dumps(config)]
    broker = subprocess.Popen([*command, str(slow_ms)])
    try:
        for _ in range(100):
            try:
                read_metrics()
                break
            except OSError:
                time.sleep(0.1)
        processes = min(processes, clients)
        start = time.time() + 2.0  # process start-up and warm-up
        share = [clients // processes + (i < clients % processes) for i in range(processes)]
        work = [(i, n, start, start + seconds) for i, n in enumerate(share)]
        cpu, began = cpu_seconds(broker.pid), time.time()
        with multiprocessing.Pool(processes) as pool:
            latencies = [x for part in pool.map(client_process, work) for x in part]
        # Includes the two seconds of start-up, when the broker is partly idle.
        cpu = (cpu_seconds(broker.pid) - cpu) / (time.time() - began)
        metrics = read_metrics()
    finally:
        broker.terminate()
        broker.wait()
        shutil.rmtree(data)
    latencies.sort()
    records, fsyncs = (float(metrics[f"holdfast_wal_{n}_total"]) for n in ("records", "fsyncs"))
    return {
        "requests_per_s": len(latencies) / seconds,
        "p50_ms": latencies[len(latencies) // 2] * 1000,
        "p99_ms": latencies[int(len(latencies) * 0.99)] * 1000,
        "records_per_fsync": records / fsyncs,
        "broker_cpu_cores": cpu,
    }


def fsync_ms(samples: int = 500) -> float:
    """Median time to append 300 bytes and fsync them, on the disk being tested."""
    with tempfile.NamedTemporaryFile(dir=".") as f:
        times = []
        for _ in range(samples):
            began = time.perf_counter()
            os.write(f.fileno(), b"x" * 300)
            os.fsync(f.fileno())
            times.append(time.perf_counter() - began)
    return statistics.median(times) * 1000


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 8, 32, 128])
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--processes", type=int, default=3)
    parser.add_argument("--slow-ms", type=float, default=0, help="add this to every fsync")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    machine = {
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
        "fsync_ms": round(fsync_ms(), 3),
        "added_fsync_ms": args.slow_ms,
    }
    print(machine)
    print("| Clients | Log mode | Requests/s | p50 ms | p99 ms | Records per fsync | Broker CPU |")
    print("|---:|---|---:|---:|---:|---:|---:|")
    rows = []
    for clients in args.clients:
        for mode, config in (("one fsync each", {"max_batch": 1}), ("group commit", {})):
            runs = [
                run_once(config, clients, args.seconds, args.processes, args.slow_ms)
                for _ in range(args.repeats)
            ]
            row = {name: statistics.median(run[name] for run in runs) for name in runs[0]}
            rows.append({"clients": clients, "mode": mode, **row, "runs": runs})
            print(
                f"| {clients} | {mode} | {row['requests_per_s']:,.0f} | {row['p50_ms']:.1f} "
                f"| {row['p99_ms']:.1f} | {row['records_per_fsync']:.1f} "
                f"| {row['broker_cpu_cores']:.2f} cores |",
                flush=True,
            )
    if args.out:
        args.out.write_text(json.dumps({"machine": machine, "rows": rows}, indent=2) + "\n")


if __name__ == "__main__":
    main()

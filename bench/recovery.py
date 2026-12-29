"""How long a restart takes, and how long taking a snapshot blocks requests."""

import argparse
import asyncio
import tempfile
import time
from pathlib import Path

from holdfast.broker import Broker, Config
from holdfast.storage import recover


async def fill(directory: Path, jobs: int, compact: bool) -> float:
    broker = Broker(directory, Config())
    payload = {"to": "someone@example.com", "body": "x" * 200}
    for start in range(0, jobs, 1000):
        batch = range(start, min(start + 1000, jobs))
        await asyncio.gather(*(broker.enqueue("q", payload) for _ in batch))
    if compact:
        await broker.store.compact()
    await broker.close()
    return broker.store.last_pause


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=100_000)
    args = parser.parse_args()
    for compact in (False, True):
        with tempfile.TemporaryDirectory(dir=".") as tmp:
            pause = asyncio.run(fill(Path(tmp), args.jobs, compact))
            size = sum(f.stat().st_size for f in Path(tmp).iterdir()) / 1e6
            began = time.perf_counter()
            state, _ = recover(Path(tmp))
            took = time.perf_counter() - began
        assert len(state.jobs) == args.jobs
        source = "snapshot" if compact else "log"
        print(f"{args.jobs:,} jobs from {source}: {size:.0f} MB, recovered in {took:.2f} s")
        if compact:
            print(f"taking the snapshot blocked requests for {pause:.2f} s")


if __name__ == "__main__":
    main()

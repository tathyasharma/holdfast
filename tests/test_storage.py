"""What is left after a crash. These tests damage real files and reopen them."""

import asyncio
import os
import random
import shutil

import pytest

from holdfast import wal
from holdfast.broker import Broker, Config
from holdfast.storage import CorruptData, recover
from holdfast.wal import LogFailed, decode_all


def contents(state) -> tuple:
    """Everything observable about a state, for comparing two of them."""
    jobs = {job_id: job.to_dict() for job_id, job in state.jobs.items()}
    counts = {q: {s: n for s, n in c.items() if n} for q, c in state.counts.items()}
    return jobs, dict(state.keys), {q: c for q, c in counts.items() if c}


async def random_work(broker, clock, steps: int, rng: random.Random) -> None:
    leases = []
    for n in range(steps):
        clock.now += rng.uniform(0, 5)
        action = rng.choice(["enqueue", "enqueue", "lease", "lease", "ack", "fail", "sweep"])
        if action == "enqueue":
            key = f"k{n}" if rng.random() < 0.5 else None
            await broker.enqueue(rng.choice("ab"), n, key=key, max_attempts=2)
        elif action == "lease":
            leases += await broker.lease(rng.choice("ab"), "w", lease_for=20)
        elif action == "sweep":
            broker.sweep()
        elif leases:
            job = leases.pop(rng.randrange(len(leases)))
            try:
                if action == "ack":
                    await broker.ack(job["id"], job["token"])
                else:
                    await broker.fail(job["id"], job["token"], "x")
            except Exception:  # the lease expired, which is part of the mix
                pass
        for dead in await broker.dead_jobs("a"):
            await broker.redrive(dead.id)


@pytest.mark.parametrize("seed", range(20))
def test_replaying_the_log_rebuilds_the_same_state(make_broker, clock, tmp_path, seed):
    async def scenario():
        rng = random.Random(seed)
        broker = make_broker(retention=100)
        for _ in range(3):
            await random_work(broker, clock, 60, rng)
            if rng.random() < 0.7:
                await broker.store.compact()
        await random_work(broker, clock, 20, rng)
        await broker.close()
        recovered, _ = recover(tmp_path / "data")
        assert contents(recovered) == contents(broker.state)
        # Both must also hand out the remaining jobs in the same order.
        clock.now += 10_000
        restarted = make_broker(retention=100)
        for queue in "ab":
            order = [j["id"] for j in restarted._take_due(queue, "w", 1000, 1)]
            assert order == [j["id"] for j in broker_order(broker, queue)]
        await restarted.close()

    def broker_order(broker, queue):
        heap = sorted(broker.state._ready[queue])
        seen = {}
        for run_at, _, job_id in heap:
            job = broker.state.jobs.get(job_id)
            if job and job.state == "ready" and job.run_at == run_at:
                seen[job_id] = job.to_dict()
        return seen.values()

    asyncio.run(scenario())


def test_log_cut_at_every_byte_recovers_the_records_before_the_cut(make_broker, clock, tmp_path):
    async def scenario():
        broker = make_broker()
        await random_work(broker, clock, 25, random.Random(1))
        await broker.close()

    asyncio.run(scenario())
    data = (tmp_path / "data" / "wal-0").read_bytes()
    for cut in range(len(data)):
        directory = tmp_path / "cut"
        directory.mkdir()
        (directory / "wal-0").write_bytes(data[:cut])
        _, good = decode_all(data[:cut])
        recover(directory)
        assert good <= cut
        assert (directory / "wal-0").stat().st_size == good
        shutil.rmtree(directory)


def test_flipped_bit_is_detected(make_broker, tmp_path):
    async def scenario():
        broker = make_broker()
        for n in range(3):
            await broker.enqueue("q", n)
        await broker.close()

    asyncio.run(scenario())
    data = bytearray((tmp_path / "data" / "wal-0").read_bytes())
    data[-5] ^= 1
    events, _ = decode_all(bytes(data))
    assert len(events) == 2


def test_nothing_acknowledged_is_lost_when_unsynced_bytes_vanish(tmp_path, monkeypatch):
    """Power loss: after the crash, only bytes covered by a finished fsync still exist."""
    synced: dict[int, int] = {}  # inode -> size at the last fsync
    real_fsync = os.fsync

    def tracking_fsync(fd):
        size = os.fstat(fd).st_size
        real_fsync(fd)
        synced[os.fstat(fd).st_ino] = size

    monkeypatch.setattr(wal.os, "fsync", tracking_fsync)

    async def scenario():
        broker = Broker(tmp_path / "data", Config())
        acknowledged = []

        async def producer(p):
            for n in range(50):
                job, _ = await broker.enqueue("q", [p, n])
                acknowledged.append(job.id)

        tasks = [asyncio.create_task(producer(p)) for p in range(20)]
        checked = 0
        while not all(task.done() for task in tasks):
            await asyncio.sleep(0.002)
            # No await from here on, so "acknowledged" cannot move while the disk is copied.
            promised = list(acknowledged)
            path = tmp_path / "data" / "wal-0"
            on_disk = path.read_bytes()[: synced.get(path.stat().st_ino, 0)]
            survivors = {event["job"]["id"] for event in decode_all(on_disk)[0]}
            assert survivors.issuperset(promised)
            checked += 1
        assert checked > 3
        await broker.close()

    asyncio.run(scenario())


def test_duplicate_enqueue_waits_for_the_first_one_to_be_durable(make_broker):
    async def scenario():
        broker = make_broker()
        first = asyncio.create_task(broker.enqueue("q", 1, key="k"))
        second = asyncio.create_task(broker.enqueue("q", 1, key="k"))
        _, created = await second
        assert not created
        assert broker.store.wal.durable == 1
        await first
        await broker.close()

    asyncio.run(scenario())


def test_failed_fsync_stops_the_broker_from_answering(make_broker, monkeypatch):
    async def scenario():
        broker = make_broker()
        await broker.enqueue("q", "safe")

        def broken_fsync(fd):
            raise OSError("disk error")

        with monkeypatch.context() as patch:
            patch.setattr(wal.os, "fsync", broken_fsync)
            with pytest.raises(LogFailed):
                await broker.enqueue("q", "not safe")
        # The disk works again, but the broker cannot know what the kernel dropped.
        with pytest.raises(LogFailed):
            await broker.enqueue("q", "still refused")
        with pytest.raises(LogFailed):
            await broker.lease("q", "w")
        await broker.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("crash_at", ["before snapshot", "before delete", "after delete"])
def test_crash_during_compaction_loses_nothing(make_broker, clock, tmp_path, monkeypatch, crash_at):
    class Crash(Exception):
        pass

    def crash(*_):
        raise Crash

    async def scenario():
        broker = make_broker()
        await random_work(broker, clock, 80, random.Random(7))
        if crash_at == "before snapshot":
            monkeypatch.setattr(broker.store, "_write_snapshot", crash)
        elif crash_at == "before delete":
            monkeypatch.setattr(broker.store, "_delete_up_to", crash)
        try:
            await broker.store.compact()
        except Crash:
            pass
        await broker.enqueue("a", "written after the switch")
        await broker.close()
        recovered, _ = recover(tmp_path / "data")
        assert contents(recovered) == contents(broker.state)

    asyncio.run(scenario())


def test_missing_or_damaged_older_log_is_an_error(make_broker, tmp_path, monkeypatch):
    async def scenario():
        broker = make_broker()
        monkeypatch.setattr(broker.store, "_write_snapshot", lambda *_: None)
        monkeypatch.setattr(broker.store, "_delete_up_to", lambda *_: None)
        for n in range(3):
            await broker.enqueue("q", n)
            await broker.store.compact()
        await broker.close()

    asyncio.run(scenario())
    directory = tmp_path / "data"
    middle = directory / "wal-1"
    good = middle.read_bytes()
    middle.write_bytes(good[:-1])
    with pytest.raises(CorruptData, match="damaged"):
        recover(directory)
    middle.unlink()
    with pytest.raises(CorruptData, match="missing"):
        recover(directory)


def test_second_broker_on_the_same_directory_is_refused(make_broker):
    async def scenario():
        broker = make_broker()
        with pytest.raises(RuntimeError, match="already using"):
            make_broker()
        await broker.close()

    asyncio.run(scenario())

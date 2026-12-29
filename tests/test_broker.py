"""The queue's rules. Time is faked, so nothing here sleeps to wait for a lease."""

import asyncio

import pytest

from holdfast.broker import Conflict


def test_jobs_come_out_in_order_and_only_once(make_broker):
    async def scenario():
        broker = make_broker()
        ids = [(await broker.enqueue("q", n))[0].id for n in range(3)]
        leased = await broker.lease("q", "w", max_jobs=10)
        assert [job["id"] for job in leased] == ids
        assert await broker.lease("q", "w") == []
        await broker.close()

    asyncio.run(scenario())


def test_delayed_job_waits_for_its_time(make_broker, clock):
    async def scenario():
        broker = make_broker()
        await broker.enqueue("q", "later", delay=60)
        assert await broker.lease("q", "w") == []
        clock.now += 60
        assert len(await broker.lease("q", "w")) == 1
        await broker.close()

    asyncio.run(scenario())


def test_same_key_returns_the_same_job(make_broker):
    async def scenario():
        broker = make_broker()
        first, created = await broker.enqueue("q", {"a": 1}, key="k")
        again, created_again = await broker.enqueue("q", {"a": 1}, key="k")
        assert (created, created_again) == (True, False)
        assert first.id == again.id
        with pytest.raises(Conflict):
            await broker.enqueue("q", {"a": 2}, key="k")
        _, other_queue = await broker.enqueue("other", {"a": 2}, key="k")
        assert other_queue
        await broker.close()

    asyncio.run(scenario())


def test_failed_job_backs_off_then_dies_then_can_be_redriven(make_broker, clock):
    async def scenario():
        broker = make_broker()
        job, _ = await broker.enqueue("q", None, max_attempts=3)
        waits = []
        for _ in range(3):
            [leased] = await broker.lease("q", "w")
            await broker.fail(job.id, leased["token"], "boom")
            waits.append(job.run_at - clock.now)
            clock.now = max(clock.now, job.run_at)
        assert 5 <= waits[0] <= 10 and 10 <= waits[1] <= 20
        assert (job.state, job.error, job.attempts) == ("dead", "boom", 3)
        assert await broker.dead_jobs("q") == [job]

        await broker.redrive(job.id)
        [leased] = await broker.lease("q", "w")
        assert leased["attempts"] == 1
        await broker.close()

    asyncio.run(scenario())


def test_failure_marked_permanent_skips_retries(make_broker):
    async def scenario():
        broker = make_broker()
        job, _ = await broker.enqueue("q", None)
        [leased] = await broker.lease("q", "w")
        await broker.fail(job.id, leased["token"], "bad input", retry=False)
        assert (job.state, job.attempts) == ("dead", 1)
        await broker.close()

    asyncio.run(scenario())


def test_worker_that_lost_its_lease_cannot_finish_the_job(make_broker, clock):
    async def scenario():
        broker = make_broker()
        job, _ = await broker.enqueue("q", None)
        [slow] = await broker.lease("q", "slow", lease_for=30)
        clock.now += 31
        broker.sweep()
        clock.now = job.run_at
        [fast] = await broker.lease("q", "fast")
        assert fast["attempts"] == 2
        for call in (broker.ack, broker.heartbeat):
            with pytest.raises(Conflict):
                await call(job.id, slow["token"])
        await broker.ack(job.id, fast["token"])
        assert job.state == "done"
        await broker.close()

    asyncio.run(scenario())


def test_heartbeat_keeps_the_lease(make_broker, clock):
    async def scenario():
        broker = make_broker()
        job, _ = await broker.enqueue("q", None)
        [leased] = await broker.lease("q", "w", lease_for=30)
        clock.now += 20
        await broker.heartbeat(job.id, leased["token"], lease_for=30)
        clock.now += 20
        broker.sweep()
        assert job.state == "leased"
        clock.now += 11
        broker.sweep()
        assert job.state == "ready"
        await broker.close()

    asyncio.run(scenario())


def test_job_whose_worker_always_dies_ends_up_dead(make_broker, clock):
    async def scenario():
        broker = make_broker()
        job, _ = await broker.enqueue("q", None, max_attempts=2)
        for _ in range(2):
            await broker.lease("q", "w", lease_for=1)
            clock.now += 2
            broker.sweep()
            clock.now = max(clock.now, job.run_at)
        assert job.state == "dead"
        assert "lease expired" in job.error
        await broker.close()

    asyncio.run(scenario())


def test_ack_can_be_repeated_even_after_a_restart(make_broker):
    async def scenario():
        broker = make_broker()
        job, _ = await broker.enqueue("q", None)
        [leased] = await broker.lease("q", "w")
        await broker.ack(job.id, leased["token"])
        await broker.close()
        broker = make_broker()
        assert (await broker.ack(job.id, leased["token"])).state == "done"
        with pytest.raises(Conflict):
            await broker.ack(job.id, "some other token")
        await broker.close()

    asyncio.run(scenario())


def test_restart_gives_workers_time_to_renew_leases(make_broker, clock):
    async def scenario():
        broker = make_broker()
        await broker.enqueue("q", None)
        [leased] = await broker.lease("q", "w", lease_for=30)
        await broker.close()
        clock.now += 60  # the broker was down for longer than the lease
        broker = make_broker(recovery_grace=5)
        broker.sweep()
        job = await broker.heartbeat(leased["id"], leased["token"])
        assert job.state == "leased"
        await broker.close()

    asyncio.run(scenario())


def test_waiting_worker_gets_a_job_as_soon_as_it_arrives(make_broker):
    async def scenario():
        broker = make_broker()
        waiting = asyncio.create_task(broker.lease("q", "w", wait=10))
        await asyncio.sleep(0.01)
        assert not waiting.done()
        await broker.enqueue("q", "hello")
        [job] = await asyncio.wait_for(waiting, 1)
        assert job["payload"] == "hello"
        await broker.close()

    asyncio.run(scenario())


def test_old_done_jobs_are_purged_with_their_keys(make_broker, clock):
    async def scenario():
        broker = make_broker(retention=100)
        job, _ = await broker.enqueue("q", None, key="k")
        [leased] = await broker.lease("q", "w")
        await broker.ack(job.id, leased["token"])
        clock.now += 101
        broker.sweep()
        assert not broker.state.jobs
        _, created = await broker.enqueue("q", None, key="k")
        assert created
        await broker.close()

    asyncio.run(scenario())

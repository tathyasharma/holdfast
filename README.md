# Holdfast

[Design](#how-it-works) · [Guarantees](#guarantees) · [Load test](#load-test) · [Crash test](#crash-test) · [Limits](#limits)

A job queue that does not lose jobs when processes die. Producers and workers talk to a broker
over HTTP. The broker keeps its state in memory and makes every change durable in a write-ahead
log written for this project. There is no Redis, Postgres or queue library underneath.

- Leases with heartbeats, so a dead worker's job goes to someone else
- Retries with exponential backoff and jitter, then a dead-letter list you can redrive
- Idempotency keys and delayed jobs
- Crash recovery, tested by killing the broker and workers 60 times while 5,000 jobs flowed
- Group commit, which raised throughput from 1,497 to 4,106 durable requests per second

## Try it

Needs Python 3.11 or newer on Linux. On Windows, use WSL.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
holdfast serve &
holdfast enqueue emails '{"to": "asha@example.com", "fail_times": 1}'
holdfast enqueue emails '{"to": "not-an-address"}'
holdfast worker emails examples.handlers:send_email   # Ctrl+C to stop
```

The first job fails once, waits, then succeeds. The second goes straight to the dead list, because
its handler raises `Discard`. See both with `holdfast stats` and `holdfast dead emails`.

To see recovery, kill the broker with `kill -9`, start it again and run `holdfast stats`.

In Python:

```python
from holdfast import Client, Worker

Client().enqueue("emails", {"to": "asha@example.com"}, key="welcome-42", delay=60)

Worker("http://127.0.0.1:8080", "emails", handler=lambda job: print(job["payload"])).run()
```

The broker serves interactive API docs at `http://127.0.0.1:8080/docs` and Prometheus metrics at
`/metrics`.

## How it works

```mermaid
stateDiagram-v2
    [*] --> ready: enqueue
    ready --> leased: lease
    leased --> leased: heartbeat
    leased --> done: ack
    leased --> ready: fail or lease expired
    leased --> dead: out of attempts, or discarded
    dead --> ready: redrive
    done --> [*]: purged after retention
```

| File | Job |
|---|---|
| [`state.py`](holdfast/state.py) | The state machine. Pure code: no clock, no randomness, no I/O |
| [`broker.py`](holdfast/broker.py) | The rules. Decides what happens and turns it into an event |
| [`wal.py`](holdfast/wal.py) | Record format, and the writer that groups records into fsyncs |
| [`storage.py`](holdfast/storage.py) | Recovery at startup, snapshots, deleting old logs |
| [`server.py`](holdfast/server.py) | HTTP: input checks and status codes |
| [`worker.py`](holdfast/worker.py) | Lease, run the handler, heartbeat, ack or fail |

**One rule keeps it safe.** The broker answers a request only when everything that request could
have seen is on disk. A change is applied in memory, appended to the log buffer, and the reply
waits for the fsync that covers it. This includes replies that change nothing. If a second enqueue
uses the same idempotency key while the first is still being written, it waits too. Otherwise it
could report a job that a crash then erases.

**Replay is exact.** The log stores outcomes, not requests: the chosen lease token, the actual
retry time after jitter. Recovery applies the same events through the same `apply` function that
ran the first time.

**Slow workers are shut out.** Each lease has a random token. If a worker stalls, loses its lease
and then tries to ack, its token no longer matches and it gets a 409.

**A half-written record is expected.** Records carry a length and a CRC32. At startup, a bad
record at the end of the newest log is cut off, since nobody was told it succeeded. A bad record in
an older log cannot come from a crash, so the broker refuses to start.

**A failed fsync is final.** Linux can mark pages clean after a failed write, so a second fsync may
report success for data that is gone
([PostgreSQL's notes on this](https://wiki.postgresql.org/wiki/Fsync_Errors)). The broker answers
503 from then on, and a restart recovers from what is really on disk.

**Snapshots do not stop the log.** When the log passes 64 MB the broker copies its state and
switches to a new log file in one step, then writes the snapshot in a thread. Old files are deleted
only after the snapshot is durable, so a crash at any point leaves a complete set of files.

## Guarantees

- A job whose enqueue returned success survives a broker crash or power loss, as long as the disk
  honours fsync.
- Delivery is **at least once**. A worker can finish the work and die before its ack, and then the
  job runs again. Handlers must be safe to repeat, and can use the job id to detect it.
- An acked job never runs again.
- Repeating an enqueue with the same key returns the first job for as long as that job is kept.
  Done jobs are kept for one hour by default.
- Order is by due time, best effort. Retries and several workers can reorder jobs.

## Load test

The simple design calls fsync once per record. Under load, every request then queues behind everyone
else's disk write. With group commit, records that arrive while an fsync is running wait and share the next one.
Requests are still answered only once their own record is on disk.

| Clients | Log mode | Requests/s | p50 | p99 | Records per fsync | Broker CPU |
|---:|---|---:|---:|---:|---:|---:|
| 1 | one fsync each | 1,028 | 0.9 ms | 1.8 ms | 1.0 | 0.58 cores |
| 1 | group commit | 1,022 | 0.9 ms | 1.9 ms | 1.0 | 0.58 cores |
| 32 | one fsync each | 1,497 | 20.9 ms | 32.4 ms | 1.0 | 0.87 cores |
| 32 | group commit | 4,106 | 7.6 ms | 13.2 ms | 15.9 | 1.01 cores |
| 128 | one fsync each | 1,503 | 83.1 ms | 103.6 ms | 1.0 | 0.87 cores |
| 128 | group commit | 3,972 | 29.6 ms | 67.5 ms | 61.4 | 1.02 cores |

Each client repeats enqueue, lease, ack, so one job is three requests. Values are the median of
three runs of four seconds, on a 4-core 2.3 GHz Xeon VM with Python 3.13. Clients ran on the same
machine in separate processes. `max_batch: 1` turns group commit off, so both rows run the same code.

What the numbers say:

- With one client there is nothing to share, and group commit makes no difference.
- This disk is fast: a median fsync took 0.1 ms, yet one fsync each costs about 0.67 ms per
  record at 32 clients. The rest is mostly the hand-off to the writer thread and back, which group
  commit also does once per group.
- On slower disks the gap grows. With 2 ms added to every fsync, 32 clients went from 356 to
  2,530 requests per second. That delay is simulated, not a real disk.
- After the fix the broker uses one full CPU core, so the next limit is Python handling HTTP, not
  the disk. Splitting queues across several brokers would be the next step.

Recovery, measured with 100,000 waiting jobs of about 500 bytes each:

| | |
|---|---:|
| Restart from the log alone | 1.37 s |
| Restart from a snapshot | 1.11 s |
| Requests blocked while a snapshot is taken | 0.35 s |

That block was 1.02 s until JSON encoding moved to a thread.

```bash
python -m bench.load --seconds 4 --clients 1 32 128
python -m bench.load --seconds 3 --clients 32 --slow-ms 2
python -m bench.recovery
```

Raw results are in [`bench/results`](bench/results).

## Crash test

`python -m bench.chaos --jobs 5000 --kills 60 --workers 2` sends SIGKILL to the broker and workers
in turn while jobs are being added and run. In the recorded run:

| | |
|---|---:|
| Broker kills / worker kills | 30 / 30 |
| Jobs accepted | 5,000 |
| Jobs lost | 0 |
| Jobs that ran more than once | 3 |

Killing a process does not test fsync, because the operating system still has the written data.
[`tests/test_storage.py`](tests/test_storage.py) covers the rest:

- **Power loss.** While 20 producers run, it keeps only the bytes covered by a finished fsync and
  checks that every acknowledged job is among them.
- **Torn writes.** It cuts a log at every single byte offset and recovers from each one.
- **Replay.** It runs random operations with random compactions, then checks that the recovered
  state matches the live one, including the order of the jobs still waiting.
- **Compaction.** It stops at each step and checks that nothing is missing.

Run everything with `pytest`.

## Limits

- One broker. Workers can run on many machines, but if the broker's machine is down, the queue is
  down. Replicating the log, for example with Raft, is the missing piece for high availability.
- All jobs are held in memory, including done ones until they are purged.
- No authentication. It listens on localhost by default. Put it behind a proxy that has
  authentication before opening it up.
- Lease times use the wall clock. A large clock jump can expire leases early, which causes repeats
  but not losses.
- A snapshot blocks requests briefly, as measured above.
- If you need a queue in production today, `SELECT ... FOR UPDATE SKIP LOCKED` on a Postgres you
  already run is usually the better choice. This project exists to show what sits under one.

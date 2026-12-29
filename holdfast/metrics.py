"""Metrics in the Prometheus text format."""

from .broker import Broker
from .state import DEAD, DONE, LEASED, READY


def render(broker: Broker) -> str:
    wal = broker.store.wal
    lines: list[str] = []

    def metric(name: str, kind: str, help_text: str, samples: list[tuple[str, float]]) -> None:
        lines.append(f"# HELP holdfast_{name} {help_text}")
        lines.append(f"# TYPE holdfast_{name} {kind}")
        lines.extend(f"holdfast_{name}{labels} {value}" for labels, value in samples)

    metric(
        "jobs",
        "gauge",
        "Jobs held now, by queue and state.",
        [
            (f'{{queue="{queue}",state="{state}"}}', counts[state])
            for queue, counts in broker.state.counts.items()
            for state in (READY, LEASED, DONE, DEAD)
        ],
    )
    now = broker.clock()
    metric(
        "oldest_due_seconds",
        "gauge",
        "How long the job at the front of the queue has been due. Rising means workers lag.",
        [
            (f'{{queue="{queue}"}}', round(max(0.0, now - job.run_at), 3) if job else 0)
            for queue in broker.state.counts
            for job in [broker.state.next_ready(queue)]
        ],
    )
    metric(
        "events_total",
        "counter",
        "Things that happened to jobs since the broker started.",
        [
            (f'{{event="{event}",queue="{queue}"}}', count)
            for (event, queue), count in sorted(broker.totals.items())
        ],
    )
    metric("wal_records_total", "counter", "Records made durable.", [("", wal.durable)])
    metric("wal_fsyncs_total", "counter", "Calls to fsync on the log.", [("", wal.fsyncs)])
    metric("wal_bytes", "gauge", "Size of the current log file.", [("", wal.size)])
    metric(
        "snapshot_pause_seconds",
        "gauge",
        "How long the last snapshot blocked requests.",
        [("", round(broker.store.last_pause, 6))],
    )
    return "\n".join(lines) + "\n"

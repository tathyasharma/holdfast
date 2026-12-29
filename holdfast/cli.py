"""The `holdfast` command."""

import argparse
import importlib
import json
import logging
import os
import signal
import sys

import uvicorn

from .client import Client
from .worker import Worker


def main() -> None:
    parser = argparse.ArgumentParser(prog="holdfast", description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080", help="broker address")
    commands = parser.add_subparsers(dest="command", required=True)

    serve = commands.add_parser("serve", help="run the broker")
    serve.add_argument("--data", default="data", help="directory for the log and snapshots")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--config", default="{}", help="JSON, for example '{\"retention\": 60}'")

    work = commands.add_parser("worker", help="run jobs from one queue")
    work.add_argument("queue")
    work.add_argument("handler", help="module:function")
    work.add_argument("--lease-for", type=float, default=30.0)

    enqueue = commands.add_parser("enqueue", help="add a job")
    enqueue.add_argument("queue")
    enqueue.add_argument("payload", help="JSON")
    enqueue.add_argument("--key")
    enqueue.add_argument("--delay", type=float, default=0)
    enqueue.add_argument("--max-attempts", type=int, default=5)

    commands.add_parser("stats", help="count jobs by queue and state")
    commands.add_parser("dead", help="list dead jobs").add_argument("queue")
    commands.add_parser("redrive", help="retry a dead job").add_argument("job_id")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    if args.command == "serve":
        os.environ["HOLDFAST_DATA"] = args.data
        os.environ["HOLDFAST_CONFIG"] = args.config
        # Always one process: the broker owns the state in memory.
        uvicorn.run(
            "holdfast.server:app_from_env",
            factory=True,
            host=args.host,
            port=args.port,
            access_log=False,
            log_level="warning",
        )
        return
    if args.command == "worker":
        sys.path.insert(0, os.getcwd())
        module, _, function = args.handler.partition(":")
        handler = getattr(importlib.import_module(module), function)
        worker = Worker(args.url, args.queue, handler, args.lease_for)
        signal.signal(signal.SIGTERM, worker.stop)
        signal.signal(signal.SIGINT, worker.stop)
        worker.run()
        return

    client = Client(args.url, retry_for=0)
    if args.command == "enqueue":
        result = client.enqueue(
            args.queue,
            json.loads(args.payload),
            args.key,
            delay=args.delay,
            max_attempts=args.max_attempts,
        )
    elif args.command == "stats":
        result = client.stats()
    elif args.command == "dead":
        result = client.dead(args.queue)
    else:
        result = client.redrive(args.job_id)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

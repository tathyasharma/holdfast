"""A handler to try the queue with. It fails on purpose when the payload asks it to."""

import time

from holdfast import Discard


def send_email(job: dict) -> None:
    payload = job["payload"]
    if "@" not in payload["to"]:
        raise Discard(f"{payload['to']!r} is not an address")
    if job["attempts"] <= payload.get("fail_times", 0):
        raise ConnectionError("mail server did not answer")
    time.sleep(payload.get("takes", 0.1))
    print(f"sent to {payload['to']} on attempt {job['attempts']}", flush=True)

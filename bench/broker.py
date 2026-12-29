"""The normal broker, with an optional delay added to every fsync to imitate a slower disk."""

import json
import os
import sys
import time
from pathlib import Path

import uvicorn

from holdfast.broker import Config
from holdfast.server import create_app

if __name__ == "__main__":
    data, port, config, slow_ms = sys.argv[1:]
    if float(slow_ms):
        real_fsync = os.fsync

        def slow_fsync(fd: int) -> None:
            real_fsync(fd)
            time.sleep(float(slow_ms) / 1000)

        os.fsync = slow_fsync
    app = create_app(Path(data), Config(**json.loads(config)))
    uvicorn.run(app, port=int(port), access_log=False, log_level="warning")

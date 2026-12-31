"""Runs the xconn CLI for features that embedded routers in Python do not have."""

import json
import re
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def cli_router(directory, config):
    path = directory / "router.yaml"
    path.write_text(json.dumps(config))
    log_path = directory / "router.log"
    binary = Path(__file__).resolve().parents[3] / "target/debug/xconn"
    with log_path.open("w+") as log:
        process = subprocess.Popen([str(binary), "serve", "-c", str(path)], stdout=subprocess.DEVNULL, stderr=log)
        try:
            deadline = time.monotonic() + 10
            while "Router ready" not in (output := log_path.read_text()):
                assert process.poll() is None and time.monotonic() < deadline, f"router did not start: {output}"
                time.sleep(0.01)
            yield {scheme: re.search(rf"{scheme}://[\d.:]+", output)[0] for scheme in ("ws", "rs")}
        finally:
            process.terminate()
            process.wait(timeout=5)

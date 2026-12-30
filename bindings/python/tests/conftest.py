"""A real Rust router serving all transport adapters."""

import json
import os
import subprocess

import pytest


def run_transport_peer():
    binary = os.environ.get("XCONN_TRANSPORT_PEER")
    if binary is None:
        pytest.skip("Set XCONN_TRANSPORT_PEER to the Rust transport_peer example")
    process = subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        yield {**json.loads(process.stdout.readline()), "process": process}
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


transport_peer = pytest.fixture(scope="module")(run_transport_peer)
# For tests that shut the peer down.
disposable_peer = pytest.fixture(run_transport_peer)

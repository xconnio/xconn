import socket
import struct
import threading

import pytest
from xconn import stun

MAGIC = 0x2112A442


def stun_server():
    """Answers each Binding request with XOR-MAPPED-ADDRESS."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))

    def serve():
        while True:
            request, (host, port) = sock.recvfrom(1500)
            ip = struct.unpack("!I", socket.inet_aton(host))[0]
            value = struct.pack("!BBHI", 0, 1, port ^ (MAGIC >> 16), ip ^ MAGIC)
            attribute = struct.pack("!HH", 0x0020, len(value)) + value
            sock.sendto(struct.pack("!HHI", 0x0101, len(attribute), MAGIC) + request[8:20] + attribute, (host, port))

    threading.Thread(target=serve, daemon=True).start()
    return f"127.0.0.1:{sock.getsockname()[1]}"


def test_probe_compares_two_servers():
    first, second = stun_server(), stun_server()
    report = stun.probe([first, "stun:" + second])
    assert (report.server, report.second) == (first, second)
    assert report.public == report.second_public == report.local
    assert (report.nat, report.direct, report.udp_blocked) == ("none", "likely", False)


async def test_a_silent_server_means_udp_is_blocked():
    silent = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    silent.bind(("127.0.0.1", 0))
    report = await stun.probe_async([f"127.0.0.1:{silent.getsockname()[1]}"])
    assert report.udp_blocked and report.direct == "unlikely"


def test_invalid_servers_raise():
    with pytest.raises(RuntimeError, match="at most two"):
        stun.probe(["127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"])

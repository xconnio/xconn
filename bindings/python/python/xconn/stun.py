"""Whether this network allows direct (UDP hole-punched) connections."""

from dataclasses import dataclass

from . import _bridge


@dataclass(frozen=True)
class Report:
    server: str
    local: str
    public: str | None
    rtt_ms: int | None
    second: str | None
    second_public: str | None
    nat: str
    """none, endpoint-independent, endpoint-dependent or unknown."""
    direct: str
    """likely, unlikely or unknown."""

    @property
    def udp_blocked(self) -> bool:
        return self.public is None


def probe(servers: list[str] | None = None) -> Report:
    """Asks one or two STUN servers (Google's and Cloudflare's by default) and compares the answers."""
    return Report(**_bridge.execute("stun_probe", servers=servers or []))


async def probe_async(servers: list[str] | None = None) -> Report:
    return Report(**await _bridge.execute_async("stun_probe", servers=servers or []))

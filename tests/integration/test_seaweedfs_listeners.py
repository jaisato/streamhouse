"""Only the S3 gateway of SeaweedFS listens outside the loopback of its container.

The master, the volume server and the filer (and their gRPC ports) answer anyone on the network
without credentials, so the entrypoint binds them to ``127.0.0.1``; the S3 gateway, with its
identities, is what the other containers talk to. The shared store already created the buckets
and wrote to each of them, so this also proves the store still writes with those addresses.
"""

from __future__ import annotations

import pytest

from tests.integration.containers import SeaweedFSContainer

pytestmark = pytest.mark.integration

#: Loopback of the container and the address of Docker's embedded DNS on a user-defined network.
LOOPBACK_ADDRESSES = frozenset({"127.0.0.1", "127.0.0.11"})
#: The S3 gateway and its gRPC port.
S3_GATEWAY_PORTS = frozenset({8333, 18333})


def _ports_listening_outside_loopback(netstat_output: str) -> set[int]:
    """Return the TCP ports of the ``LISTEN`` lines of ``netstat -tln`` not bound to loopback."""
    ports: set[int] = set()
    for line in netstat_output.splitlines():
        fields = line.split()
        if "LISTEN" not in fields:
            continue
        address, _, port = fields[3].rpartition(":")
        if address not in LOOPBACK_ADDRESSES:
            ports.add(int(port))
    return ports


def test_only_the_s3_gateway_listens_outside_loopback(
    seaweedfs_container: SeaweedFSContainer,
) -> None:
    # A new image can open listeners of its own: 4.51 brought Iceberg (8181) and Lance (9101).
    result = seaweedfs_container.exec(["netstat", "-tln"])

    assert result.exit_code == 0, result.output
    assert _ports_listening_outside_loopback(result.output.decode()) == S3_GATEWAY_PORTS

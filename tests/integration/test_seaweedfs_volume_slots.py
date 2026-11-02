"""SeaweedFS must serve every bucket even when the disk only has room for a few volumes."""

import pytest

from tests.integration.containers import SeaweedFSContainer

pytestmark = pytest.mark.integration


def test_every_bucket_fits_in_one_volume_slot_each() -> None:
    # One slot per bucket stands in for a small disk (a GitHub runner has room for only a few
    # volumes of 1 GB). With the default growth of 7 volumes per collection the first bucket takes
    # every slot and the next one fails its first write with InternalError ("No writable volumes
    # and no free volumes left" in the SeaweedFS log).
    slots = len(SeaweedFSContainer.BUCKETS)
    with SeaweedFSContainer(server_args=(f"-volume.max={slots}",)) as container:
        container.create_buckets(SeaweedFSContainer.BUCKETS)

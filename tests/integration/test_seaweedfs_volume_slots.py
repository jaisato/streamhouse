"""SeaweedFS must serve every bucket even when the disk only has room for a few volumes."""

import pytest

from tests.integration.containers import SeaweedFSContainer

pytestmark = pytest.mark.integration


def test_three_buckets_fit_in_three_volume_slots() -> None:
    # `-volume.max=3` stands in for a small disk (a GitHub runner has room for about 14 volumes of
    # 1 GB). With the default growth of 7 volumes per collection the third bucket gets none and its
    # first write fails with InternalError ("No free volumes left").
    with SeaweedFSContainer(server_args=("-volume.max=3",)) as container:
        container.create_buckets(SeaweedFSContainer.BUCKETS)

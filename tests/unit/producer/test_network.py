import re
from collections import Counter
from dataclasses import FrozenInstanceError

import pytest

from streamhouse.contracts.enums import IdTagType
from streamhouse.contracts.events import ChargePointId
from streamhouse.producer.network import (
    MODELS,
    Region,
    build_network,
    charge_points_per_region,
)
from streamhouse.producer.tariffs import TARIFFS

CP_PATTERN = re.compile(r"^CP-[A-Z]{2}-[A-Z]{3}-[0-9]{4}$")


def test_same_seed_same_network() -> None:
    assert build_network(7) == build_network(7)


def test_different_seed_different_network() -> None:
    assert build_network(7) != build_network(8)


def test_default_sizes() -> None:
    net = build_network(1)
    assert len(net.sites) == 12
    assert len(net.charge_points) == 48
    assert len(net.drivers) == 500


def test_regions() -> None:
    assert [r.value for r in Region] == ["MAD", "BCN", "VLC", "SVQ", "BIO", "ZAZ"]
    assert {s.region for s in build_network(1).sites} == set(Region)


def test_charge_point_ids_unique_and_match_contract() -> None:
    net = build_network(3, n_sites=20, cps_per_site=10)
    ids = [cp.charge_point_id for cp in net.charge_points]
    assert len(set(ids)) == len(ids)
    assert all(CP_PATTERN.match(i) for i in ids)
    for cp in net.charge_points:
        assert cp.charge_point_id.startswith(f"CP-ES-{cp.region.value}-")
        assert 1 <= len(cp.firmware_version) <= 50
    from pydantic import TypeAdapter

    adapter = TypeAdapter(ChargePointId)
    assert all(adapter.validate_python(i) == i for i in ids)


def test_charge_points_belong_to_their_site_region() -> None:
    net = build_network(5)
    regions = {s.site_id: s.region for s in net.sites}
    assert all(regions[cp.site_id] == cp.region for cp in net.charge_points)
    assert {cp.site_id for cp in net.charge_points} == set(regions)


def test_model_catalogue() -> None:
    assert [(m.current, m.max_power_kw) for m in MODELS] == [
        ("AC", 11.0),
        ("AC", 22.0),
        ("DC", 50.0),
        ("DC", 150.0),
    ]
    assert all(1 <= m.connectors <= 8 for m in MODELS)
    assert {cp.model for cp in build_network(2, n_sites=30).charge_points} <= set(MODELS)


def test_drivers() -> None:
    drivers = build_network(4).drivers
    tags = [d.id_tag for d in drivers]
    assert len(set(tags)) == len(tags)
    assert all(re.fullmatch(r"[0-9A-F]{1,20}", t) for t in tags)
    assert all(d.tariff_id in TARIFFS for d in drivers)
    assert {d.tariff_id for d in drivers} == set(TARIFFS)
    assert {d.id_tag_type for d in drivers} == set(IdTagType)
    assert {d.home_region for d in drivers} == set(Region)


def test_records_are_frozen() -> None:
    net = build_network(1)
    with pytest.raises(FrozenInstanceError):
        net.sites[0].region = Region.MAD  # type: ignore[misc]


def test_charge_points_of_site() -> None:
    net = build_network(1)
    site = net.sites[3]
    cps = net.charge_points_of(site.site_id)
    assert len(cps) == 4
    assert all(cp.site_id == site.site_id for cp in cps)


def test_too_many_charge_points_for_a_region_is_rejected() -> None:
    with pytest.raises(ValueError, match="9999"):
        build_network(1, n_sites=1, cps_per_site=10_000)


@pytest.mark.parametrize(("seed", "n_sites"), [(1, 3), (42, 40), (7, 500)])
def test_the_charge_points_per_region_are_those_of_the_built_network(
    seed: int, n_sites: int
) -> None:
    network = build_network(seed, n_sites=n_sites, cps_per_site=4, n_drivers=0)
    built = Counter(cp.region for cp in network.charge_points)

    counts = charge_points_per_region(seed, n_sites, 4)

    assert counts == {region: built.get(region, 0) for region in Region}

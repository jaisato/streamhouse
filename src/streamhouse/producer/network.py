"""The simulated charging network: regions, sites, charge points and drivers, built from a seed."""

import random
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from streamhouse.contracts.enums import IdTagType
from streamhouse.producer.tariffs import AC_STANDARD, DC_FAST, SUBSCRIPTION

#: Charge point ids number the points of a region with four digits.
MAX_CHARGE_POINTS_PER_REGION = 9999


class Region(StrEnum):
    """Spanish metropolitan areas served; the value is the 3-letter code of charge point ids."""

    MAD = "MAD"
    BCN = "BCN"
    VLC = "VLC"
    SVQ = "SVQ"
    BIO = "BIO"
    ZAZ = "ZAZ"


@dataclass(frozen=True)
class ChargePointModel:
    """A hardware model of a charge point."""

    vendor: str
    model: str
    max_power_kw: float
    connectors: int
    current: Literal["AC", "DC"]


MODELS: tuple[ChargePointModel, ...] = (
    ChargePointModel("Wallbox", "Pulsar Max", 11.0, 2, "AC"),
    ChargePointModel("Wallbox", "Commander 2", 22.0, 2, "AC"),
    ChargePointModel("ABB", "Terra 54", 50.0, 2, "DC"),
    ChargePointModel("Alpitronic", "HYC150", 150.0, 2, "DC"),
)


@dataclass(frozen=True)
class Site:
    """A place with several charge points."""

    site_id: str
    region: Region


@dataclass(frozen=True)
class ChargePoint:
    """A charge point installed at a site."""

    charge_point_id: str
    site_id: str
    region: Region
    model: ChargePointModel
    firmware_version: str


@dataclass(frozen=True)
class Driver:
    """A driver with an OCPP-style ``id_tag`` (uppercase hex) and one tariff."""

    id_tag: str
    id_tag_type: IdTagType
    home_region: Region
    tariff_id: str


@dataclass(frozen=True)
class Network:
    """Sites, charge points and drivers of one simulation."""

    sites: tuple[Site, ...]
    charge_points: tuple[ChargePoint, ...]
    drivers: tuple[Driver, ...]

    def charge_points_of(self, site_id: str) -> tuple[ChargePoint, ...]:
        """Return the charge points of one site."""
        return tuple(cp for cp in self.charge_points if cp.site_id == site_id)


#: Share of the sites (and of the drivers' home) per region, after every region has one site.
_REGION_WEIGHTS: dict[Region, int] = {
    Region.MAD: 30,
    Region.BCN: 25,
    Region.VLC: 15,
    Region.SVQ: 12,
    Region.BIO: 10,
    Region.ZAZ: 8,
}
#: Share of the drivers per tariff.
_TARIFF_WEIGHTS: dict[str, int] = {
    AC_STANDARD.tariff_id: 60,
    DC_FAST.tariff_id: 25,
    SUBSCRIPTION.tariff_id: 15,
}
#: Share of the drivers per identification method.
_ID_TAG_WEIGHTS: dict[IdTagType, int] = {
    IdTagType.RFID: 50,
    IdTagType.APP: 40,
    IdTagType.PLUG_AND_CHARGE: 10,
}
_FIRMWARE_VERSIONS = ("3.1.4", "3.2.0", "3.2.1")
_ID_TAG_BITS = 80  # 20 hex digits, the OCPP ``IdToken`` limit


def _site_regions(rng: random.Random, n_sites: int) -> list[Region]:
    """Round-robin over the regions first, so each gets a site, then by weight."""
    regions = list(Region)
    weights = [_REGION_WEIGHTS[r] for r in regions]
    chosen = [regions[i % len(regions)] for i in range(min(n_sites, len(regions)))]
    chosen += rng.choices(regions, weights, k=n_sites - len(chosen))
    return chosen


def charge_points_per_region(seed: int, n_sites: int, cps_per_site: int) -> dict[Region, int]:
    """Return how many charge points :func:`build_network` puts in each region, without building it.

    The regions of the sites are the first draws of the network's generator, so replaying them
    with the same seed gives the same counts.
    """
    counts = dict.fromkeys(Region, 0)
    for region in _site_regions(random.Random(seed), n_sites):
        counts[region] += cps_per_site
    return counts


def build_network(
    seed: int, n_sites: int = 12, cps_per_site: int = 4, n_drivers: int = 500
) -> Network:
    """Build a network; the same seed always yields the same network.

    Regions are assigned round-robin to the first six sites (every region gets one with the default
    ``n_sites``) and by weight afterwards: MAD 30, BCN 25, VLC 15, SVQ 12, BIO 10, ZAZ 8. Drivers
    take their home region by the same weights, and a tariff in the proportion 60 % AC_STANDARD,
    25 % DC_FAST, 15 % SUBSCRIPTION.
    """
    rng = random.Random(seed)
    sites: list[Site] = []
    charge_points: list[ChargePoint] = []
    per_region: dict[Region, int] = dict.fromkeys(Region, 0)
    for index, region in enumerate(_site_regions(rng, n_sites), start=1):
        site = Site(site_id=f"SITE-{index:03d}", region=region)
        sites.append(site)
        for _ in range(cps_per_site):
            per_region[region] += 1
            if per_region[region] > MAX_CHARGE_POINTS_PER_REGION:
                raise ValueError(
                    f"region {region} cannot have more than "
                    f"{MAX_CHARGE_POINTS_PER_REGION} charge points"
                )
            charge_points.append(
                ChargePoint(
                    charge_point_id=f"CP-ES-{region.value}-{per_region[region]:04d}",
                    site_id=site.site_id,
                    region=region,
                    model=rng.choice(MODELS),
                    firmware_version=rng.choice(_FIRMWARE_VERSIONS),
                )
            )
    return Network(tuple(sites), tuple(charge_points), _build_drivers(rng, n_drivers))


def _build_drivers(rng: random.Random, n_drivers: int) -> tuple[Driver, ...]:
    regions = list(Region)
    region_weights = [_REGION_WEIGHTS[r] for r in regions]
    tariff_ids, tariff_weights = list(_TARIFF_WEIGHTS), list(_TARIFF_WEIGHTS.values())
    tag_types, tag_weights = list(_ID_TAG_WEIGHTS), list(_ID_TAG_WEIGHTS.values())
    # A dict keeps the draw order and drops a repeated tag, so the loop runs until n are unique.
    tags: dict[int, None] = {}
    while len(tags) < n_drivers:
        tags[rng.getrandbits(_ID_TAG_BITS)] = None
    return tuple(
        Driver(
            id_tag=f"{tag:020X}",
            id_tag_type=rng.choices(tag_types, tag_weights)[0],
            home_region=rng.choices(regions, region_weights)[0],
            tariff_id=rng.choices(tariff_ids, tariff_weights)[0],
        )
        for tag in tags
    )

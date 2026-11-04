from decimal import Decimal

import pytest
from pydantic import TypeAdapter

from streamhouse.contracts.events import Euros
from streamhouse.producer.tariffs import (
    AC_STANDARD,
    DC_FAST,
    SUBSCRIPTION,
    TARIFFS,
    SessionPrice,
    Tariff,
    price_session,
)


def test_catalogue_values() -> None:
    assert [t.tariff_id for t in (AC_STANDARD, DC_FAST, SUBSCRIPTION)] == [
        "AC_STANDARD",
        "DC_FAST",
        "SUBSCRIPTION",
    ]
    assert AC_STANDARD.energy_eur_kwh == Decimal("0.39")
    assert DC_FAST.energy_eur_kwh == Decimal("0.59")
    assert DC_FAST.time_eur_min == Decimal("0.10")
    assert DC_FAST.time_fee_after_min == 45
    assert SUBSCRIPTION.energy_eur_kwh == Decimal("0.29")
    assert all(t.vat_rate == Decimal("0.21") for t in TARIFFS.values())
    assert set(TARIFFS) == {"AC_STANDARD", "DC_FAST", "SUBSCRIPTION"}


def test_energy_only_tariff() -> None:
    price = price_session(AC_STANDARD, Decimal("20.000"), Decimal("120"))
    assert price == SessionPrice(Decimal("7.80"), Decimal("0.00"), Decimal("7.80"))


def test_time_fee_applies_after_threshold() -> None:
    price = price_session(DC_FAST, Decimal("40.000"), Decimal("60"))
    assert price == SessionPrice(Decimal("23.60"), Decimal("1.50"), Decimal("25.10"))


def test_no_time_fee_below_threshold() -> None:
    price = price_session(DC_FAST, Decimal("10.000"), Decimal("30"))
    assert price == SessionPrice(Decimal("5.90"), Decimal("0.00"), Decimal("5.90"))


def test_rounds_half_up_and_total_is_sum_of_rounded_parts() -> None:
    # 12.345 kWh * 0.29 = 3.58005 -> 3.58
    assert price_session(SUBSCRIPTION, Decimal("12.345"), Decimal("10")).energy == Decimal("3.58")
    # 0.5 kWh * 0.39 = 0.195 -> 0.20 (half up, not half even)
    assert price_session(AC_STANDARD, Decimal("0.500"), Decimal("1")).energy == Decimal("0.20")
    # 0.05 min over the threshold * 0.10 = 0.005 -> 0.01
    half = price_session(DC_FAST, Decimal("0.000"), Decimal("45.05"))
    assert half.time == Decimal("0.01")
    assert half.total == half.energy + half.time == Decimal("0.01")


@pytest.mark.parametrize("tariff", [AC_STANDARD, DC_FAST, SUBSCRIPTION])
def test_amounts_have_two_decimals_and_pass_the_contract(tariff: Tariff) -> None:
    price = price_session(tariff, Decimal("33.333"), Decimal("77.5"))
    euros = TypeAdapter(Euros)
    for amount in (price.energy, price.time, price.total):
        assert amount.as_tuple().exponent == -2
        assert euros.validate_python(amount) == amount

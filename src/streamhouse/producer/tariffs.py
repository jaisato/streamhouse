"""Consumer tariffs and the price of a charging session."""

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

_CENT = Decimal("0.01")


@dataclass(frozen=True)
class Tariff:
    """Unit prices of a tariff, VAT included; ``vat_rate`` is only informational for the receipt."""

    tariff_id: str
    energy_eur_kwh: Decimal
    time_eur_min: Decimal
    time_fee_after_min: int
    vat_rate: Decimal


@dataclass(frozen=True)
class SessionPrice:
    """Amounts of a session in euros, each with exactly two decimals; ``total = energy + time``."""

    energy: Decimal
    time: Decimal
    total: Decimal


_VAT = Decimal("0.21")
_NO_TIME_FEE = Decimal("0")

AC_STANDARD = Tariff("AC_STANDARD", Decimal("0.39"), _NO_TIME_FEE, 0, _VAT)
DC_FAST = Tariff("DC_FAST", Decimal("0.59"), Decimal("0.10"), 45, _VAT)
SUBSCRIPTION = Tariff("SUBSCRIPTION", Decimal("0.29"), _NO_TIME_FEE, 0, _VAT)

TARIFFS: dict[str, Tariff] = {t.tariff_id: t for t in (AC_STANDARD, DC_FAST, SUBSCRIPTION)}


def _cents(amount: Decimal) -> Decimal:
    return amount.quantize(_CENT, rounding=ROUND_HALF_UP)


def price_session(tariff: Tariff, energy_kwh: Decimal, duration_min: Decimal) -> SessionPrice:
    """Price a session: energy and time are rounded to cents separately, then added.

    The unit prices already include VAT, so ``vat_rate`` is not applied here. The time fee only
    covers the minutes beyond ``time_fee_after_min``. Rounding each part first keeps the total equal
    to the sum of the amounts, which is what the receipt contract checks.
    """
    energy = _cents(energy_kwh * tariff.energy_eur_kwh)
    billable_min = max(Decimal(0), duration_min - tariff.time_fee_after_min)
    time = _cents(billable_min * tariff.time_eur_min)
    return SessionPrice(energy=energy, time=time, total=energy + time)

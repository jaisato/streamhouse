-- Tarifas de la referencia del productor.
select
    tariff_id,
    energy_eur_kwh,
    time_eur_min,
    time_fee_after_min,
    vat_rate
from {{ source('reference', 'tariffs') }}

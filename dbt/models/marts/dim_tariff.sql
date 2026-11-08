-- Tarifas de la referencia, más el miembro desconocido (sesiones sin tarifa o con una que no está).
select *
from (
    select
        {{ streamhouse.surrogate_key(['tariff_id']) }} as tariff_key,
        tariff_id,
        energy_eur_kwh,
        time_eur_min,
        time_fee_after_min,
        vat_rate
    from {{ ref('stg_tariffs') }}

    union all

    select {{ streamhouse.unknown_key() }}, null, null, null, null, null
) as members
order by tariff_key

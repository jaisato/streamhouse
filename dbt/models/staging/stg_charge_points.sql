-- Puntos de carga de la referencia del productor.
select
    charge_point_id,
    site_id,
    region,
    vendor,
    model,
    max_power_kw,
    connectors,
    {{ adapter.quote('current') }},
    firmware_version
from {{ source('reference', 'charge_points') }}

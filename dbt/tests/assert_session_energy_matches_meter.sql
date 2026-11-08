-- Falla con las sesiones cuya energía facturada (energy_kwh, la del recibo) se aparta más de
-- 0,01 kWh de la que mide el contador (meter_energy_kwh), cuando se conocen las dos. SQL portable.
select
    session_id,
    energy_kwh,
    meter_energy_kwh
from {{ ref('fact_charging_session') }}
where energy_kwh is not null
    and meter_energy_kwh is not null
    and abs(energy_kwh - meter_energy_kwh) > 0.01

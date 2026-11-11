-- Una fila por sesión de carga (session_id) de charging_sessions, incluidas las incompletas. Una
-- clave de dimensión que falta o no se encuentra apunta al miembro desconocido, nunca a NULL; un
-- instante que falta da la fecha y la hora -1.
select
    {{ streamhouse.surrogate_key(['s.session_id']) }} as session_key,
    s.session_id,
    coalesce(charge_point.charge_point_key, {{ streamhouse.unknown_key() }}) as charge_point_key,
    coalesce(site.site_key, {{ streamhouse.unknown_key() }}) as site_key,
    s.region,
    coalesce(driver.driver_key, {{ streamhouse.unknown_key() }}) as driver_key,
    coalesce(tariff.tariff_key, {{ streamhouse.unknown_key() }}) as tariff_key,
    {{ streamhouse.date_key('s.started_at') }} as start_date_key,
    {{ streamhouse.time_key('s.started_at') }} as start_time_key,
    {{ streamhouse.date_key('s.ended_at') }} as end_date_key,
    s.connector_id,
    s.started_at,
    s.ended_at,
    cast({{ streamhouse.minutes_between('s.started_at', 's.ended_at') }} as double) as duration_min,
    cast(s.energy_kwh as decimal(12, 3)) as energy_kwh,
    cast((s.meter_stop_wh - s.meter_start_wh) / 1000.0 as decimal(12, 3)) as meter_energy_kwh,
    s.price_energy,
    s.price_time,
    s.price_total,
    s.vat_rate,
    s.stop_reason,
    s.payment_method,
    s.payment_status,
    -- started_at no prueba que haya llegado el inicio (el fin trae una copia); meter_start_wh solo
    -- lo trae el evento de inicio. Misma definición que la API.
    (
        s.started_at is not null and s.meter_start_wh is not null
        and s.ended_at is not null and s.receipt_id is not null
    ) as is_complete,
    s.updated_at
from {{ ref('stg_charging_sessions') }} as s
left join {{ ref('dim_charge_point') }} as charge_point
    on s.charge_point_id = charge_point.charge_point_id
left join {{ ref('dim_site') }} as site on s.site_id = site.site_id
left join {{ ref('dim_driver') }} as driver on s.driver_pseudo_id = driver.driver_pseudo_id
left join {{ ref('dim_tariff') }} as tariff on s.tariff_id = tariff.tariff_id
order by session_key

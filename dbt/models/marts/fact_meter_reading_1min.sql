-- Una fila por conector y minuto cerrado de cp_metrics_1m. El emplazamiento es el del punto de
-- carga en la referencia: un punto que no está en ella apunta al emplazamiento desconocido.
-- window_start empieza siempre en un minuto, así que date_key y time_key lo identifican.
select
    {{ streamhouse.surrogate_key([
        'm.charge_point_id',
        'm.connector_id',
        streamhouse.date_key('m.window_start'),
        streamhouse.time_key('m.window_start'),
    ]) }} as meter_reading_key,
    coalesce(charge_point.charge_point_key, {{ streamhouse.unknown_key() }}) as charge_point_key,
    coalesce(site.site_key, {{ streamhouse.unknown_key() }}) as site_key,
    {{ streamhouse.date_key('m.window_start') }} as date_key,
    {{ streamhouse.time_key('m.window_start') }} as time_key,
    m.connector_id,
    m.window_start,
    m.window_end,
    m.samples,
    m.meter_start_wh,
    m.meter_end_wh,
    m.energy_wh,
    m.avg_power_w,
    m.max_power_w,
    m.last_soc_pct
from {{ ref('stg_cp_metrics_1m') }} as m
left join {{ ref('dim_charge_point') }} as charge_point
    on m.charge_point_id = charge_point.charge_point_id
left join {{ ref('dim_site') }} as site on charge_point.site_id = site.site_id
order by meter_reading_key

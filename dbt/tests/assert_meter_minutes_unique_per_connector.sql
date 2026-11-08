-- Falla con cada (charge_point_id, connector_id, window_start) que aparece más de una vez en
-- fact_meter_reading_1min: el grano es un minuto cerrado por conector. charge_point_id sale de
-- dim_charge_point, cuya clave es una por punto de carga. SQL portable.
select
    charge_point.charge_point_id,
    reading.connector_id,
    reading.window_start,
    count(*) as readings
from {{ ref('fact_meter_reading_1min') }} as reading
left join {{ ref('dim_charge_point') }} as charge_point
    on reading.charge_point_key = charge_point.charge_point_key
group by charge_point.charge_point_id, reading.connector_id, reading.window_start
having count(*) > 1

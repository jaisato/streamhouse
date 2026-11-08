-- Métricas por conector y minuto cerrado (ventanas de cp_metrics_1m).
select
    charge_point_id,
    connector_id,
    window_start,
    window_end,
    samples,
    meter_start_wh,
    meter_end_wh,
    energy_wh,
    avg_power_w,
    max_power_w,
    last_soc_pct,
    event_date
from {{ source('lakehouse', 'cp_metrics_1m') }}

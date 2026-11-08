-- Calendario UTC: un día por fila, del primero al último en que empieza o acaba una sesión o hay
-- una lectura, más el miembro desconocido (-1). date_key es yyyymmdd, como streamhouse.date_key.
with days as (
    select {{ streamhouse.utc_date('started_at') }} as day from {{ ref('stg_charging_sessions') }}
    union all
    select {{ streamhouse.utc_date('ended_at') }} from {{ ref('stg_charging_sessions') }}
    union all
    select {{ streamhouse.utc_date('window_start') }} from {{ ref('stg_cp_metrics_1m') }}
),

bounds as (
    select min(day) as first_day, max(day) as last_day from days
),

spine as (
    {{ streamhouse.date_spine('(select first_day from bounds)', '(select last_day from bounds)') }}
)

select *
from (
    select
        cast(year(date_day) * 10000 + month(date_day) * 100 + day(date_day) as integer) as date_key,
        date_day as {{ adapter.quote('date') }},
        cast(year(date_day) as integer) as {{ adapter.quote('year') }},
        cast(quarter(date_day) as integer) as quarter,
        cast(month(date_day) as integer) as {{ adapter.quote('month') }},
        cast(day(date_day) as integer) as {{ adapter.quote('day') }},
        cast(weekofyear(date_day) as integer) as iso_week,
        {{ streamhouse.iso_day_of_week('date_day') }} as iso_day_of_week,
        {{ streamhouse.iso_day_of_week('date_day') }} >= 6 as is_weekend
    from spine

    union all

    select -1, null, null, null, null, null, null, null, null
) as members
order by date_key

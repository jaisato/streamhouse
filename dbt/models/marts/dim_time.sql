-- Los 1 440 minutos del día (UTC), más el miembro desconocido (-1). time_key es hhmm, como
-- streamhouse.time_key. Las franjas: madrugada 0-5 h, mañana 6-13 h, tarde 14-20 h, noche 21-23 h.
with digits as (
    select n from (values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) as d (n)
),

numbers as (
    select tens.n * 10 + units.n as n from digits as tens cross join digits as units
),

minutes as (
    select hours.n as hour_of_day, minutes.n as minute_of_hour
    from numbers as hours
    cross join numbers as minutes
    where hours.n < 24 and minutes.n < 60
)

select *
from (
    select
        cast(hour_of_day * 100 + minute_of_hour as integer) as time_key,
        cast(hour_of_day as integer) as {{ adapter.quote('hour') }},
        cast(minute_of_hour as integer) as {{ adapter.quote('minute') }},
        cast(hour_of_day * 60 + minute_of_hour as integer) as minute_of_day,
        case
            when hour_of_day < 6 then 'madrugada'
            when hour_of_day < 14 then 'mañana'
            when hour_of_day < 21 then 'tarde'
            else 'noche'
        end as day_part
    from minutes

    union all

    select -1, null, null, null, null
) as members
order by time_key

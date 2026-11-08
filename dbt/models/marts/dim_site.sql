-- Emplazamientos de la referencia, más el miembro desconocido (los hechos sin emplazamiento).
select *
from (
    select
        {{ streamhouse.surrogate_key(['site_id']) }} as site_key,
        site_id,
        region
    from {{ ref('stg_sites') }}

    union all

    select {{ streamhouse.unknown_key() }}, null, null
) as members
order by site_key

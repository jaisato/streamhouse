-- Conductores seudónimos (ADR-0009): solo el HMAC driver_pseudo_id y su versión de pimienta, nunca
-- un dato personal. Una fila por seudónimo visto en las sesiones, más el miembro desconocido.
-- Una pimienta nueva da otro seudónimo, así que pepper_version es una por fila; id_tag_type es el
-- de la última sesión que lo trae (ni un final huérfano ni un recibo sin inicio lo traen, y
-- entonces pepper_version es NULL).
select *
from (
    select
        {{ streamhouse.surrogate_key(['driver_pseudo_id']) }} as driver_key,
        driver_pseudo_id,
        max(pepper_version) as pepper_version,
        max_by(id_tag_type, updated_at) filter (where id_tag_type is not null) as id_tag_type,
        min(started_at) as first_session_at,
        max(started_at) as last_session_at,
        count(*) as sessions
    from {{ ref('stg_charging_sessions') }}
    where driver_pseudo_id is not null
    group by driver_pseudo_id

    union all

    select {{ streamhouse.unknown_key() }}, null, null, null, null, null, null
) as members
order by driver_key

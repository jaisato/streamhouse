-- Falla con las sesiones de charging_sessions (stg_charging_sessions) que no tienen fila en
-- fact_charging_session: el hecho incluye también las incompletas. SQL portable.
select s.session_id
from {{ ref('stg_charging_sessions') }} as s
left join {{ ref('fact_charging_session') }} as f on s.session_id = f.session_id
where f.session_id is null

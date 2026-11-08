-- Puntos de carga: los de la referencia (in_reference), los que solo aparecen en las sesiones o en
-- las lecturas (atributos NULL: la referencia aún no los tiene, salvo la región, que toman de sus
-- sesiones) y el miembro desconocido.
with reference as (
    select * from {{ ref('stg_charge_points') }}
),

seen as (
    select charge_point_id from {{ ref('stg_charging_sessions') }}
    union
    select charge_point_id from {{ ref('stg_cp_metrics_1m') }}
),

session_region as (
    select charge_point_id, max_by(region, updated_at) as region
    from {{ ref('stg_charging_sessions') }}
    group by charge_point_id
),

data_only as (
    select seen.charge_point_id, session_region.region
    from seen
    left join session_region on seen.charge_point_id = session_region.charge_point_id
    left join reference on seen.charge_point_id = reference.charge_point_id
    where seen.charge_point_id is not null and reference.charge_point_id is null
)

select *
from (
    select
        {{ streamhouse.surrogate_key(['charge_point_id']) }} as charge_point_key,
        charge_point_id,
        site_id,
        region,
        vendor,
        model,
        max_power_kw,
        connectors,
        {{ adapter.quote('current') }},
        firmware_version,
        true as in_reference
    from reference

    union all

    select
        {{ streamhouse.surrogate_key(['charge_point_id']) }},
        charge_point_id,
        null, region, null, null, null, null, null, null,
        false
    from data_only

    union all

    select {{ streamhouse.unknown_key() }}, null, null, null, null, null, null, null, null, null, false
) as members
order by charge_point_key

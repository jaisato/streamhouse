-- Emplazamientos de la referencia del productor.
select
    site_id,
    region
from {{ source('reference', 'sites') }}

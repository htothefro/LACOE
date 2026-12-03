{{ config(materialized='table') }}

-- Deterministic student crosswalk: one master student_key per SSID, with every
-- (source_system, source_id) that resolves to it.
-- Add each new source that carries a student identifier to `ids`.
-- Records with no SSID are NOT merged here. They belong in a separate
-- int_student_probable_matches model (scored candidates + manual review queue),
-- and Gold joins only this trusted crosswalk.
with ids as (
    select
        student_ssid,
        'sis' as source_system,
        student_ssid as source_id,
        'ssid' as id_type
    from {{ ref('stg_sis__student') }}

    union all

    select
        student_ssid,
        'sis' as source_system,
        local_student_id as source_id,
        'local' as id_type
    from {{ ref('stg_sis__student') }}
    where local_student_id is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['student_ssid']) }} as student_key,
    student_ssid,
    source_system,
    source_id,
    id_type,
    'deterministic_ssid' as match_method,
    1.0 as match_confidence
from ids
where student_ssid is not null
group by all

-- One row per student per version. Join facts on student_key (stable) and, for point-in-time
-- reporting, restrict to the version valid on the event date:
--   event_date >= valid_from and event_date < coalesce(valid_to, timestamp'9999-12-31')
with snap as (
    select * from {{ ref('snap_student') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['student_ssid']) }} as student_key,
    {{ dbt_utils.generate_surrogate_key(['student_ssid', 'dbt_valid_from']) }} as student_version_key,
    student_ssid,
    local_student_id,
    first_name,
    last_name,
    birth_date,
    grade_level_code,
    school_cds,
    el_status,
    sped_flag,
    frpm_status,
    cast(dbt_valid_from as timestamp) as valid_from,
    cast(dbt_valid_to as timestamp) as valid_to,
    dbt_valid_to is null as is_current
from snap

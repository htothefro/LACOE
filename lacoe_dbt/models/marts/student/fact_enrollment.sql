{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='enrollment_id',
    liquid_clustered_by=['school_key', 'entry_date'],
    on_schema_change='fail'
) }}

-- Grain: one row per enrollment span (student x school x entry date).
-- Inner joins drop records that cannot resolve a student or school. The
-- row_count_reconciles test against staging reports any such loss.
select
    e.enrollment_id,
    x.student_key,
    s.school_key,
    e.entry_date,
    e.exit_date,
    e.grade_level_code,
    e._ingested_at
from {{ ref('stg_sis__enrollment') }} as e
inner join (
    select distinct student_key, student_ssid
    from {{ ref('int_student_xwalk') }}
) as x
    on e.student_ssid = x.student_ssid
inner join {{ ref('dim_school') }} as s
    on e.school_cds = s.school_cds
{% if is_incremental() %}
where e._ingested_at > (
    select coalesce(max(_ingested_at), timestamp'1900-01-01') - interval {{ var('lookback_days') }} days
    from {{ this }}
)
{% endif %}

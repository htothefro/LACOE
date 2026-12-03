{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['student_key', 'school_key', 'attendance_date'],
    liquid_clustered_by=['school_key', 'attendance_date'],
    on_schema_change='fail'
) }}

-- Grain: one row per student x school x calendar date.
select
    x.student_key,
    s.school_key,
    a.attendance_date,
    a.attendance_status_code,
    st.counts_as_present,
    a._ingested_at
from {{ ref('stg_sis__attendance') }} as a
inner join (
    select distinct student_key, student_ssid
    from {{ ref('int_student_xwalk') }}
) as x
    on a.student_ssid = x.student_ssid
inner join {{ ref('dim_school') }} as s
    on a.school_cds = s.school_cds
left join {{ ref('ref_attendance_status') }} as st
    on a.attendance_status_code = st.attendance_status_code
{% if is_incremental() %}
where a._ingested_at > (
    select coalesce(max(_ingested_at), timestamp'1900-01-01') - interval {{ var('lookback_days') }} days
    from {{ this }}
)
{% endif %}

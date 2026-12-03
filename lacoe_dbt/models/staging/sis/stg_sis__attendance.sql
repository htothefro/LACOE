with src as (
    select * from {{ source('bronze_sis', 'attendance') }}
),

latest as (
    select
        *,
        row_number() over (
            partition by StudentSSID, SchoolCDS, AttendanceDate
            order by _file_modified_at desc, _ingested_at desc
        ) as _rn
    from src
)

select
    cast(StudentSSID as string) as student_ssid,
    cast(SchoolCDS as string) as school_cds,
    cast(try_to_timestamp(AttendanceDate, 'yyyy-MM-dd') as date) as attendance_date,
    cast(StatusCode as string) as attendance_status_code,
    _ingested_at,
    _batch_id
from latest
where _rn = 1

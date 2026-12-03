with src as (
    select * from {{ source('bronze_sis', 'enrollment') }}
),

latest as (
    select
        *,
        row_number() over (
            partition by EnrollmentId
            order by _file_modified_at desc, _ingested_at desc
        ) as _rn
    from src
)

select
    cast(EnrollmentId as string) as enrollment_id,
    cast(StudentSSID as string) as student_ssid,
    cast(SchoolCDS as string) as school_cds,
    cast(try_to_timestamp(EntryDate, 'yyyy-MM-dd') as date) as entry_date,
    cast(try_to_timestamp(ExitDate, 'yyyy-MM-dd') as date) as exit_date,
    cast(GradeLevel as string) as grade_level_code,
    _ingested_at,
    _batch_id
from latest
where _rn = 1

with src as (
    select * from {{ source('bronze_sis', 'student') }}
),

latest as (
    select
        *,
        row_number() over (
            partition by StudentSSID
            order by _file_modified_at desc, _ingested_at desc
        ) as _rn
    from src
)

select
    cast(StudentSSID as string) as student_ssid,
    cast(LocalStudentId as string) as local_student_id,
    cast(FirstName as string) as first_name,
    cast(LastName as string) as last_name,
    cast(try_to_timestamp(BirthDate, 'yyyy-MM-dd') as date) as birth_date,
    cast(GradeLevel as string) as grade_level_code,
    cast(SchoolCDS as string) as school_cds,
    cast(ElStatus as string) as el_status,
    cast(try_cast(SpedFlag as boolean) as boolean) as sped_flag,
    cast(FrpmStatus as string) as frpm_status,
    _ingested_at,
    _batch_id
from latest
where _rn = 1

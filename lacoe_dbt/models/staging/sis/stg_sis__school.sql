with src as (
    select * from {{ source('bronze_sis', 'school') }}
),

latest as (
    select
        *,
        row_number() over (
            partition by SchoolCDS
            order by _file_modified_at desc, _ingested_at desc
        ) as _rn
    from src
)

select
    cast(SchoolCDS as string) as school_cds,
    cast(LeaCDS as string) as lea_cds,
    cast(SchoolName as string) as school_name,
    cast(SchoolType as string) as school_type,
    cast(GradeSpan as string) as grade_span,
    cast(Status as string) as school_status,
    _ingested_at,
    _batch_id
from latest
where _rn = 1

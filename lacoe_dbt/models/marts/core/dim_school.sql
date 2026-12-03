select
    {{ dbt_utils.generate_surrogate_key(['school_cds']) }} as school_key,
    school_cds,
    lea_cds,
    school_name,
    school_type,
    grade_span,
    school_status
from {{ ref('stg_sis__school') }}

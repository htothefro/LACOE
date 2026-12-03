-- Business rule: an enrollment cannot end before it starts.
select
    enrollment_id,
    entry_date,
    exit_date
from {{ ref('fact_enrollment') }}
where exit_date is not null
  and exit_date < entry_date

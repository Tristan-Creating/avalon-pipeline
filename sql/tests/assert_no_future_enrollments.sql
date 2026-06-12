-- Singular data-quality test: nothing in the fact table may be dated in the
-- future (guards against clock skew or corrupt event timestamps).
select f.enrollment_sk, d.full_date
from {{ ref('fact_enrollments') }} f
join {{ ref('dim_date') }} d on d.date_key = f.date_key
where d.full_date > current_date + 1

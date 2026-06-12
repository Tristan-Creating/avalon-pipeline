-- Singular data-quality test: any graded enrollment must be on the French
-- 0-20 scale. Returns offending rows (dbt fails if any are returned).
select enrollment_sk, grade
from {{ ref('fact_enrollments') }}
where grade is not null
  and (grade < 0 or grade > 20)

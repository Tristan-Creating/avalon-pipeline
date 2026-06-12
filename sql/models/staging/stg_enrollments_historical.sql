-- Historical enrollments from the operational schema (seeded batch data).
select
    enrollment_id,
    student_id,
    course_id,
    academic_year,
    enrolled_at,
    grade,
    status,
    'batch'::text as record_source
from {{ source('app', 'enrollments') }}

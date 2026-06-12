select
    student_id as student_key,
    student_id,
    full_name,
    program,
    program_level,
    faculty,
    enrollment_year,
    status
from {{ ref('stg_students') }}

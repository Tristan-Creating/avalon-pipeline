select
    course_id as course_key,
    course_id,
    code,
    title,
    faculty,
    level,
    semester,
    ects,
    teacher
from {{ ref('stg_courses') }}

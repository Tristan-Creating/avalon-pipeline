select
    s.student_id,
    s.first_name || ' ' || s.last_name as full_name,
    p.name as program,
    p.level as program_level,
    f.name as faculty,
    s.enrollment_year,
    s.status
from {{ source('app', 'students') }} s
join {{ source('app', 'programs') }} p on p.program_id = s.program_id
join {{ source('app', 'faculties') }} f on f.faculty_id = p.faculty_id

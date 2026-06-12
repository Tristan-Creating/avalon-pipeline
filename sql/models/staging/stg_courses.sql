select
    c.course_id,
    c.code,
    c.title,
    f.name as faculty,
    c.level,
    c.semester,
    c.ects,
    t.first_name || ' ' || t.last_name as teacher
from {{ source('app', 'courses') }} c
join {{ source('app', 'faculties') }} f on f.faculty_id = c.faculty_id
join {{ source('app', 'teachers') }} t on t.teacher_id = c.teacher_id

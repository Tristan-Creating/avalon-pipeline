-- One row per student × course × academic year, merging the seeded history
-- with live streamed enrollments. When both pipelines know the same
-- enrollment, the batch record wins (it carries grades & final status).
with unioned as (
    select student_id, course_id, academic_year, enrolled_at, grade, status, record_source,
           1 as source_priority
    from {{ ref('stg_enrollments_historical') }}
    union all
    select student_id, course_id, academic_year, enrolled_at, grade, status, record_source,
           2 as source_priority
    from {{ ref('stg_enrollments_stream') }}
),
deduped as (
    select *,
           row_number() over (
               partition by student_id, course_id, academic_year
               order by source_priority, enrolled_at
           ) as rn
    from unioned
)
select
    md5(d.student_id::text || ':' || d.course_id::text || ':' || d.academic_year::text) as enrollment_sk,
    (extract(year from d.enrolled_at)::int * 10000
     + extract(month from d.enrolled_at)::int * 100
     + extract(day from d.enrolled_at)::int)        as date_key,
    d.student_id                                    as student_key,
    d.course_id                                     as course_key,
    d.academic_year,
    d.grade,
    c.ects                                          as ects_attempted,
    case when d.status = 'completed' then c.ects else 0 end as ects_earned,
    d.status,
    d.record_source
from deduped d
join {{ ref('stg_courses') }} c on c.course_id = d.course_id
where d.rn = 1

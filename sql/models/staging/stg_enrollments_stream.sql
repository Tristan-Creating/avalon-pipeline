-- Streamed enrollments landed by the Kafka consumer.
-- The landing table is idempotent on event_id; here we additionally collapse
-- duplicate business keys (same student, course, year sent twice) keeping the
-- earliest occurrence.
with events as (
    select
        event_id,
        student_id,
        course_id,
        academic_year,
        occurred_at,
        row_number() over (
            partition by student_id, course_id, academic_year
            order by occurred_at, event_id
        ) as rn
    from {{ source('streaming', 'raw_enrollment_events') }}
    where event_type = 'enrollment.created'
)
select
    event_id,
    student_id,
    course_id,
    academic_year,
    occurred_at as enrolled_at,
    null::numeric(4, 2) as grade,
    'in_progress'::text as status,
    'stream'::text as record_source
from events
where rn = 1

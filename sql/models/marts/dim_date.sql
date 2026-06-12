-- Calendar dimension spanning all enrollment activity (batch + stream),
-- with the French academic calendar baked in (Sep-Aug, S1 = Sep-Jan).
with bounds as (
    select
        min(enrolled_at)::date - interval '30 days' as lo,
        max(enrolled_at)::date + interval '365 days' as hi
    from (
        select enrolled_at from {{ ref('stg_enrollments_historical') }}
        union all
        select enrolled_at from {{ ref('stg_enrollments_stream') }}
    ) all_enrollments
),
days as (
    select generate_series(lo, hi, interval '1 day')::date as full_date
    from bounds
)
select
    (extract(year from full_date)::int * 10000
     + extract(month from full_date)::int * 100
     + extract(day from full_date)::int)               as date_key,
    full_date,
    extract(year from full_date)::int                  as year,
    extract(month from full_date)::int                 as month,
    extract(day from full_date)::int                   as day,
    case when extract(month from full_date) >= 9
         then extract(year from full_date)::int
         else extract(year from full_date)::int - 1
    end                                                as academic_year,
    case when extract(month from full_date) >= 9 or extract(month from full_date) = 1
         then 'S1' else 'S2'
    end                                                as semester
from days

-- A vehicle cannot be on two trips at once: each trip must end before the next starts,
-- and the gap between them must be longer than the trip rule's gap (otherwise they
-- should have been one trip).
with trips as (
    select
        *,
        lead(started_at) over (partition by vehicle_id order by started_at) as next_started_at
    from {{ ref('fact_trips') }}
)

select trip_id, started_at, ended_at, next_started_at
from trips
where next_started_at is not null
    and (
        next_started_at <= ended_at
        or next_started_at - ended_at <= interval ({{ var('trip_gap_minutes') }}) minute
    )

-- Splits each vehicle's pings into trips.
-- Rule: walk a vehicle's pings in the order they were recorded; a new trip starts at the
-- first ping, and whenever the vehicle sent nothing for more than trip_gap_minutes
-- (5 by default). Pings arrive every 8 to 12 s while driving, so a gap that long means
-- the vehicle was parked. Late arrival does not matter: the order is recorded_at.
with ordered as (
    select
        *,
        lag(recorded_at) over by_vehicle as previous_recorded_at
    from {{ ref('stg_pings') }}
    window by_vehicle as (partition by vehicle_id order by recorded_at, sequence_number)
),

flagged as (
    select
        *,
        case
            when previous_recorded_at is null then 1
            when recorded_at - previous_recorded_at > interval ({{ var('trip_gap_minutes') }}) minute then 1
            else 0
        end as starts_trip
    from ordered
)

select
    *,
    sum(starts_trip) over (
        partition by vehicle_id
        order by recorded_at, sequence_number
        rows between unbounded preceding and current row
    ) as trip_number
from flagged

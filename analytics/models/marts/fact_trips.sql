-- One row per trip (see int_pings_with_trips for the 5-minute gap rule).
with pings as (
    select
        *,
        lag(latitude) over by_trip as previous_latitude,
        lag(longitude) over by_trip as previous_longitude
    from {{ ref('fact_pings') }}
    window by_trip as (partition by trip_id order by recorded_at, sequence_number)
)

select
    trip_id,
    vehicle_id,
    arg_min(vehicle_key, recorded_at) as vehicle_key,
    min(recorded_at) as started_at,
    max(recorded_at) as ended_at,
    (epoch_us(max(recorded_at)) - epoch_us(min(recorded_at))) / 1e6 as duration_seconds,
    count(*) as ping_count,
    coalesce(sum({{ haversine_km('previous_latitude', 'previous_longitude', 'latitude', 'longitude') }}), 0)
        as distance_km,
    avg(speed_kmh) as average_speed_kmh,
    max(speed_kmh) as max_speed_kmh,
    arg_min(h3_cell, recorded_at) as start_h3_cell,
    arg_max(h3_cell, recorded_at) as end_h3_cell
from pings
group by trip_id, vehicle_id

-- One row per valid, deduplicated ping, with its cell, minute, trip and the version of
-- the vehicle's details that was valid when it was recorded.
select
    p.vehicle_id || '#' || p.sequence_number as ping_key,
    p.vehicle_id,
    p.sequence_number,
    v.vehicle_key,
    p.vehicle_id || '/trip-' || lpad(p.trip_number::varchar, 3, '0') as trip_id,
    p.recorded_at,
    date_trunc('minute', p.recorded_at) as minute_start,
    p.event_day,
    p.kafka_timestamp,
    p.arrival_delay_seconds,
    case
        when p.arrival_delay_seconds > {{ var('late_after_seconds') }} then 'late'
        when p.arrival_delay_seconds > {{ var('on_time_limit_seconds') }} then 'borderline'
        else 'on_time'
    end as arrival_status,
    p.latitude,
    p.longitude,
    p.speed_kmh,
    p.h3_cell,
    p.copies_received
from {{ ref('int_pings_with_trips') }} as p
left join {{ ref('dim_vehicle') }} as v
    on p.vehicle_id = v.vehicle_id
    and p.recorded_at >= v.valid_from
    and (v.valid_to is null or p.recorded_at < v.valid_to)

-- Vehicles and average speed per H3 cell and UTC minute: the same columns and rules as
-- the batch job's cell_minute_stats (streaming/batch_analytics.py). Per cell and minute,
-- each vehicle's latest ping (by recorded_at, then sequence number, then speed) counts
-- once; average_speed_kmh is the mean of those latest speeds. The on_time_ columns use
-- only pings that reached Kafka within on_time_limit_seconds.
-- Both count a retried message once (the batch job since upgrade 1): this model reads
-- deduplicated pings, and the batch job keeps the first copy to reach Kafka.
-- compare_with_batch.py proves the numbers equal the batch job's on deduplicated input
-- and on the raw input with its planted duplicates.
with latest as (
    select
        *,
        row_number() over (
            partition by minute_start, h3_cell, vehicle_id
            order by recorded_at desc, sequence_number desc, speed_kmh desc
        ) as latest_rank,
        row_number() over (
            partition by minute_start, h3_cell, vehicle_id,
                arrival_delay_seconds <= {{ var('on_time_limit_seconds') }}
            order by recorded_at desc, sequence_number desc, speed_kmh desc
        ) as latest_rank_same_timeliness
    from {{ ref('fact_pings') }}
)

select
    cast(minute_start as date) as event_day,
    minute_start,
    h3_cell,
    count(*) filter (where latest_rank = 1) as vehicle_count,
    avg(speed_kmh) filter (where latest_rank = 1) as average_speed_kmh,
    count(*) as ping_count,
    count(*) filter (where arrival_delay_seconds > {{ var('late_after_seconds') }}) as late_pings,
    count(*) filter (
        where arrival_delay_seconds > {{ var('on_time_limit_seconds') }}
        and arrival_delay_seconds <= {{ var('late_after_seconds') }}
    ) as borderline_pings,
    count(*) filter (
        where latest_rank_same_timeliness = 1 and arrival_delay_seconds <= {{ var('on_time_limit_seconds') }}
    ) as on_time_vehicle_count,
    avg(speed_kmh) filter (
        where latest_rank_same_timeliness = 1 and arrival_delay_seconds <= {{ var('on_time_limit_seconds') }}
    ) as on_time_average_speed_kmh
from latest
group by minute_start, h3_cell

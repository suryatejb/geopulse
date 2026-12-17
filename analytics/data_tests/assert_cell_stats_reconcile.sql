-- agg_cell_minute_stats must account for every ping once, and count each vehicle once
-- per cell and minute.
with agg as (
    select sum(ping_count) as pings, sum(vehicle_count) as vehicles,
           sum(late_pings) as late, sum(borderline_pings) as borderline
    from {{ ref('agg_cell_minute_stats') }}
),

facts as (
    select
        count(*) as pings,
        count(distinct (minute_start, h3_cell, vehicle_id)) as vehicles,
        count(*) filter (where arrival_status = 'late') as late,
        count(*) filter (where arrival_status = 'borderline') as borderline
    from {{ ref('fact_pings') }}
)

select agg.*, facts.*
from agg, facts
where agg.pings <> facts.pings
    or agg.vehicles <> facts.vehicles
    or agg.late <> facts.late
    or agg.borderline <> facts.borderline

-- The vehicle whose details change halfway through the day must have two versions,
-- with different details, and pings must be attributed to each version by time.
with manifest as (
    select changed_vehicle, vehicle_changed_at::timestamptz as changed_at
    from {{ source('raw', 'sample_manifest') }}
),

versions as (
    select v.*
    from {{ ref('dim_vehicle') }} as v
    join manifest on v.vehicle_id = manifest.changed_vehicle
),

pings as (
    select
        count(*) filter (where p.vehicle_key = old.vehicle_key and p.recorded_at < m.changed_at) as old_ok,
        count(*) filter (where p.vehicle_key = new.vehicle_key and p.recorded_at >= m.changed_at) as new_ok,
        count(*) as total
    from {{ ref('fact_pings') }} as p
    join manifest as m on p.vehicle_id = m.changed_vehicle
    join versions as old on old.version_number = 1
    join versions as new on new.version_number = 2
)

select 'expected 2 versions' as problem from (select count(*) as n from versions) where n <> 2
union all
select 'details did not change'
from versions as old join versions as new on old.version_number = 1 and new.version_number = 2
where old.depot = new.depot and old.vehicle_type = new.vehicle_type
union all
select 'version 2 does not start at the change'
from versions join manifest on true
where version_number = 2 and valid_from <> manifest.changed_at
union all
select 'pings not split between versions by time'
from pings where old_ok = 0 or new_ok = 0 or old_ok + new_ok <> total

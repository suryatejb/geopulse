-- The vehicle registry's change log: one row each time a vehicle's details change.
select
    vehicle_id,
    depot,
    vehicle_type,
    changed_at
from {{ source('raw', 'vehicle_changes') }}

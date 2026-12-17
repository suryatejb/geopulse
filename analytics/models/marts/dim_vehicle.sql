-- Vehicle history, SCD Type 2: one row per version of a vehicle's details.
-- Built from the registry's full change log on every run, so it is deterministic and
-- needs no stored state (a dbt snapshot would only see the registry's state at each run).
-- A version is valid from valid_from (inclusive) to valid_to (exclusive); the current
-- version has valid_to null.
with versions as (
    select
        vehicle_id,
        depot,
        vehicle_type,
        changed_at as valid_from,
        lead(changed_at) over by_vehicle as valid_to,
        row_number() over by_vehicle as version_number
    from {{ ref('stg_vehicle_changes') }}
    window by_vehicle as (partition by vehicle_id order by changed_at)
)

select
    vehicle_id || '#' || version_number as vehicle_key,
    vehicle_id,
    version_number,
    depot,
    vehicle_type,
    valid_from,
    valid_to,
    valid_to is null as is_current
from versions

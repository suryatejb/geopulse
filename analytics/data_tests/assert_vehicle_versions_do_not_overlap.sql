-- SCD2 check: a vehicle's versions must not overlap, must not leave gaps, and exactly
-- one must be current. Returns the offending rows; any row fails the build.
with versions as (
    select
        *,
        lead(valid_from) over (partition by vehicle_id order by valid_from) as next_valid_from,
        count(*) filter (where is_current) over (partition by vehicle_id) as current_versions
    from {{ ref('dim_vehicle') }}
)

select vehicle_key, valid_from, valid_to, next_valid_from, current_versions
from versions
where valid_to <= valid_from                                     -- empty or backwards range
    or (next_valid_from is not null and valid_to is distinct from next_valid_from)  -- overlap or gap
    or (next_valid_from is null and valid_to is not null)        -- last version closed
    or current_versions <> 1

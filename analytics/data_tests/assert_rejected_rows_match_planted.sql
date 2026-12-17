-- Every invalid row planted must be in stg_pings_rejected under the right reason, and
-- nothing else may be rejected. A row per reason whose count differs.
with planted as (
    unpivot (select unnest(invalid_planted) from {{ source('raw', 'sample_manifest') }})
    on columns(*)
    into name reject_reason value planted
),

found as (
    select reject_reason, count(*) as found
    from {{ ref('stg_pings_rejected') }}
    group by reject_reason
)

select
    coalesce(planted.reject_reason, found.reject_reason) as reject_reason,
    coalesce(planted, 0) as planted,
    coalesce(found, 0) as found
from planted
full outer join found on planted.reject_reason = found.reject_reason
where coalesce(planted, 0) <> coalesce(found, 0)

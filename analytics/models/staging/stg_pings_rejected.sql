{{ config(materialized='table') }}
-- Invalid messages, kept with their reason instead of being dropped silently.
select
    reject_reason,
    source_topic,
    source_partition,
    source_offset,
    kafka_timestamp,
    raw_payload,
    vehicle_id,
    sequence_number,
    latitude,
    longitude,
    speed_kmh,
    recorded_at
from {{ ref('stg_raw_pings_checked') }}
where reject_reason is not null

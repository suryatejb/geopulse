{{ config(materialized='table') }}
-- Valid pings, one row per (vehicle_id, sequence_number). A repeated delivery (an API
-- retry) is dropped; the first copy to reach Kafka is kept, as the writer's
-- "insert, do nothing on conflict" keeps the first one it stores.
with valid as (
    select * from {{ ref('stg_raw_pings_checked') }} where reject_reason is null
),

ranked as (
    select
        *,
        row_number() over copies as copy_number,
        count(*) over (partition by vehicle_id, sequence_number) as copies_received
    from valid
    window copies as (
        partition by vehicle_id, sequence_number
        order by kafka_timestamp, source_partition, source_offset
    )
)

select
    vehicle_id,
    sequence_number,
    latitude,
    longitude,
    speed_kmh,
    recorded_at,
    geopulse_h3_cell(latitude, longitude) as h3_cell,
    kafka_timestamp,
    -- computed as the batch job computes it, so the 45 s and 90 s lines fall identically
    epoch_us(kafka_timestamp) / 1e6 - epoch_us(recorded_at) / 1e6 as arrival_delay_seconds,
    event_day,
    source_topic,
    source_partition,
    source_offset,
    copies_received
from ranked
where copy_number = 1

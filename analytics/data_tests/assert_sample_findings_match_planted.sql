-- The models must find exactly what generate_sample.py planted: duplicate deliveries,
-- distinct valid pings, trips, late and borderline arrivals. A row per mismatch.
with manifest as (
    select * from {{ source('raw', 'sample_manifest') }}
),

found as (
    select
        (select sum(copies_received - 1) from {{ ref('stg_pings') }}) as duplicates,
        (select count(*) from {{ ref('fact_pings') }}) as valid_unique_pings,
        (select count(*) from {{ ref('fact_trips') }}) as trips,
        (select count(*) from {{ ref('fact_pings') }} where arrival_status = 'late') as late,
        (select count(*) from {{ ref('fact_pings') }} where arrival_status = 'borderline') as borderline
),

checks as (
    select 'duplicates' as finding, duplicates_planted as planted, duplicates as found from manifest, found
    union all
    select 'valid_unique_pings', manifest.valid_unique_pings, found.valid_unique_pings from manifest, found
    union all
    select 'trips', trips_driven, trips from manifest, found
    union all
    select 'late', late_planted, late from manifest, found
    union all
    select 'borderline', borderline_planted, borderline from manifest, found
)

select * from checks where planted is distinct from found

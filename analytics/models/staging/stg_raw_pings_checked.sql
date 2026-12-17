-- Every archived message, with the reason it is invalid (null when it is valid).
-- The rules are the batch job's (streaming/batch_analytics.py, _valid_pings) and the
-- API's model (app/models.py); the first rule that fails names the reason.
select
    *,
    case
        when vehicle_id is null and sequence_number is null and latitude is null
            and longitude is null and speed_kmh is null and recorded_at is null
            then 'unparseable_payload'
        when vehicle_id is null or length(vehicle_id) = 0 then 'missing_vehicle_id'
        when sequence_number is null then 'missing_sequence_number'
        when sequence_number < 1 then 'invalid_sequence_number'
        when recorded_at is null then 'missing_recorded_at'
        when latitude is null or latitude not between -90 and 90 then 'latitude_out_of_range'
        when longitude is null or longitude not between -180 and 180 then 'longitude_out_of_range'
        when speed_kmh is null or speed_kmh not between 0 and 300 then 'speed_out_of_range'
    end as reject_reason
from {{ source('raw', 'raw_pings') }}

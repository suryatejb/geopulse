-- Every H3 cell that has at least one ping. Cells are assigned exactly as the API and
-- the batch job assign them: app.geo.location_cell (H3 resolution 8), called here
-- through a DuckDB function registered by plugins/geopulse_udfs.py.
select
    h3_cell,
    geopulse_h3_resolution() as h3_resolution,
    geopulse_h3_center_latitude(h3_cell) as center_latitude,
    geopulse_h3_center_longitude(h3_cell) as center_longitude,
    count(*) as ping_count,
    min(recorded_at) as first_ping_at,
    max(recorded_at) as last_ping_at
from {{ ref('fact_pings') }}
group by h3_cell

"""dbt-duckdb plugin: SQL functions for the GeoPulse models.

geopulse_h3_cell(latitude, longitude) is the API's and the batch job's own cell
function (app.geo.location_cell, H3 resolution 8), so the models assign exactly the
same cells. The other two give a cell's centre, for dim_cell.
"""

import h3
from dbt.adapters.duckdb.plugins import BasePlugin
from duckdb import DuckDBPyConnection
from duckdb.sqltypes import DOUBLE, VARCHAR

from app.geo import H3_RESOLUTION, location_cell


def cell_center_latitude(cell: str) -> float:
    return h3.cell_to_latlng(cell)[0]


def cell_center_longitude(cell: str) -> float:
    return h3.cell_to_latlng(cell)[1]


class Plugin(BasePlugin):
    def configure_connection(self, conn: DuckDBPyConnection) -> None:
        conn.create_function("geopulse_h3_cell", location_cell, [DOUBLE, DOUBLE], VARCHAR)
        conn.create_function("geopulse_h3_center_latitude", cell_center_latitude, [VARCHAR], DOUBLE)
        conn.create_function("geopulse_h3_center_longitude", cell_center_longitude, [VARCHAR], DOUBLE)
        conn.execute(f"CREATE OR REPLACE MACRO geopulse_h3_resolution() AS {H3_RESOLUTION}")

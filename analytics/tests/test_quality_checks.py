"""Each custom quality check must fail when the problem it guards against is present.

For every case: copy the built database, break one thing in the copy, and run the real
dbt test against it. The untouched copy must pass the same tests.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ANALYTICS = Path(__file__).resolve().parents[1]

CASES = {
    "overlapping vehicle versions": (
        "assert_vehicle_versions_do_not_overlap",
        "UPDATE build.dim_vehicle SET valid_to = valid_to + INTERVAL 1 HOUR "
        "WHERE vehicle_key = 'vehicle-00042#1'",
    ),
    "two current versions": (
        "assert_vehicle_versions_do_not_overlap",
        "UPDATE build.dim_vehicle SET valid_to = NULL, is_current = true "
        "WHERE vehicle_key = 'vehicle-00042#1'",
    ),
    "overlapping trips": (
        "assert_trips_do_not_overlap",
        "UPDATE build.fact_trips SET ended_at = ended_at + INTERVAL 6 HOUR "
        "WHERE trip_id = 'vehicle-00001/trip-001'",
    ),
    "trips that should have been one": (
        "assert_trips_do_not_overlap",
        "UPDATE build.fact_trips SET started_at = (SELECT ended_at + INTERVAL 1 MINUTE "
        "FROM build.fact_trips WHERE trip_id = 'vehicle-00001/trip-001') "
        "WHERE trip_id = 'vehicle-00001/trip-002'",
    ),
    "latitude outside the service area": (
        "fact_pings,test_name:value_between",
        "UPDATE build.fact_pings SET latitude = 41.5 WHERE ping_key = 'vehicle-00001#1'",
    ),
    "a duplicate not counted": (
        "assert_sample_findings_match_planted",
        "UPDATE build.stg_pings SET copies_received = 1 WHERE (vehicle_id, sequence_number) = "
        "(SELECT (vehicle_id, sequence_number) FROM build.stg_pings WHERE copies_received > 1 "
        "ORDER BY ALL LIMIT 1)",
    ),
    "an invalid row lost": (
        "assert_rejected_rows_match_planted",
        "DELETE FROM build.stg_pings_rejected WHERE source_offset = "
        "(SELECT min(source_offset) FROM build.stg_pings_rejected WHERE reject_reason = 'speed_out_of_range')",
    ),
    "history ignored": (
        "assert_changed_vehicle_history",
        "UPDATE build.fact_pings SET vehicle_key = 'vehicle-00042#1' WHERE vehicle_id = 'vehicle-00042'",
    ),
    "a ping counted twice in the statistics": (
        "assert_cell_stats_reconcile",
        "UPDATE build.agg_cell_minute_stats SET ping_count = ping_count + 1 "
        "WHERE (minute_start, h3_cell) = (SELECT (minute_start, h3_cell) FROM build.agg_cell_minute_stats "
        "ORDER BY ALL LIMIT 1)",
    ),
}
SELECTED = sorted({selector for selector, _ in CASES.values()})


def dbt_test(db: Path, selectors: list[str]) -> subprocess.CompletedProcess[str]:
    dbt = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    env = dict(os.environ, DBT_PROFILES_DIR=str(ANALYTICS), GEOPULSE_DUCKDB_PATH=db.as_posix(),
               GEOPULSE_SAMPLE_DIR="data")
    return subprocess.run([str(dbt), "test", "--select", *selectors], cwd=ANALYTICS, env=env,
                          capture_output=True, text=True)


@pytest.fixture
def db_copy(build_db: Path, tmp_path: Path) -> Path:
    copy = tmp_path / "geopulse.duckdb"
    shutil.copyfile(build_db, copy)
    return copy


def test_untouched_build_passes(db_copy: Path) -> None:
    result = dbt_test(db_copy, SELECTED)
    assert result.returncode == 0, result.stdout[-3000:]
    assert "PASS=0" not in result.stdout and "Nothing to do" not in result.stdout


@pytest.mark.parametrize("case", CASES)
def test_check_catches_the_problem(db_copy: Path, case: str) -> None:
    import duckdb

    selector, breakage = CASES[case]
    con = duckdb.connect(str(db_copy))
    changed = con.execute(breakage).fetchone()[0]
    con.close()
    assert changed >= 1, "the breakage changed nothing"
    result = dbt_test(db_copy, [selector])
    assert result.returncode == 1, result.stdout[-3000:]
    assert " FAIL " in result.stdout

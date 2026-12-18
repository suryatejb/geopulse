"""The per-day publish: a day's rows are replaced, every other day's are kept, a rerun
changes nothing, and nothing is published from a build that holds another day's rows."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from orchestration import analytics_day, settings

DAY1, DAY2 = date(2026, 1, 1), date(2026, 1, 2)


@pytest.fixture(autouse=True)
def pipeline_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GEOPULSE_PIPELINE_HOME", str(tmp_path))
    return tmp_path


def make_build(day: date, pings: int, vehicles: int = 2, stray: bool = False) -> None:
    """A models.duckdb like dbt's build of one day, with `pings` pings in one cell."""
    folder = analytics_day.extract(day)
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "models.duckdb").unlink(missing_ok=True)  # a rebuild replaces the build
    con = duckdb.connect(str(folder / "models.duckdb"))
    con.execute("SET TimeZone = 'UTC'")
    con.execute("CREATE SCHEMA build")
    d = day.isoformat()  # ping keys differ between days: sequence numbers keep rising
    con.execute(f"""CREATE TABLE build.fact_pings AS
        SELECT 'vehicle-1#' || ({day.toordinal() * 100_000} + i) AS ping_key, 'vehicle-1/trip-001' AS trip_id,
               TIMESTAMPTZ '{d} 10:00:00+00' + i * INTERVAL 10 SECOND AS recorded_at,
               DATE '{d}' AS event_day
        FROM range({pings}) t(i)""")
    if stray:
        con.execute("INSERT INTO build.fact_pings VALUES ('vehicle-1#x', 'vehicle-1/trip-001', "
                    "TIMESTAMPTZ '2025-12-31 10:00:00+00', DATE '2025-12-31')")
    con.execute(f"""CREATE TABLE build.agg_cell_minute_stats AS
        SELECT DATE '{d}' AS event_day, TIMESTAMPTZ '{d} 10:00:00+00' AS minute_start, 'cell-a' AS h3_cell,
               {pings} AS ping_count""")
    con.execute(f"""CREATE TABLE build.fact_trips AS
        SELECT 'vehicle-1/trip-001' AS trip_id, TIMESTAMPTZ '{d} 10:00:00+00' AS started_at""")
    con.execute(f"""CREATE TABLE build.stg_pings_rejected AS
        SELECT 'unparseable_payload' AS reject_reason, NULL::TIMESTAMPTZ AS recorded_at,
               TIMESTAMPTZ '{d} 23:59:59+00' AS kafka_timestamp""")
    con.execute(f"""CREATE TABLE build.dim_cell AS
        SELECT 'cell-a' AS h3_cell, 8 AS h3_resolution, 40.7 AS center_latitude, -73.9 AS center_longitude,
               {pings}::BIGINT AS ping_count, TIMESTAMPTZ '{d} 10:00:00+00' AS first_ping_at,
               TIMESTAMPTZ '{d} 11:00:00+00' AS last_ping_at""")
    con.execute(f"""CREATE TABLE build.dim_vehicle AS
        SELECT 'vehicle-' || i || '#1' AS vehicle_key FROM range({vehicles}) t(i)""")
    con.close()


def published(sql: str):
    con = duckdb.connect(str(settings.published_db()), read_only=True)
    try:
        con.execute("SET TimeZone = 'UTC'")
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_days_are_replaced_independently_and_reruns_change_nothing() -> None:
    make_build(DAY1, pings=3)
    make_build(DAY2, pings=5, vehicles=3)
    analytics_day.publish(DAY1, "run-1")
    analytics_day.publish(DAY2, "run-2")
    first = analytics_day.checksums(DAY1, DAY2)
    analytics_day.publish(DAY1, "run-1-again")  # a rerun of day 1
    assert analytics_day.checksums(DAY1, DAY2) == first
    assert first["fact_pings"]["2026-01-01"][0] == 3 and first["fact_pings"]["2026-01-02"][0] == 5
    assert first["duplicates"] == {"ping_key": 0, "trip_id": 0}
    # each day's trip_id carries its day, so the same trip number on two days stays distinct
    assert published("SELECT trip_id FROM published.fact_trips ORDER BY trip_id") == [
        ("vehicle-1/2026-01-01/trip-001",), ("vehicle-1/2026-01-02/trip-001",)]
    # a rejected row with no recorded_at belongs to its Kafka day
    assert published("SELECT count(*) FROM published.stg_pings_rejected") == [(2,)]


def test_late_rows_for_an_earlier_day_replace_only_that_day() -> None:
    make_build(DAY1, pings=3)
    make_build(DAY2, pings=5, vehicles=3)
    analytics_day.publish(DAY1, "run-1")
    analytics_day.publish(DAY2, "run-2")
    make_build(DAY1, pings=4)  # day 1 rebuilt with a late ping
    analytics_day.publish(DAY1, "run-3")
    sums = analytics_day.checksums(DAY1, DAY2)
    assert sums["fact_pings"]["2026-01-01"][0] == 4 and sums["fact_pings"]["2026-01-02"][0] == 5
    # dim_cell adds up every day's cells; dim_vehicle stays the newest day's (3 vehicles)
    assert published("SELECT ping_count FROM published.dim_cell") == [(9,)]
    assert sums["dim_vehicle"][0] == 3


def test_a_build_with_another_days_rows_is_not_published() -> None:
    make_build(DAY1, pings=3)
    analytics_day.publish(DAY1, "run-1")
    before = analytics_day.checksums(DAY1, DAY2)
    make_build(DAY2, pings=5, stray=True)
    with pytest.raises(RuntimeError, match="another day"):
        analytics_day.publish(DAY2, "run-2")
    assert analytics_day.checksums(DAY1, DAY2) == before  # the transaction was rolled back


def test_interval_check_blocks_an_empty_day() -> None:
    folder = analytics_day.extract(DAY1)
    folder.mkdir(parents=True)
    con = duckdb.connect()
    con.execute(f"""COPY (SELECT DATE '2026-01-01' AS event_day, NULL::TIMESTAMPTZ AS recorded_at LIMIT 0)
                    TO '{(folder / 'raw_pings.parquet').as_posix()}' (FORMAT parquet)""")
    con.close()
    assert analytics_day.main(["build", "--day", "2026-01-01"]) == analytics_day.BLOCKED


def write_raw(rows: str) -> Path:
    folder = analytics_day.extract(DAY1)
    folder.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"""COPY (SELECT * FROM (VALUES {rows}) t(event_day, recorded_at))
                    TO '{(folder / 'raw_pings.parquet').as_posix()}' (FORMAT parquet)""")
    con.close()
    return folder


def test_interval_check_finds_rows_of_another_day_and_an_early_end() -> None:
    start, end = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)
    folder = write_raw("(DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 06:00:00+00'), "
                       "(DATE '2026-01-02', TIMESTAMPTZ '2026-01-02 06:00:00+00')")
    assert analytics_day.interval_check(folder, start, end)["errors"] == ["1 rows outside the data interval"]
    folder = write_raw("(DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 06:00:00+00')")
    check = analytics_day.interval_check(folder, start, end)
    assert check["errors"] == [] and len(check["warnings"]) == 1  # newest ping 18 h before the end


def test_checksums_ignore_the_last_bits_of_floating_point_sums(tmp_path: Path) -> None:
    # 0.1 + 0.2 and 0.3 differ in their last bits, as a sum taken in another order can
    con = duckdb.connect(str(tmp_path / "x.duckdb"))
    con.execute("CREATE SCHEMA published")
    con.execute("CREATE TABLE published.t AS SELECT 0.1::DOUBLE + 0.2::DOUBLE AS a, 'x' AS b "
                "UNION ALL SELECT 0.3::DOUBLE, 'x'")
    expression = analytics_day._row_hash(con, "t")
    assert expression == 'hash(round("a", 6), "b")'
    first, second = (h for (h,) in con.execute(f"SELECT {expression} FROM published.t").fetchall())
    assert first == second
    con.close()

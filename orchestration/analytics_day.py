"""The dbt side of the daily pipeline: build one day's models, then publish that day.

  build      check the day's extract covers its data interval, then `dbt build` the
             unchanged upgrade 2 models on that one day (every test must pass); exits 3
             (runner.BLOCKED) when a check or test fails, 1 on an error
  publish    in one DuckDB transaction, replace that day's rows in the published tables
  checksums  per table and day: row count and an order-independent checksum

The upgrade 2 models build from the whole sample at once; here each build holds one
day, and the publish keeps every other day's rows:

  fact_pings, agg_cell_minute_stats   rows of event_day D are replaced
  fact_trips                          rows of trips that started on D are replaced
  stg_pings_rejected                  rows whose archive day (recorded_at's date, else
                                      Kafka's) is D are replaced
  dim_cell                            a view over dim_cell_daily, which keeps each day's
                                      per-cell counts
  dim_vehicle                         replaced by the build of the newest day published
                                      (the registry only grows, so it holds every version)

A day's build numbers its trips from 1, so the publish adds the day to trip_id
(vehicle-00001/2026-01-02/trip-001) to keep it unique across days.

  python -m orchestration.analytics_day build --day 2026-01-02
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

from orchestration import settings
from orchestration.runner import BLOCKED

REPO = Path(__file__).resolve().parent.parent
ANALYTICS = REPO / "analytics"
# table -> the day a row belongs to (with the session's time zone set to UTC)
DAILY_TABLES = {
    "fact_pings": "event_day",
    "agg_cell_minute_stats": "event_day",
    "fact_trips": "started_at::date",
    "stg_pings_rejected": "coalesce(recorded_at::date, kafka_timestamp::date)",
}
WITH_TRIP_ID = ("fact_pings", "fact_trips")
WARN_GAP = timedelta(hours=12)


def _emit(result: dict) -> None:
    print(json.dumps(result, default=str), flush=True)


def extract(day: date) -> Path:
    return settings.extracts() / day.isoformat()


# --- build -----------------------------------------------------------------------------------

def interval_check(folder: Path, start: datetime, end: datetime) -> dict:
    """The data-interval check that replaces dbt's source freshness here.

    dbt's freshness compares the newest ping with the clock, so a backfill or a rerun of
    an older day would always fail it. This compares with the run's data interval: the
    day must have rows, every row must belong to the interval, and the newest ping more
    than 12 hours before the interval's end is reported as a warning (a gap at the end
    of the day)."""
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        rows, newest, outside = con.execute(
            "SELECT count(*), max(recorded_at), "
            "count(*) FILTER (WHERE event_day <> ?::DATE) FROM read_parquet(?)",
            [start.date(), (folder / "raw_pings.parquet").as_posix()],
        ).fetchone()
    finally:
        con.close()
    errors = []
    if rows == 0:
        errors.append("no rows for the data interval")
    if outside:
        errors.append(f"{outside} rows outside the data interval")
    warnings = []
    if newest is not None and end - newest > WARN_GAP:
        warnings.append(f"newest ping {newest.isoformat()} is more than 12 h before the interval's end")
    return {"rows": rows, "newest_recorded_at": newest, "interval": [start, end],
            "errors": errors, "warnings": warnings}


def build(day: date, slow_seconds: int) -> dict:
    from analytics.pipeline import failed_checks

    folder = extract(day)
    start = datetime.combine(day, datetime.min.time(), UTC)  # the run's data interval, or a
    check = interval_check(folder, start, start + timedelta(days=1))  # late day's own
    result = {"day": day, "interval_check": check}
    if check["errors"]:
        return result | {"built": False, "failed": check["errors"], "blocked": True}
    if slow_seconds:  # test switch: makes the run slow enough to miss its deadline
        print(f"test switch: sleeping {slow_seconds} s", flush=True)
        time.sleep(slow_seconds)

    db_file, target = folder / "models.duckdb", folder / "target"
    db_file.unlink(missing_ok=True)
    shutil.rmtree(target, ignore_errors=True)
    env = dict(os.environ, DBT_PROFILES_DIR=str(ANALYTICS), GEOPULSE_SAMPLE_DIR=folder.as_posix(),
               GEOPULSE_DUCKDB_PATH=db_file.as_posix())
    dbt = Path(sys.executable).parent / "dbt"
    code = subprocess.run([str(dbt), "build", "--target-path", str(target), "--log-path", str(folder / "logs")],
                          cwd=ANALYTICS, env=env).returncode
    failed = failed_checks(target / "run_results.json") if code else []
    return result | {"built": code == 0, "failed": failed, "blocked": code != 0 and only_tests_failed(target),
                     "build_db": str(db_file)}


def only_tests_failed(target: Path) -> bool:
    """True when dbt ran and only tests failed (the data is wrong: retrying cannot help);
    False when something errored (a model, a test that could not run, no results)."""
    results_file = target / "run_results.json"
    if not results_file.exists():
        return False
    statuses = [r["status"] for r in json.loads(results_file.read_text(encoding="utf-8"))["results"]]
    bad = [s for s in statuses if s not in ("success", "pass", "warn", "skipped")]
    return bool(bad) and all(s == "fail" for s in bad)


# --- publish ---------------------------------------------------------------------------------

def _select(table: str, day: date) -> str:
    if table in WITH_TRIP_ID:
        return (f"SELECT * REPLACE (replace(trip_id, '/trip-', '/{day.isoformat()}/trip-') AS trip_id) "
                f"FROM b.build.{table}")
    return f"SELECT * FROM b.build.{table}"


def publish(day: date, run_id: str, db_file: Path | None = None) -> dict:
    db_file = db_file or settings.published_db()
    build_db = extract(day) / "models.duckdb"
    if not build_db.exists():
        raise SystemExit(f"no build for {day}: {build_db}")
    db_file.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_file))
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"ATTACH '{build_db.as_posix()}' AS b (READ_ONLY)")
        con.execute("BEGIN TRANSACTION")
        con.execute("CREATE SCHEMA IF NOT EXISTS published")
        con.execute("CREATE TABLE IF NOT EXISTS published.publish_log "
                    "(day DATE, published_at TIMESTAMPTZ, run_id VARCHAR, row_counts VARCHAR)")
        counts = {}
        for table, day_of in DAILY_TABLES.items():
            stray = con.execute(f"SELECT count(*) FROM b.build.{table} WHERE {day_of} <> ?", [day]).fetchone()[0]
            if stray:
                raise RuntimeError(f"build.{table} has {stray} rows of another day")
            con.execute(f"CREATE TABLE IF NOT EXISTS published.{table} AS {_select(table, day)} WHERE false")
            con.execute(f"DELETE FROM published.{table} WHERE {day_of} = ?", [day])
            con.execute(f"INSERT INTO published.{table} {_select(table, day)}")
            counts[table] = con.execute(f"SELECT count(*) FROM b.build.{table}").fetchone()[0]

        con.execute("CREATE TABLE IF NOT EXISTS published.dim_cell_daily AS "
                    "SELECT NULL::DATE AS event_day, * FROM b.build.dim_cell WHERE false")
        con.execute("DELETE FROM published.dim_cell_daily WHERE event_day = ?", [day])
        con.execute("INSERT INTO published.dim_cell_daily SELECT ?::DATE, * FROM b.build.dim_cell", [day])
        con.execute("""
            CREATE OR REPLACE VIEW published.dim_cell AS
            SELECT h3_cell, any_value(h3_resolution) AS h3_resolution,
                   any_value(center_latitude) AS center_latitude,
                   any_value(center_longitude) AS center_longitude,
                   sum(ping_count)::BIGINT AS ping_count,
                   min(first_ping_at) AS first_ping_at, max(last_ping_at) AS last_ping_at
            FROM published.dim_cell_daily GROUP BY h3_cell""")
        counts["dim_cell_daily"] = con.execute("SELECT count(*) FROM b.build.dim_cell").fetchone()[0]

        newest = con.execute("SELECT max(day) FROM published.publish_log").fetchone()[0]
        replaced_vehicles = newest is None or day >= newest
        if replaced_vehicles:
            con.execute("CREATE OR REPLACE TABLE published.dim_vehicle AS SELECT * FROM b.build.dim_vehicle")
            counts["dim_vehicle"] = con.execute("SELECT count(*) FROM published.dim_vehicle").fetchone()[0]

        con.execute("INSERT INTO published.publish_log VALUES (?, ?, ?, ?)",
                    [day, datetime.now(UTC), run_id, json.dumps(counts)])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    return {"day": day, "published": counts, "dim_vehicle_replaced": replaced_vehicles}


def _row_hash(con, table: str) -> str:
    """hash() of a row's columns, with DOUBLE columns rounded to 6 decimal places: DuckDB
    sums floating-point values in parallel, in an order that varies, so averages and
    distances can differ in their last bits from one build of the same data to the next."""
    columns = con.execute("SELECT column_name, data_type FROM information_schema.columns "
                          "WHERE table_schema = 'published' AND table_name = ? ORDER BY ordinal_position",
                          [table]).fetchall()
    parts = [f'round("{name}", 6)' if kind in ("DOUBLE", "FLOAT") else f'"{name}"' for name, kind in columns]
    return f"hash({', '.join(parts)})"


def checksums(first: date, last: date, db_file: Path | None = None) -> dict:
    """Per table and day: [rows, sum of every row's 64-bit hash] (order-independent)."""
    con = duckdb.connect(str(db_file or settings.published_db()), read_only=True)
    try:
        con.execute("SET TimeZone = 'UTC'")
        result = {}
        for table, day_of in (DAILY_TABLES | {"dim_cell_daily": "event_day"}).items():
            rows = con.execute(
                f"SELECT {day_of} AS d, count(*), sum({_row_hash(con, table)}::HUGEINT)::VARCHAR "
                f"FROM published.{table} WHERE {day_of} BETWEEN ? AND ? GROUP BY d ORDER BY d",
                [first, last]).fetchall()
            result[table] = {d.isoformat(): [n, h] for d, n, h in rows}
        vehicles = con.execute(f"SELECT count(*), sum({_row_hash(con, 'dim_vehicle')}::HUGEINT)::VARCHAR "
                               "FROM published.dim_vehicle").fetchone()
        result["dim_vehicle"] = list(vehicles)
        result["duplicates"] = {  # across every published day, not only first..last
            "ping_key": con.execute("SELECT count(*) - count(DISTINCT ping_key) FROM published.fact_pings").fetchone()[0],
            "trip_id": con.execute("SELECT count(*) - count(DISTINCT trip_id) FROM published.fact_trips").fetchone()[0],
        }
    finally:
        con.close()
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("build")
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--slow-seconds", type=int, default=0)
    p = sub.add_parser("publish")
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--run-id", required=True)
    p = sub.add_parser("checksums")
    p.add_argument("--first", type=date.fromisoformat, required=True)
    p.add_argument("--last", type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)

    if args.command == "build":
        result = build(args.day, args.slow_seconds)
        _emit(result)
        return 0 if result["built"] else BLOCKED if result["blocked"] else 1
    if args.command == "publish":
        _emit(publish(args.day, args.run_id))
        return 0
    _emit(checksums(args.first, args.last))
    return 0


if __name__ == "__main__":
    sys.exit(main())

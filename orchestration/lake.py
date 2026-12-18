"""The Spark side of the daily pipeline: Iceberg tables with Iceberg's file-based catalog.

  land       (used by orchestration/simulate.py, not the DAG) append one generated day,
             or its held-back part, to raw_pings; add new registry rows to vehicle_changes
  detect     the day's raw rows, and earlier published days that received rows since they
             were published (late data): their raw row count grew
  stage      Write-Audit: write the day's curated rows to a branch of pings_clean and
             audit them there; then extract the day's raw rows, registry and manifest for dbt
  publish    fast-forward pings_clean's main branch to the audited branch (written and
             audited again first if main moved since stage); record the day
  checksums  per day: row count and an order-independent checksum of pings_clean

Every command prints one JSON line last (the task's result); stage and publish exit 3
(runner.BLOCKED) when the audit fails, any command exits 1 on an error. Reads of
raw_pings are pinned to the snapshot `detect` saw, so rows that land while a run is in
progress wait for the next run.

  python -m orchestration.lake detect --day 2026-01-02
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

from orchestration import settings
from orchestration.runner import BLOCKED

RAW = "raw_pings"
REGISTRY = "vehicle_changes"
LANDED = "landed_parts"
PUBLISHED_DAYS = "published_days"
ADDITIVE = ("messages", "valid_unique_pings", "trips_driven", "duplicates_planted",
            "late_planted", "borderline_planted")


def spark_session():
    """A local Spark session on the pipeline's Iceberg warehouse."""
    os.environ.setdefault("LAKE_CATALOG", "hadoop")
    os.environ.setdefault("ICEBERG_WAREHOUSE", settings.warehouse().as_uri())
    os.environ.setdefault("LAKE_NAMESPACE", settings.NAMESPACE)
    os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "4")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    jar = settings.iceberg_jar()
    if not jar.exists():
        raise SystemExit(f"Iceberg jar not found: {jar} (run infra/airflow/local/setup.sh)")
    memory = os.environ.get("GEOPULSE_SPARK_MEMORY", "1g")
    os.environ.setdefault(
        "PYSPARK_SUBMIT_ARGS",
        f"--master local[2] --driver-memory {memory} --driver-class-path {jar} pyspark-shell",
    )
    from streaming.lake_session import create_lake_spark_session

    spark = create_lake_spark_session("geopulse-daily-pipeline")
    spark.sparkContext.setLogLevel("ERROR")
    # Extracts are read by DuckDB: timestamps as UTC microseconds, not Spark's INT96.
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    return spark


def _table(name: str) -> str:
    from streaming.lake_session import lake_table

    return lake_table(name)


def _exists(spark, name: str) -> bool:
    return spark.catalog.tableExists(_table(name))


def _ensure_tables(spark) -> None:
    from streaming.lake_archive import METADATA_PROPERTIES, ensure_raw_pings_table

    ensure_raw_pings_table(spark)  # also creates the namespace
    props = f"TBLPROPERTIES ('format-version' = '2', {METADATA_PROPERTIES})"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {_table(REGISTRY)} (vehicle_id STRING, depot STRING, "
              f"vehicle_type STRING, changed_at TIMESTAMP) USING iceberg {props}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {_table(LANDED)} (day DATE, part STRING, manifest STRING, "
              f"landed_at TIMESTAMP) USING iceberg {props}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {_table(PUBLISHED_DAYS)} (day DATE, raw_rows BIGINT, "
              f"raw_snapshot BIGINT, published_at TIMESTAMP) USING iceberg {props}")


def _current_snapshot(spark, name: str) -> int | None:
    row = spark.sql(f"SELECT snapshot_id FROM {_table(name)}.refs WHERE name = 'main'").first()
    return row.snapshot_id if row else None


def _raw_at(spark, snapshot: int):
    return spark.read.option("snapshot-id", snapshot).table(_table(RAW))


def _now() -> datetime:
    # Aware datetimes: PySpark would read a naive one in the machine's local time zone.
    return datetime.now(UTC)


def _emit(result: dict) -> None:
    print(json.dumps(result, default=str), flush=True)


# --- land (the simulated archiver) ------------------------------------------------------

def land(spark, day: date, part: str) -> dict:
    from pyspark.sql import functions as F

    from streaming.lakehouse.generator import RAW_PINGS_COLUMNS

    _ensure_tables(spark)
    folder = settings.landing() / day.isoformat() / ("held_back" if part == "held_back" else "")
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    landed = spark.table(_table(LANDED)).where((F.col("day") == F.lit(day)) & (F.col("part") == part)).count()
    if landed:
        return {"day": day, "part": part, "landed": False, "reason": "already landed"}
    rows = spark.read.parquet(str(folder / "raw_pings.parquet")).select(*RAW_PINGS_COLUMNS)
    count = rows.count()
    rows.writeTo(_table(RAW)).append()
    if part == "main":
        registry = spark.read.parquet(str(folder / "vehicle_changes.parquet"))
        registry.createOrReplaceTempView("landing_registry")
        spark.sql(f"""
            MERGE INTO {_table(REGISTRY)} t USING landing_registry s
            ON t.vehicle_id = s.vehicle_id AND t.changed_at = s.changed_at
            WHEN NOT MATCHED THEN INSERT *""")
    spark.createDataFrame([(day, part, json.dumps(manifest), _now())],
                          "day date, part string, manifest string, landed_at timestamp") \
        .writeTo(_table(LANDED)).append()
    return {"day": day, "part": part, "landed": True, "rows": count,
            "raw_snapshot": _current_snapshot(spark, RAW)}


def register(spark, vehicle_id: str, depot: str, vehicle_type: str, changed_at: datetime) -> dict:
    """Add one registry row (the fix for a day blocked by an unknown vehicle)."""
    _ensure_tables(spark)
    spark.createDataFrame([(vehicle_id, depot, vehicle_type, changed_at)],
                          "vehicle_id string, depot string, vehicle_type string, changed_at timestamp") \
        .createOrReplaceTempView("new_registry")
    spark.sql(f"""
        MERGE INTO {_table(REGISTRY)} t USING new_registry s
        ON t.vehicle_id = s.vehicle_id AND t.changed_at = s.changed_at
        WHEN NOT MATCHED THEN INSERT *""")
    return {"registered": vehicle_id, "changed_at": changed_at}


# --- detect -------------------------------------------------------------------------------

def _late_days(spark, day: date, snapshot: int, max_late_days: int) -> tuple[list[date], list[date]]:
    """Published days before `day` that received rows since they were published: their raw
    row count is now higher than the count recorded when they were published. Exact,
    because raw_pings is only ever appended to. Days within the window are counted from
    the data at the pinned snapshot (only their partitions are read); older days from
    Iceberg's partition metadata, only to report them."""
    from pyspark.sql import functions as F

    first = day - timedelta(days=max_late_days)
    published = {r.day: r.raw_rows for r in spark.table(_table(PUBLISHED_DAYS)).collect()}
    recent = {r.event_day: r["count"] for r in _raw_at(spark, snapshot)
              .where((F.col("event_day") >= F.lit(first)) & (F.col("event_day") < F.lit(day)))
              .groupBy("event_day").count().collect()}
    older = {r.partition.event_day: r.record_count for r in spark.sql(
        f"SELECT partition, record_count FROM {_table(RAW)}.partitions").collect()
        if r.partition.event_day < first}
    late = sorted(d for d, n in recent.items() if d in published and n > published[d])
    too_old = sorted(d for d, n in older.items() if d in published and n > published[d])
    return late, too_old


def detect(spark, day: date, max_late_days: int) -> dict:
    _ensure_tables(spark)
    snapshot = _current_snapshot(spark, RAW)
    if snapshot is None:
        return {"day": day, "has_data": False, "rows": 0, "days": [], "raw_snapshot": None,
                "late_days": [], "too_old": []}
    rows_today = _raw_at(spark, snapshot).where(f"event_day = DATE'{day.isoformat()}'").count()
    late, too_old = _late_days(spark, day, snapshot, max_late_days)
    days = late + ([day] if rows_today else [])
    return {"day": day, "has_data": rows_today > 0, "rows": rows_today, "days": days,
            "late_days": late, "too_old": too_old, "raw_snapshot": snapshot}


# --- stage and publish -----------------------------------------------------------------------

def _branch(day: date) -> str:
    return f"audit_{day:%Y%m%d}"


def _has_branch(spark, table: str, branch: str) -> bool:
    return spark.sql(f"SELECT 1 FROM {table}.refs WHERE name = '{branch}'").count() > 0


def _single_parquet(frame, target: Path) -> None:
    """Write a DataFrame as one Parquet file at `target` (DuckDB reads it by name)."""
    folder = target.with_suffix(".parts")
    frame.coalesce(1).write.mode("overwrite").parquet(str(folder))
    [part] = folder.glob("part-*.parquet")
    part.replace(target)
    shutil.rmtree(folder)


def sum_manifests(parts: list[dict]) -> dict:
    """One day's manifest from the manifests of its landed parts: the main part's, with
    the counts of later parts (held-back messages) added. The dbt tests compare the
    models with it, so a reprocessed day must find exactly the pings of every part."""
    [main] = [p for p in parts if p.get("part") == "main"]
    total = dict(main)
    for extra in (p for p in parts if p.get("part") != "main"):
        for key in ADDITIVE:
            total[key] += extra[key]
        total["invalid_planted"] = {k: v + extra["invalid_planted"].get(k, 0)
                                    for k, v in total["invalid_planted"].items()}
    total["parts"] = [p["part"] for p in parts]
    return total


def _manifest_for(spark, day: date) -> dict:
    from pyspark.sql import functions as F

    return sum_manifests([json.loads(r.manifest) for r in spark.table(_table(LANDED))
                          .where(F.col("day") == F.lit(day)).orderBy("landed_at").collect()])


def _day_raw(spark, day: date, snapshot: int):
    from pyspark.sql import functions as F

    raw = _raw_at(spark, snapshot).where(F.col("event_day") == F.lit(day))
    # The API puts the H3 cell in every message; the curated table keeps it as a column.
    return raw.withColumn("h3_cell", F.get_json_object(F.col("raw_payload").cast("string"), "$.h3_cell"))


def write_and_audit(spark, day: date, snapshot: int, bug: str | None) -> list[dict]:
    """Write-Audit on a new branch from the current main: the day's curated rows replace
    the day on the branch only, and the audit checks them there."""
    from streaming.lakehouse.wap import _in_day, audit, ensure_clean_table, transform

    raw = _day_raw(spark, day, snapshot)
    table = ensure_clean_table(spark)
    branch = _branch(day)
    # A retry or a rerun starts from the current main branch, never from an old attempt.
    spark.sql(f"ALTER TABLE {table} DROP BRANCH IF EXISTS {branch}")
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch}")
    transform(raw, day, bug).writeTo(f"{table}.branch_{branch}").overwrite(_in_day(day))
    return audit(spark, table, branch, raw, day)


def _is_ancestor(spark, table: str, ancestor: int | None, head: int) -> bool:
    """Whether `ancestor` is in the history of snapshot `head` (None: an empty main)."""
    if ancestor is None:
        return True
    parents = {r.snapshot_id: r.parent_id for r in spark.sql(f"SELECT snapshot_id, parent_id FROM {table}.snapshots")
               .collect()}
    while head is not None:
        if head == ancestor:
            return True
        head = parents.get(head)
    return False


def stage(spark, day: date, snapshot: int, bug: str | None) -> dict:
    from pyspark.sql import functions as F

    _ensure_tables(spark)
    checks = write_and_audit(spark, day, snapshot, bug)
    passed = all(c["ok"] for c in checks)
    raw = _day_raw(spark, day, snapshot)
    branch = _branch(day)

    folder = settings.extracts() / day.isoformat()
    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    from streaming.lakehouse.generator import RAW_PINGS_COLUMNS

    _single_parquet(raw.select(*RAW_PINGS_COLUMNS), folder / "raw_pings.parquet")
    end = datetime.combine(day + timedelta(days=1), time(0), UTC)
    _single_parquet(spark.table(_table(REGISTRY)).where(F.col("changed_at") < F.lit(end)),
                    folder / "vehicle_changes.parquet")
    manifest = _manifest_for(spark, day)
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return {"day": day, "branch": branch, "bug": bug, "audit_passed": passed, "checks": checks,
            "raw_snapshot": snapshot, "extract": str(folder), "parts": manifest["parts"]}


def publish(spark, day: date, snapshot: int, bug: str | None) -> dict:
    """Fast-forward main to the day's audited branch. When another day was published
    since this day's stage (a run that processes several days: Airflow runs a mapped
    group's tasks breadth-first), main is no longer the branch's base and cannot be
    fast-forwarded; the day is then written and audited again on a new branch from the
    current main. The rows are the same: the read is pinned to the same raw snapshot."""
    from pyspark.sql import functions as F

    from streaming.lake_session import CATALOG
    from streaming.lakehouse.layout import _table_name
    from streaming.lakehouse.wap import clean_table

    table = clean_table()
    branch = _branch(day)
    before = _current_snapshot(spark, "pings_clean")
    checks = None
    if _has_branch(spark, table, branch):
        head = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = '{branch}'").first().snapshot_id
        if not _is_ancestor(spark, table, before, head):
            checks = write_and_audit(spark, day, snapshot, bug)
            if not all(c["ok"] for c in checks):
                return {"day": day, "action": "blocked: the audit failed on the new branch", "checks": checks,
                        "audit_passed": False}
        spark.sql(f"CALL {CATALOG}.system.fast_forward('{_table_name(table)}', 'main', '{branch}')")
        spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
        action = "fast-forwarded main" + (" (written and audited again: main had moved)" if checks else "")
    else:
        # A retry after a publish that succeeded: the branch is already merged and dropped.
        recorded = spark.table(_table(PUBLISHED_DAYS)).where(
            (F.col("day") == F.lit(day)) & (F.col("raw_snapshot") == snapshot)).count()
        if not recorded:
            raise SystemExit(f"no audited branch {branch} to publish")
        action = "already published"
    raw_rows = _raw_at(spark, snapshot).where(F.col("event_day") == F.lit(day)).count()
    spark.createDataFrame([(day, raw_rows, snapshot, _now())],
                          "day date, raw_rows bigint, raw_snapshot bigint, published_at timestamp") \
        .createOrReplaceTempView("published_now")
    spark.sql(f"""
        MERGE INTO {_table(PUBLISHED_DAYS)} t USING published_now s ON t.day = s.day
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    return {"day": day, "action": action, "main_before": before,
            "main_after": _current_snapshot(spark, "pings_clean"), "raw_rows": raw_rows,
            **({"checks": checks} if checks else {})}


def checksums(spark, first: date, last: date) -> dict:
    from streaming.lakehouse.wap import clean_table, day_checksums

    table = clean_table()
    duplicates = spark.table(table).groupBy("source_topic", "vehicle_id", "sequence_number").count() \
        .where("count > 1").count()
    return {"main_snapshot": _current_snapshot(spark, "pings_clean"),
            "pings_clean": day_checksums(spark, table, first, last), "duplicate_pings": duplicates}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("land")
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--part", choices=["main", "held_back"], default="main")
    p = sub.add_parser("detect")
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--max-late-days", type=int, default=7)
    p = sub.add_parser("stage")
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--snapshot", type=int, required=True)
    p.add_argument("--bug", choices=["skip_dedup"], default=None)
    p = sub.add_parser("publish")
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--snapshot", type=int, required=True)
    p.add_argument("--bug", choices=["skip_dedup"], default=None)
    p = sub.add_parser("checksums")
    p.add_argument("--first", type=date.fromisoformat, required=True)
    p.add_argument("--last", type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)

    spark = spark_session()
    try:
        if args.command == "land":
            result = land(spark, args.day, args.part)
        elif args.command == "detect":
            result = detect(spark, args.day, args.max_late_days)
        elif args.command == "stage":
            result = stage(spark, args.day, args.snapshot, args.bug)
        elif args.command == "publish":
            result = publish(spark, args.day, args.snapshot, args.bug)
        else:
            result = checksums(spark, args.first, args.last)
    finally:
        spark.stop()
    _emit(result)
    return BLOCKED if result.get("audit_passed") is False else 0


if __name__ == "__main__":
    sys.exit(main())

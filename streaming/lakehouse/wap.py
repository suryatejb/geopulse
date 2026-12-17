"""Write-Audit-Publish for a curated table, and an idempotent backfill built on it.

pings_clean holds one row per ping: valid pings only, each counted once (the first copy
to reach Kafka, the batch job's rule since upgrade 1). A day is published in three steps:

  write    the day's rows go to a new Iceberg branch, audit_<day>_<n>; readers of
           the table (its main branch) do not see them
  audit    checks run against the branch (below)
  publish  only if every check passes, main is fast-forwarded to the branch, in one
           commit; otherwise main is left exactly as it was and the branch is kept for
           inspection

The checks reuse the upgrade 2 rules (analytics/models/staging/stg_raw_pings_checked.sql
and the service area in analytics/dbt_project.yml):

  has_rows            the day is not empty
  all_valid           no row breaks the API's validation rules
  in_service_area     every position is inside the service area
  one_row_per_ping    no (topic, vehicle, sequence number) appears twice
  complete            as many rows as distinct valid pings in the raw data for the day

A backfill of a date range is the same publish, day by day. Run twice, it must give the
same rows: the check compares each day's row count and an order-independent checksum.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from streaming.lake_archive import METADATA_PROPERTIES
from streaming.lake_session import CATALOG, lake_table
from streaming.lakehouse.layout import BUCKETS, _table_name

CLEAN_TABLE = "pings_clean"
SERVICE_AREA = {"lat_min": 40.69, "lat_max": 40.81, "lon_min": -74.03, "lon_max": -73.89}
CLEAN_COLUMNS = ("source_topic", "vehicle_id", "sequence_number", "latitude", "longitude",
                 "speed_kmh", "recorded_at", "kafka_timestamp", "h3_cell", "event_day")
VALID = (
    "vehicle_id IS NOT NULL AND length(vehicle_id) > 0 "
    "AND sequence_number BETWEEN 1 AND 9223372036854775807 "
    "AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180 "
    "AND speed_kmh BETWEEN 0 AND 300 AND recorded_at IS NOT NULL"
)
IN_AREA = (
    f"latitude BETWEEN {SERVICE_AREA['lat_min']} AND {SERVICE_AREA['lat_max']} "
    f"AND longitude BETWEEN {SERVICE_AREA['lon_min']} AND {SERVICE_AREA['lon_max']}"
)


def clean_table() -> str:
    return lake_table(CLEAN_TABLE)


def ensure_clean_table(spark: SparkSession) -> str:
    table = clean_table()
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            source_topic STRING, vehicle_id STRING, sequence_number BIGINT, latitude DOUBLE,
            longitude DOUBLE, speed_kmh DOUBLE, recorded_at TIMESTAMP, kafka_timestamp TIMESTAMP,
            h3_cell STRING, event_day DATE
        )
        USING iceberg
        PARTITIONED BY (days(recorded_at), bucket({BUCKETS}, vehicle_id))
        TBLPROPERTIES ('format-version' = '2', {METADATA_PROPERTIES})
        """
    )
    spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY h3_cell, recorded_at")
    return table


def _in_day(day: date):
    start = F.lit(f"{day.isoformat()} 00:00:00+00:00").cast("timestamp")
    end = F.lit(f"{(day + timedelta(days=1)).isoformat()} 00:00:00+00:00").cast("timestamp")
    return (F.col("recorded_at") >= start) & (F.col("recorded_at") < end)


def _day(raw: DataFrame, day: date) -> DataFrame:
    return raw.where(_in_day(day))


def transform(raw: DataFrame, day: date, bug: str | None = None) -> DataFrame:
    """The curated rows for one day. `bug` injects a fault, for the blocked-publish demo."""
    rows = _day(raw, day)
    if bug != "keep_invalid":
        rows = rows.where(VALID)
    if bug != "skip_dedup":
        first = Window.partitionBy("source_topic", "vehicle_id", "sequence_number").orderBy(
            "kafka_timestamp", "source_partition", "source_offset")
        rows = rows.withColumn("_copy", F.row_number().over(first)).where("_copy = 1").drop("_copy")
    if bug == "swap_coordinates":
        rows = rows.withColumn("_lat", F.col("longitude")).withColumn("longitude", F.col("latitude")) \
            .withColumn("latitude", F.col("_lat")).drop("_lat")
    return rows.select(*CLEAN_COLUMNS)


def audit(spark: SparkSession, table: str, branch: str, raw: DataFrame, day: date) -> list[dict]:
    on_branch = _day(spark.read.option("branch", branch).table(table), day)
    stats = on_branch.agg(
        F.count("*").alias("rows"),
        F.count(F.when(~F.expr(VALID), 1)).alias("invalid"),
        F.count(F.when(~F.expr(IN_AREA), 1)).alias("outside"),
        F.countDistinct("source_topic", "vehicle_id", "sequence_number").alias("distinct_pings"),
    ).first()
    expected = _day(raw, day).where(VALID).select("source_topic", "vehicle_id", "sequence_number").distinct().count()
    return [
        {"check": "has_rows", "ok": stats.rows > 0, "value": stats.rows},
        {"check": "all_valid", "ok": stats.invalid == 0, "value": stats.invalid},
        {"check": "in_service_area", "ok": stats.outside == 0, "value": stats.outside},
        {"check": "one_row_per_ping", "ok": stats.rows == stats.distinct_pings,
         "value": stats.rows - stats.distinct_pings},
        {"check": "complete", "ok": stats.rows == expected, "value": f"{stats.rows} of {expected}"},
    ]


def _main_snapshot(spark: SparkSession, table: str) -> int | None:
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return row.snapshot_id if row else None


def publish_day(spark: SparkSession, raw: DataFrame, day: date, run: str, bug: str | None = None) -> dict:
    table = ensure_clean_table(spark)
    branch = f"audit_{day:%Y%m%d}_{run}"
    main_before = _main_snapshot(spark, table)
    rows_before = spark.table(table).count()
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH IF NOT EXISTS {branch}")
    # write: replace exactly this day's rows, on the branch only
    transform(raw, day, bug).writeTo(f"{table}.branch_{branch}").overwrite(_in_day(day))
    checks = audit(spark, table, branch, raw, day)
    passed = all(c["ok"] for c in checks)
    if passed:
        spark.sql(f"CALL {CATALOG}.system.fast_forward('{_table_name(table)}', 'main', '{branch}')")
        spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
    main_after = _main_snapshot(spark, table)
    return {
        "day": day.isoformat(), "branch": branch, "bug": bug, "published": passed, "checks": checks,
        "main_snapshot_before": main_before, "main_snapshot_after": main_after,
        "main_unchanged": main_before == main_after,
        "main_rows_before": rows_before, "main_rows_after": spark.table(table).count(),
    }


def day_checksums(spark: SparkSession, table: str, first: date, last: date) -> dict[str, list]:
    """Per day: row count and the sum of every row's 64-bit hash (order-independent)."""
    rows = spark.table(table).where(F.col("event_day").between(F.lit(first), F.lit(last))).groupBy("event_day").agg(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64(*CLEAN_COLUMNS).cast("decimal(38,0)")).cast("string").alias("checksum"),
    ).orderBy("event_day").collect()
    return {r.event_day.isoformat(): [r.rows, r.checksum] for r in rows}


def backfill(spark: SparkSession, raw: DataFrame, first: date, last: date, run: str) -> list[dict]:
    results, day = [], first
    while day <= last:
        results.append(publish_day(spark, raw, day, run))
        day += timedelta(days=1)
    return results

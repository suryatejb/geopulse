"""Prove agg_cell_minute_stats gives the batch job's numbers, by running the batch job.

Runs streaming.batch_analytics.cell_minute_stats (the real Spark code) on the sample
twice and compares it with the dbt table in the "build" schema:

  1. deduplicated input (valid pings, first copy of each vehicle + sequence number):
     every column of every (minute, cell) row must be equal (floats to 1e-9);
  2. the raw input, as the batch job reads the archive today: the vehicle and speed
     columns must still be equal, and the extra pings the batch counts must be exactly
     the duplicates planted. The batch job does not deduplicate, so a retried message
     is counted twice in ping_count and in the late counts; dbt counts it once.

Run pipeline.py (or dbt build) first. Exit code 0 when both comparisons hold.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import tempfile
from pathlib import Path

import duckdb

ANALYTICS = Path(__file__).resolve().parent
ROOT = ANALYTICS.parent
sys.path.insert(0, str(ROOT))
os.environ["PYTHONPATH"] = os.pathsep.join(filter(None, [str(ROOT), os.environ.get("PYTHONPATH")]))
os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession, Window, functions as F  # noqa: E402

from streaming.batch_analytics import _valid_pings, cell_minute_stats  # noqa: E402

COLUMNS = ["event_day", "minute_start", "h3_cell", "vehicle_count", "average_speed_kmh",
           "ping_count", "late_pings", "borderline_pings", "on_time_vehicle_count",
           "on_time_average_speed_kmh"]
FLOATS = {"average_speed_kmh", "on_time_average_speed_kmh"}
STATISTICS = ["event_day", "vehicle_count", "average_speed_kmh", "on_time_vehicle_count",
              "on_time_average_speed_kmh"]


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName("geopulse-dbt-comparison")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )


def batch_rows(events, path: Path) -> None:
    """Run the batch job and write its rows to CSV (timestamps as UTC epoch micros)."""
    days = events.agg(F.min(F.to_date("recorded_at")), F.max(F.to_date("recorded_at"))).first()
    stats = cell_minute_stats(events, start_date=days[0], end_date=days[1])
    stats = stats.select(
        F.col("event_day").cast("string").alias("event_day"),
        F.unix_micros("minute_start").alias("minute_start"),
        *COLUMNS[2:],
    )
    with path.open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(COLUMNS)
        for row in stats.toLocalIterator():
            out.writerow(["" if v is None else repr(v) if isinstance(v, float) else v for v in row])


def differences(con, batch_csv: Path, columns: list[str]) -> dict:
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE batch AS
        SELECT event_day::DATE AS event_day, make_timestamptz(minute_start::BIGINT) AS minute_start,
               h3_cell, vehicle_count::BIGINT AS vehicle_count,
               average_speed_kmh::DOUBLE AS average_speed_kmh, ping_count::BIGINT AS ping_count,
               late_pings::BIGINT AS late_pings, borderline_pings::BIGINT AS borderline_pings,
               on_time_vehicle_count::BIGINT AS on_time_vehicle_count,
               on_time_average_speed_kmh::DOUBLE AS on_time_average_speed_kmh
        FROM read_csv('{batch_csv.as_posix()}', header = true, all_varchar = true)
    """)
    differs = " OR ".join(
        f"abs(b.{c} - d.{c}) > 1e-9 OR (b.{c} IS NULL) <> (d.{c} IS NULL)" if c in FLOATS
        else f"b.{c} IS DISTINCT FROM d.{c}"
        for c in columns
    )
    return dict(zip(
        ["batch_rows", "dbt_rows", "rows_only_in_one", "rows_with_different_values",
         "batch_ping_count", "dbt_ping_count", "batch_late_pings", "dbt_late_pings",
         "batch_borderline_pings", "dbt_borderline_pings"],
        con.execute(f"""
            SELECT
                (SELECT count(*) FROM batch),
                (SELECT count(*) FROM build.agg_cell_minute_stats),
                count(*) FILTER (WHERE b.h3_cell IS NULL OR d.h3_cell IS NULL),
                count(*) FILTER (WHERE b.h3_cell IS NOT NULL AND d.h3_cell IS NOT NULL AND ({differs})),
                (SELECT sum(ping_count) FROM batch), (SELECT sum(ping_count) FROM build.agg_cell_minute_stats),
                (SELECT sum(late_pings) FROM batch), (SELECT sum(late_pings) FROM build.agg_cell_minute_stats),
                (SELECT sum(borderline_pings) FROM batch),
                (SELECT sum(borderline_pings) FROM build.agg_cell_minute_stats)
            FROM batch AS b
            FULL OUTER JOIN build.agg_cell_minute_stats AS d
                ON b.minute_start = d.minute_start AND b.h3_cell = d.h3_cell
        """).fetchone(),
        strict=True,
    ))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=ANALYTICS / "data")
    parser.add_argument("--db", type=Path, default=ANALYTICS / "target" / "geopulse.duckdb")
    args = parser.parse_args()
    manifest = json.loads((args.data_dir / "manifest.json").read_text(encoding="utf-8"))

    spark = spark_session()
    with tempfile.TemporaryDirectory() as tmp:
        raw = spark.read.parquet(str((args.data_dir / "raw_pings.parquet").resolve()))
        first_copy = Window.partitionBy("vehicle_id", "sequence_number").orderBy(
            "kafka_timestamp", "source_partition", "source_offset")
        deduplicated = (_valid_pings(raw).withColumn("copy", F.row_number().over(first_copy))
                        .where("copy = 1").drop("copy"))
        dedup_csv, raw_csv = Path(tmp) / "dedup.csv", Path(tmp) / "raw.csv"
        batch_rows(deduplicated, dedup_csv)
        batch_rows(raw, raw_csv)
        spark.stop()

        con = duckdb.connect(str(args.db), read_only=True)
        con.execute("SET TimeZone = 'UTC'")
        same_input = differences(con, dedup_csv, COLUMNS[:1] + COLUMNS[3:])
        raw_input = differences(con, raw_csv, STATISTICS)
        con.close()

    extra_pings = raw_input["batch_ping_count"] - raw_input["dbt_ping_count"]
    checks = {
        "deduplicated input: identical": same_input["rows_only_in_one"] == 0
        and same_input["rows_with_different_values"] == 0
        and same_input["batch_ping_count"] == same_input["dbt_ping_count"],
        "raw input: same vehicles and speeds": raw_input["rows_only_in_one"] == 0
        and raw_input["rows_with_different_values"] == 0,
        "raw input: extra pings = duplicates planted": extra_pings == manifest["duplicates_planted"],
    }
    print(json.dumps({
        "deduplicated_input": same_input,
        "raw_input": raw_input,
        "batch_extra_pings_from_duplicates": extra_pings,
        "duplicates_planted": manifest["duplicates_planted"],
        "checks": checks,
    }, indent=2, default=str))
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())

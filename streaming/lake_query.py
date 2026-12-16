"""Read-only queries on the lake for the tests (run in the lake-query pod, Spark local mode).

Prints tab-separated rows on standard output (Spark's own log goes to standard error).
Nothing private is printed: no bucket name, no credentials.

  summary                     rows, snapshots and data files per table, and raw_pings
                              rows per source (Kafka topic or backfill run)
  pings                       vehicle_id, sequence_number, partition, offset of every
                              archived Kafka ping (topic "pings"), for the Citus check
  backfill --run-id ID        rows and distinct offsets of one backfill run
  snapshots --table T [--last N]
                              newest snapshots: time, operation, rows added, and the
                              streaming query ID / epoch the archiver recorded
  cell-minutes --from-minute S --to-minute S
                              the batch's cell_minute_stats rows for those UTC minutes
                              (epoch seconds, inclusive)
"""

import argparse
import sys

from pyspark.sql import SparkSession, functions as F

from streaming.lake_session import CATALOG, lake_catalog_settings, lake_namespace


def _session() -> SparkSession:
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("geopulse-lake-query")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
    )
    for key, value in lake_catalog_settings().items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _table(name: str) -> str:
    return f"{CATALOG}.{lake_namespace()}.{name}"


def _tables(spark: SparkSession) -> list[str]:
    return sorted(
        row.tableName
        for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{lake_namespace()}").collect()
    )


def _print(*values) -> None:
    print("\t".join("" if v is None else str(v) for v in values))


def summary(spark: SparkSession, _args) -> None:
    _print("TABLE", "ROWS", "SNAPSHOTS", "DATA_FILES")
    names = _tables(spark)
    for name in names:
        table = _table(name)
        rows = spark.table(table).count()
        snapshots = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first().n
        files = spark.sql(f"SELECT count(*) AS n FROM {table}.files").first().n
        _print(name, rows, snapshots, files)
    if "raw_pings" in names:
        _print()
        _print("SOURCE", "ROWS")
        for row in (
            spark.table(_table("raw_pings"))
            .groupBy("source_topic")
            .count()
            .orderBy("source_topic")
            .collect()
        ):
            _print(row.source_topic, row["count"])


def pings(spark: SparkSession, _args) -> None:
    for row in (
        spark.table(_table("raw_pings"))
        .where(F.col("source_topic") == "pings")
        .select("vehicle_id", "sequence_number", "source_partition", "source_offset")
        .toLocalIterator()
    ):
        _print(*row)


def backfill(spark: SparkSession, args) -> None:
    rows = spark.table(_table("raw_pings")).where(
        F.col("source_topic") == f"backfill-{args.run_id}"
    )
    stats = rows.agg(
        F.count("*").alias("rows"),
        F.countDistinct("source_partition", "source_offset").alias("offsets"),
        F.countDistinct("vehicle_id").alias("vehicles"),
        F.min("event_day").alias("first_day"),
        F.max("event_day").alias("last_day"),
    ).first()
    _print("ROWS", "DISTINCT_OFFSETS", "VEHICLES", "FIRST_DAY", "LAST_DAY")
    _print(stats.rows, stats.offsets, stats.vehicles, stats.first_day, stats.last_day)


def snapshots(spark: SparkSession, args) -> None:
    table = _table(args.table)
    _print("COMMITTED_AT", "SNAPSHOT_ID", "OPERATION", "ADDED_ROWS", "QUERY_ID", "EPOCH", "APP_ID")
    for row in spark.sql(
        f"""
        SELECT committed_at, snapshot_id, operation,
               summary['added-records'] AS added_rows,
               summary['spark.sql.streaming.queryId'] AS query_id,
               summary['spark.sql.streaming.epochId'] AS epoch,
               summary['spark.app.id'] AS app_id
        FROM {table}.snapshots ORDER BY committed_at DESC LIMIT {int(args.last)}
        """
    ).collect()[::-1]:
        _print(
            row.committed_at.strftime("%H:%M:%S"),
            row.snapshot_id,
            row.operation,
            row.added_rows,
            row.query_id,
            row.epoch,
            row.app_id,
        )


def cell_minutes(spark: SparkSession, args) -> None:
    stats = spark.table(_table("cell_minute_stats")).where(
        F.unix_timestamp("minute_start").between(args.from_minute, args.to_minute)
    )
    for row in stats.orderBy("minute_start", "h3_cell").toLocalIterator():
        _print(
            int(row.minute_start.timestamp()),
            row.h3_cell,
            row.vehicle_count,
            repr(row.average_speed_kmh),
            row.ping_count,
            row.late_pings,
            row.borderline_pings,
            row.on_time_vehicle_count,
            repr(row.on_time_average_speed_kmh) if row.on_time_average_speed_kmh is not None else "",
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("summary")
    commands.add_parser("pings")
    p = commands.add_parser("backfill")
    p.add_argument("--run-id", required=True)
    p = commands.add_parser("snapshots")
    p.add_argument("--table", default="raw_pings", choices=["raw_pings", "batch_reports", "cell_minute_stats"])
    p.add_argument("--last", type=int, default=10)
    p = commands.add_parser("cell-minutes")
    p.add_argument("--from-minute", type=int, required=True)
    p.add_argument("--to-minute", type=int, required=True)
    args = parser.parse_args()

    spark = _session()
    try:
        {
            "summary": summary,
            "pings": pings,
            "backfill": backfill,
            "snapshots": snapshots,
            "cell-minutes": cell_minutes,
        }[args.command](spark, args)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

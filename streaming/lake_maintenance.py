"""Lake maintenance: expire old Iceberg snapshots.

Every commit to an Iceberg table adds a snapshot (a version of the table). The archiver
commits about once a minute, so raw_pings gains about 1,440 snapshots a day. Old
snapshots keep their data files alive (for "time travel"), even files a later commit
replaced. Expiring them lets Iceberg delete those files and keeps the table's metadata
small.

Expiry never changes what a query sees now: the current snapshot is always kept, and so
is every file it uses.

Run nightly by Airflow after the batch job, and by hand in the tests:
  python -m streaming.lake_maintenance --older-than-minutes 1440 --retain-last 10
"""

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from streaming.lake_session import CATALOG, create_lake_spark_session, lake_namespace

TABLES = ("raw_pings", "batch_reports", "cell_minute_stats")
MIN_RETAIN_LAST = 1
MAX_OLDER_THAN_MINUTES = 30 * 24 * 60


def snapshot_count(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").collect()[0].n


def expire_snapshots(
    spark: SparkSession, table: str, *, older_than: datetime, retain_last: int
) -> dict[str, int]:
    """Expire snapshots of one table; returns the counts Iceberg reports."""
    cutoff = older_than.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    row = spark.sql(
        f"CALL {CATALOG}.system.expire_snapshots("
        f"table => '{table}', "
        f"older_than => TIMESTAMP '{cutoff}', "
        f"retain_last => {int(retain_last)})"
    ).collect()[0]
    return row.asDict()


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Expire old Iceberg snapshots.")
    parser.add_argument(
        "--older-than-minutes",
        type=int,
        default=24 * 60,
        help="Expire snapshots older than this (default: one day).",
    )
    parser.add_argument(
        "--retain-last",
        type=int,
        default=10,
        help="Always keep at least this many of the newest snapshots (default 10).",
    )
    return parser.parse_args()


def main() -> None:
    args = _arguments()
    if not 0 <= args.older_than_minutes <= MAX_OLDER_THAN_MINUTES:
        raise ValueError(f"older-than-minutes must be between 0 and {MAX_OLDER_THAN_MINUTES}")
    if args.retain_last < MIN_RETAIN_LAST:
        raise ValueError(f"retain-last must be at least {MIN_RETAIN_LAST}")
    older_than = datetime.now(timezone.utc) - timedelta(minutes=args.older_than_minutes)

    spark = create_lake_spark_session("geopulse-lake-maintenance")
    try:
        existing = {
            row.tableName
            for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{lake_namespace()}").collect()
        }
        print(
            f"Expiring snapshots older than {older_than:%Y-%m-%d %H:%M:%S} UTC, "
            f"keeping at least the newest {args.retain_last}"
        )
        for name in TABLES:
            if name not in existing:
                print(f"{name}: no table yet, skipped")
                continue
            table = f"{CATALOG}.{lake_namespace()}.{name}"
            before = snapshot_count(spark, table)
            result = expire_snapshots(
                spark, table, older_than=older_than, retain_last=args.retain_last
            )
            after = snapshot_count(spark, table)
            deleted_files = sum(
                value for key, value in result.items() if key.startswith("deleted_")
            )
            print(
                f"{name}: snapshots {before} -> {after}, "
                f"files deleted {deleted_files} ({result})"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

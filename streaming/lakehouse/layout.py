"""The experiment table and the tuning steps applied to it, one change at a time.

The table starts naive: unpartitioned, in arrival order, in many small files (one per
Kafka partition per few minutes of arrivals, roughly what an archiver committing every
minute leaves behind). Each tuning step then changes one thing and rewrites the data
with Iceberg's rewrite_data_files, so the effect of that one change can be measured:

  compact     bin-pack the small files into large ones (same layout otherwise)
  day         partition by day(recorded_at): every query filters or groups by time
  bucket      add bucket(16, vehicle_id): one-vehicle lookups read 1/16 of a day.
              Identity partitions on vehicle_id would make 10,000 tiny partitions a day
  sort        sort each partition's data by h3_cell, then recorded_at: per-cell
              queries can skip files and row groups by their min/max statistics
  file_size   a smaller target file size (64 MB instead of 512 MB): more, smaller
              sorted files, so a per-cell query can skip more of each day

Every step ends with an Iceberg tag (step_<n>_<name>) on the snapshot it produced, so
any step's table can be queried again later.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, functions as F

from streaming.lake_archive import METADATA_PROPERTIES, ensure_namespace
from streaming.lake_session import CATALOG, lake_table
from streaming.lakehouse.generator import ScaleSpec, raw_pings

EXPERIMENT_TABLE = "pings_scale"
BUCKETS = 16
LARGE_FILE = 512 * 1024 * 1024
SMALL_FILE = 64 * 1024 * 1024


def experiment_table() -> str:
    return lake_table(EXPERIMENT_TABLE)


def _table_name(table: str) -> str:
    """The name Iceberg's procedures take: catalog included, so it is not mistaken
    for a catalog name and retried (which works, but logs an error first)."""
    return table if table.startswith(f"{CATALOG}.") else f"{CATALOG}.{table}"


@dataclass(frozen=True)
class Step:
    number: int
    name: str
    change: str


STEPS = (
    Step(0, "baseline", "unpartitioned, arrival order, many small files"),
    Step(1, "compact", "bin-pack into 512 MB files"),
    Step(2, "day", "partition by day(recorded_at)"),
    Step(3, "bucket", f"also partition by bucket({BUCKETS}, vehicle_id)"),
    Step(4, "sort", "sort by h3_cell, recorded_at"),
    Step(5, "file_size", "target file size 64 MB"),
)


def create_naive_table(spark: SparkSession, table: str) -> None:
    ensure_namespace(spark)
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"""
        CREATE TABLE {table} (
            source_topic STRING, source_partition INT, source_offset BIGINT,
            kafka_timestamp TIMESTAMP, message_key BINARY, raw_payload BINARY,
            vehicle_id STRING, sequence_number BIGINT, latitude DOUBLE, longitude DOUBLE,
            speed_kmh DOUBLE, recorded_at TIMESTAMP, event_day DATE, h3_cell STRING
        )
        USING iceberg
        TBLPROPERTIES (
            'format-version' = '2',
            'write.distribution-mode' = 'none',
            'write.target-file-size-bytes' = '{LARGE_FILE}',
            {METADATA_PROPERTIES}
        )
        """
    )


def write_baseline(spark: SparkSession, spec: ScaleSpec, table: str, files: int) -> None:
    """Writes the generated rows in arrival order as about `files` small files."""
    rows: DataFrame = raw_pings(spark, spec)
    (
        rows.repartitionByRange(files, "source_partition", "kafka_timestamp")
        .sortWithinPartitions("source_partition", "kafka_timestamp")
        .writeTo(table)
        .append()
    )


def _rewrite(spark: SparkSession, table: str, *, strategy: str = "binpack", target: int = LARGE_FILE) -> dict:
    sort = ", sort_order => 'h3_cell ASC NULLS LAST, recorded_at ASC NULLS LAST'" if strategy == "sort" else ""
    row = spark.sql(
        f"CALL {CATALOG}.system.rewrite_data_files("
        f"table => '{_table_name(table)}', strategy => '{strategy}'{sort}, "
        "options => map("
        "'rewrite-all', 'true', "
        f"'target-file-size-bytes', '{target}', "
        "'max-concurrent-file-group-rewrites', '8', "
        # Commit in batches, so an interrupted rewrite keeps the work already done.
        "'partial-progress.enabled', 'true', 'partial-progress.max-commits', '10'))"
    ).first()
    return row.asDict()


def apply_step(spark: SparkSession, table: str, step: Step) -> dict:
    """Applies one tuning step; returns what rewrite_data_files reported."""
    if step.name == "compact":
        result = _rewrite(spark, table)
    elif step.name == "day":
        spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD days(recorded_at) AS recorded_day")
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")
        result = _rewrite(spark, table)
    elif step.name == "bucket":
        spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD bucket({BUCKETS}, vehicle_id) AS vehicle_bucket")
        result = _rewrite(spark, table)
    elif step.name == "sort":
        spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY h3_cell, recorded_at")
        result = _rewrite(spark, table, strategy="sort")
    elif step.name == "file_size":
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.target-file-size-bytes' = '{SMALL_FILE}')")
        result = _rewrite(spark, table, strategy="sort", target=SMALL_FILE)
    else:
        raise ValueError(f"not a tuning step: {step.name}")
    tag(spark, table, step)
    return result


def tag(spark: SparkSession, table: str, step: Step) -> None:
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG step_{step.number}_{step.name}")


def table_stats(spark: SparkSession, table: str) -> dict:
    """Files, bytes and partitions of the current snapshot."""
    files = spark.sql(f"SELECT file_size_in_bytes, record_count FROM {table}.files")
    stats = files.agg(
        F.count("*").alias("files"),
        F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("bytes"),
        F.coalesce(F.sum("record_count"), F.lit(0)).alias("rows"),
        F.coalesce(F.min("file_size_in_bytes"), F.lit(0)).alias("smallest_file"),
        F.coalesce(F.max("file_size_in_bytes"), F.lit(0)).alias("largest_file"),
    ).first().asDict()
    stats["partitions"] = spark.sql(f"SELECT count(*) AS n FROM {table}.partitions").first().n
    stats["snapshot_id"] = spark.sql(
        f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first().snapshot_id
    return stats

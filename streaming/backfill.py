import argparse
from datetime import date, datetime, time, timedelta, timezone
import re

from pyspark.sql import DataFrame, SparkSession, functions as F

from streaming.lake_archive import ensure_raw_pings_table, raw_pings_table
from streaming.lake_session import create_lake_spark_session


MAX_BACKFILL_RECORDS = 100_000
MAX_BACKFILL_DAYS = 30
MAX_BACKFILL_VEHICLES = 10_000
BACKFILL_SOURCE_VIEW = "lake_backfill_source"
# Backfilled rows are told apart from archived Kafka messages by their source_topic,
# "backfill-<run id>" (no Kafka topic has that name). The MERGE below matches on
# (source_topic, source_partition, source_offset), so running the same run ID again
# updates its rows instead of adding them twice.
BACKFILL_TOPIC_PREFIX = "backfill-"
BACKFILL_COLUMNS = (
    "source_topic",
    "source_partition",
    "source_offset",
    "kafka_timestamp",
    "message_key",
    "raw_payload",
    "vehicle_id",
    "sequence_number",
    "latitude",
    "longitude",
    "speed_kmh",
    "recorded_at",
    "event_day",
)


def _validate_backfill(
    *,
    record_count: int,
    day_count: int,
    vehicle_count: int,
    run_id: str,
    end_date: date,
) -> None:
    if not 1 <= record_count <= MAX_BACKFILL_RECORDS:
        raise ValueError(f"record_count must be between 1 and {MAX_BACKFILL_RECORDS}")
    if not 1 <= day_count <= MAX_BACKFILL_DAYS:
        raise ValueError(f"day_count must be between 1 and {MAX_BACKFILL_DAYS}")
    if not 1 <= vehicle_count <= MAX_BACKFILL_VEHICLES:
        raise ValueError(f"vehicle_count must be between 1 and {MAX_BACKFILL_VEHICLES}")
    if end_date >= datetime.now(timezone.utc).date():
        raise ValueError("end_date must be earlier than today in UTC")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,47}", run_id):
        raise ValueError("run_id must be 1-48 lowercase letters, digits, '.', '_' or '-'")


def generate_backfill_events(
    spark: SparkSession,
    *,
    record_count: int,
    day_count: int,
    vehicle_count: int,
    run_id: str,
    end_date: date,
) -> DataFrame:
    _validate_backfill(
        record_count=record_count,
        day_count=day_count,
        vehicle_count=vehicle_count,
        run_id=run_id,
        end_date=end_date,
    )
    start_date = end_date - timedelta(days=day_count - 1)
    start_epoch = int(
        datetime.combine(start_date, time.min, tzinfo=timezone.utc).timestamp()
    )
    ids = F.col("id")
    vehicle_id = F.format_string(
        "vehicle-%05d",
        F.pmod(ids, F.lit(vehicle_count)) + F.lit(1),
    )
    sequence_number = (F.floor(ids / F.lit(vehicle_count)) + F.lit(1)).cast("long")
    recorded_at_seconds = (
        F.lit(start_epoch)
        + F.pmod(ids * F.lit(7919), F.lit(day_count)) * F.lit(86400)
        + F.when(F.pmod(ids, F.lit(2)) == 0, F.lit(8))
        .otherwise(F.lit(18))
        * F.lit(3600)
        + F.pmod(ids * F.lit(37), F.lit(3600))
    )

    events = (
        spark.range(record_count)
        .withColumn("vehicle_id", vehicle_id)
        .withColumn("sequence_number", sequence_number)
        .withColumn(
            "latitude",
            F.lit(40.55)
            + F.pmod(ids * F.lit(7919), F.lit(100_000)) / F.lit(100_000.0) * F.lit(0.3),
        )
        .withColumn(
            "longitude",
            F.lit(-74.1)
            + F.pmod(ids * F.lit(1543), F.lit(100_000))
            / F.lit(100_000.0)
            * F.lit(0.4),
        )
        .withColumn(
            "speed_kmh",
            F.lit(20.0) + F.pmod(ids * F.lit(53), F.lit(8000)) / F.lit(100.0),
        )
        .withColumn(
            "recorded_at",
            F.to_timestamp(F.from_unixtime(recorded_at_seconds)),
        )
        .withColumn(
            "raw_payload",
            F.encode(
                F.to_json(
                    F.struct(
                        "vehicle_id",
                        "sequence_number",
                        "latitude",
                        "longitude",
                        "speed_kmh",
                        "recorded_at",
                    )
                ),
                "UTF-8",
            ),
        )
        .withColumn("source_topic", F.lit(f"{BACKFILL_TOPIC_PREFIX}{run_id}"))
        .withColumn("source_partition", F.lit(0).cast("int"))
        .withColumn("source_offset", ids.cast("long"))
        .withColumn("kafka_timestamp", F.col("recorded_at"))
        .withColumn("message_key", F.encode("vehicle_id", "UTF-8"))
        .withColumn("event_day", F.to_date("recorded_at"))
        .select(*BACKFILL_COLUMNS)
    )
    return events


def merge_backfill_events(spark: SparkSession, events: DataFrame) -> None:
    events.createOrReplaceTempView(BACKFILL_SOURCE_VIEW)
    try:
        columns = ", ".join(BACKFILL_COLUMNS)
        source_values = ", ".join(f"source.{column}" for column in BACKFILL_COLUMNS)
        update_columns = (
            column
            for column in BACKFILL_COLUMNS
            if column not in {"source_topic", "source_partition", "source_offset"}
        )
        updates = ", ".join(
            f"target.{column} = source.{column}" for column in update_columns
        )
        spark.sql(
            f"""
            MERGE INTO {raw_pings_table()} AS target
            USING {BACKFILL_SOURCE_VIEW} AS source
            ON target.source_topic = source.source_topic
                AND target.source_partition = source.source_partition
                AND target.source_offset = source.source_offset
            WHEN MATCHED THEN UPDATE SET {updates}
            WHEN NOT MATCHED THEN INSERT ({columns})
            VALUES ({source_values})
            """
        )
    finally:
        spark.catalog.dropTempView(BACKFILL_SOURCE_VIEW)


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate a bounded lake backfill.")
    parser.add_argument("--records", type=int, default=10_000)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--vehicles", type=int, default=100)
    parser.add_argument("--end-date", type=date.fromisoformat)
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


def main() -> None:
    args = _arguments()
    end_date = args.end_date or (datetime.now(timezone.utc).date() - timedelta(days=1))
    run_id = args.run_id or "local-v1"
    _validate_backfill(
        record_count=args.records,
        day_count=args.days,
        vehicle_count=args.vehicles,
        run_id=run_id,
        end_date=end_date,
    )

    spark = create_lake_spark_session("geopulse-bounded-backfill")
    try:
        ensure_raw_pings_table(spark)
        events = generate_backfill_events(
            spark,
            record_count=args.records,
            day_count=args.days,
            vehicle_count=args.vehicles,
            run_id=run_id,
            end_date=end_date,
        )
        merge_backfill_events(spark, events)
    finally:
        spark.stop()
    print(
        f"Backfill merged: records={args.records} days={args.days} "
        f"vehicles={args.vehicles} run_id={run_id} end_date={end_date}"
    )


if __name__ == "__main__":
    main()

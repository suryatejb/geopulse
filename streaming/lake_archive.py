from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.streaming import StreamingQuery

from streaming.lake_session import CATALOG, lake_namespace, lake_table


RAW_PINGS = "raw_pings"
# How often the archiver commits to the lake. Every commit is one Iceberg snapshot and
# at least one new data file per Kafka partition, so committing on every micro-batch (a
# few seconds apart) would create thousands of tiny files and snapshots an hour. One
# minute keeps the lake at most about a minute behind Kafka.
DEFAULT_ARCHIVE_TRIGGER = "1 minute"
# Iceberg writes a new table-metadata file on every commit and, by default, keeps all
# of them. Keep the newest 100 (more than an hour and a half of one-minute commits)
# and delete older ones as part of each commit.
METADATA_PROPERTIES = (
    "'write.metadata.delete-after-commit.enabled' = 'true', "
    "'write.metadata.previous-versions-max' = '100'"
)


def raw_pings_table() -> str:
    return lake_table(RAW_PINGS)


def ensure_namespace(spark: SparkSession) -> None:
    # With Glue, the database is created by Terraform and this only checks that it
    # exists (glue:GetDatabase); the lake jobs are not allowed to create databases.
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{lake_namespace()}")

PING_JSON_SCHEMA = StructType(
    [
        StructField("vehicle_id", StringType(), True),
        StructField("sequence_number", LongType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("speed_kmh", DoubleType(), True),
        StructField("recorded_at", TimestampType(), True),
    ]
)


def parse_kafka_events(records: DataFrame) -> DataFrame:
    parsed = records.select(
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").alias("message_key"),
        F.col("value").alias("raw_payload"),
        F.from_json(
            F.col("value").cast("string"),
            PING_JSON_SCHEMA,
        ).alias("ping"),
    )
    return (
        parsed.select(
            "source_topic",
            "source_partition",
            "source_offset",
            "kafka_timestamp",
            "message_key",
            "raw_payload",
            "ping.vehicle_id",
            "ping.sequence_number",
            "ping.latitude",
            "ping.longitude",
            "ping.speed_kmh",
            "ping.recorded_at",
        )
        .withColumn(
            "event_day",
            F.coalesce(F.to_date("recorded_at"), F.to_date("kafka_timestamp")),
        )
    )


def read_kafka_events(
    spark: SparkSession, *, bootstrap_servers: str, topic: str
) -> DataFrame:
    if not bootstrap_servers:
        raise ValueError("bootstrap_servers is required")
    if not topic:
        raise ValueError("topic is required")
    records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    return parse_kafka_events(records)


def ensure_raw_pings_table(spark: SparkSession) -> None:
    ensure_namespace(spark)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {raw_pings_table()} (
            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            message_key BINARY,
            raw_payload BINARY,
            vehicle_id STRING,
            sequence_number BIGINT,
            latitude DOUBLE,
            longitude DOUBLE,
            speed_kmh DOUBLE,
            recorded_at TIMESTAMP,
            event_day DATE
        )
        USING iceberg
        PARTITIONED BY (event_day)
        TBLPROPERTIES ('format-version' = '2', {METADATA_PROPERTIES})
        """
    )


def write_raw_pings(
    events: DataFrame,
    *,
    checkpoint_location: str,
    trigger_interval: str = DEFAULT_ARCHIVE_TRIGGER,
) -> StreamingQuery:
    if not checkpoint_location:
        raise ValueError("checkpoint_location is required")
    if not trigger_interval:
        raise ValueError("trigger_interval is required")
    return (
        events.writeStream.format("iceberg")
        .outputMode("append")
        .trigger(processingTime=trigger_interval)
        .option("checkpointLocation", checkpoint_location)
        .option("fanout-enabled", "true")
        .toTable(raw_pings_table())
    )

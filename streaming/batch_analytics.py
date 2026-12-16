from datetime import date

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from app.geo import location_cell


def _validate_period(start_date: date, end_date: date) -> None:
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")


def _valid_pings(events: DataFrame) -> DataFrame:
    return events.where(
        F.col("vehicle_id").isNotNull()
        & (F.length(F.col("vehicle_id")) > 0)
        & F.col("sequence_number").between(1, 2**63 - 1)
        & F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
        & F.col("speed_kmh").between(0, 300)
        & F.col("recorded_at").isNotNull()
    )


def _within_period(events: DataFrame, start_date: date, end_date: date) -> DataFrame:
    _validate_period(start_date, end_date)
    return _valid_pings(events).where(
        F.to_date("recorded_at").between(
            F.lit(start_date.isoformat()).cast("date"),
            F.lit(end_date.isoformat()).cast("date"),
        )
    )


def _with_h3_cell(events: DataFrame) -> DataFrame:
    cell = F.udf(location_cell, StringType())
    return events.withColumn("h3_cell", cell("latitude", "longitude"))


def busiest_cells(
    events: DataFrame, *, start_date: date, end_date: date, limit: int = 10
) -> DataFrame:
    if limit < 1:
        raise ValueError("limit must be at least 1")
    return (
        _with_h3_cell(_within_period(events, start_date, end_date))
        .groupBy("h3_cell")
        .agg(F.count("*").alias("ping_count"))
        .orderBy(F.desc("ping_count"), F.asc("h3_cell"))
        .limit(limit)
    )


def hourly_traffic_heatmap(
    events: DataFrame, *, start_date: date, end_date: date
) -> DataFrame:
    return (
        _with_h3_cell(_within_period(events, start_date, end_date))
        .withColumn("event_hour_utc", F.hour("recorded_at"))
        .groupBy("h3_cell", "event_hour_utc")
        .agg(
            F.count("*").alias("ping_count"),
            F.avg("speed_kmh").alias("average_speed_kmh"),
        )
        .orderBy("h3_cell", "event_hour_utc")
    )


# A ping counts as late when it reached Kafka more than this long after it was
# recorded. The live job's watermark trails the newest ping it has seen by 1 minute
# (streaming/aggregation.py) and drops anything older, so a ping this late cannot reach
# the live statistics. Pings between ON_TIME_LIMIT_SECONDS and this are too close to
# the watermark to say which side they fell on; they are counted separately.
LATE_AFTER_SECONDS = 90
ON_TIME_LIMIT_SECONDS = 45


def _with_arrival_delay(events: DataFrame) -> DataFrame:
    return events.withColumn(
        "arrival_delay_seconds",
        F.unix_micros("kafka_timestamp") / F.lit(1_000_000.0)
        - F.unix_micros("recorded_at") / F.lit(1_000_000.0),
    )


def _latest_per_vehicle(events: DataFrame) -> DataFrame:
    """Each vehicle's latest ping per H3 cell and UTC minute: the live job's rule."""
    latest = F.struct("recorded_at", "sequence_number", "speed_kmh")
    return events.groupBy("minute_start", "h3_cell", "vehicle_id").agg(
        F.max_by(latest, latest).alias("latest")
    )


def cell_minute_stats(
    events: DataFrame, *, start_date: date, end_date: date
) -> DataFrame:
    """Vehicles and average speed per H3 cell and UTC minute, from every archived ping.

    The same rule as the live statistics (streaming/aggregation.py): per cell and
    minute, each vehicle's latest ping (by recorded_at, then sequence number, then
    speed); vehicles = number of vehicles, average = mean of their latest speeds. The
    batch has no watermark, so late pings count here; the live job drops them.

    Also computed, to explain every difference from the live numbers:
      late_pings / borderline_pings  how many pings arrived late (or near the line);
      on_time_vehicle_count, on_time_average_speed_kmh  the same rule over on-time
        pings only, which is what the live job should show.
    """
    pings = (
        _with_arrival_delay(_with_h3_cell(_within_period(events, start_date, end_date)))
        .withColumn("minute_start", F.date_trunc("minute", "recorded_at"))
    )
    on_time = pings.where(F.col("arrival_delay_seconds") <= ON_TIME_LIMIT_SECONDS)

    def summarise(latest: DataFrame, prefix: str) -> DataFrame:
        return latest.groupBy("minute_start", "h3_cell").agg(
            F.count("*").alias(f"{prefix}vehicle_count"),
            F.avg("latest.speed_kmh").alias(f"{prefix}average_speed_kmh"),
        )

    every_ping = summarise(_latest_per_vehicle(pings), "")
    on_time_only = summarise(_latest_per_vehicle(on_time), "on_time_")
    counts = pings.groupBy("minute_start", "h3_cell").agg(
        F.count("*").alias("ping_count"),
        F.sum(
            F.when(F.col("arrival_delay_seconds") > LATE_AFTER_SECONDS, 1).otherwise(0)
        ).alias("late_pings"),
        F.sum(
            F.when(
                (F.col("arrival_delay_seconds") > ON_TIME_LIMIT_SECONDS)
                & (F.col("arrival_delay_seconds") <= LATE_AFTER_SECONDS),
                1,
            ).otherwise(0)
        ).alias("borderline_pings"),
    )
    return (
        every_ping.join(counts, ["minute_start", "h3_cell"])
        .join(on_time_only, ["minute_start", "h3_cell"], "left")
        .withColumn(
            "on_time_vehicle_count",
            F.coalesce("on_time_vehicle_count", F.lit(0)).cast("long"),
        )
        .withColumn("event_day", F.to_date("minute_start"))
        .select(
            "event_day",
            "minute_start",
            "h3_cell",
            "vehicle_count",
            "average_speed_kmh",
            "ping_count",
            "late_pings",
            "borderline_pings",
            "on_time_vehicle_count",
            "on_time_average_speed_kmh",
        )
    )

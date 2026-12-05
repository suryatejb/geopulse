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

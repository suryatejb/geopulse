"""The at-scale generator (streaming/lakehouse/generator.py), checked on a small spec."""

import json
import os
import sys
from collections.abc import Iterator
from datetime import date

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from app.ping_parser import parse_ping
from streaming.lakehouse.generator import COLUMNS, KAFKA_PARTITIONS, ScaleSpec, raw_pings, trips

SPEC = ScaleSpec(
    vehicles=12,
    days=2,
    start_date=date(2026, 3, 2),
    ping_interval_seconds=20,
    # Larger shares than the real run, so a small sample has some of each.
    late_share=0.05,
    borderline_share=0.03,
    duplicate_share=0.05,
    invalid_share=0.01,
)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .appName("geopulse-lakehouse-generator-test")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def rows(spark: SparkSession):
    df = raw_pings(spark, SPEC).cache()
    yield df
    df.unpersist()


def test_columns_are_raw_pings_plus_h3_cell(rows) -> None:
    assert tuple(rows.columns) == COLUMNS
    types = dict(rows.dtypes)
    assert types["source_offset"] == "bigint" and types["recorded_at"] == "timestamp"
    assert types["raw_payload"] == "binary" and types["event_day"] == "date"


def test_same_spec_same_rows_whatever_the_partitioning(spark: SparkSession, rows) -> None:
    spark.conf.set("spark.sql.shuffle.partitions", "7")
    try:
        again = raw_pings(spark, SPEC)
        assert rows.exceptAll(again).count() == 0
        assert again.exceptAll(rows).count() == 0
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", "4")


def test_planted_shares(rows) -> None:
    total = rows.count()
    distinct = rows.select("vehicle_id", "sequence_number").distinct().count()
    duplicates = total - distinct
    delay = F.unix_micros("kafka_timestamp") / 1e6 - F.unix_micros("recorded_at") / 1e6
    first = rows.withColumn(
        "copy", F.row_number().over(Window.partitionBy("vehicle_id", "sequence_number").orderBy("kafka_timestamp"))
    ).where("copy = 1")
    late = first.where(delay > 90).count()
    borderline = first.where((delay > 45) & (delay <= 90)).count()
    invalid = first.where(F.col("speed_kmh") > 300).count()
    assert 0.03 < duplicates / distinct < 0.07
    assert 0.03 < late / distinct < 0.07
    assert 0.015 < borderline / distinct < 0.045
    assert 0 < invalid / distinct < 0.02
    # Retries arrive 1 to 30 s after the original.
    gaps = rows.groupBy("vehicle_id", "sequence_number").agg(
        (F.max(F.unix_micros("kafka_timestamp")) - F.min(F.unix_micros("kafka_timestamp"))).alias("gap"),
        F.count("*").alias("n"),
    ).where("n > 1")
    assert gaps.where((F.col("gap") < 1_000_000) | (F.col("gap") > 30_000_000)).count() == 0
    assert gaps.where("n > 2").count() == 0


def test_kafka_offsets_are_contiguous_and_in_arrival_order(rows) -> None:
    per_partition = rows.groupBy("source_partition").agg(
        F.min("source_offset").alias("lo"), F.max("source_offset").alias("hi"),
        F.count("*").alias("n"), F.countDistinct("source_offset").alias("d"),
    ).collect()
    assert len(per_partition) == KAFKA_PARTITIONS
    for p in per_partition:
        assert (p.lo, p.hi, p.d) == (0, p.n - 1, p.n)
    by_offset = Window.partitionBy("source_partition").orderBy("source_offset")
    inversions = rows.withColumn("previous", F.lag("kafka_timestamp").over(by_offset)).where(
        F.col("kafka_timestamp") < F.col("previous"))
    assert inversions.count() == 0
    # A vehicle's messages share a key, so a partition.
    assert rows.groupBy("vehicle_id").agg(F.countDistinct("source_partition").alias("p")).where("p > 1").count() == 0


def test_payload_is_the_api_message(rows) -> None:
    for row in rows.limit(300).collect():
        message = json.loads(row.raw_payload)
        assert message["h3_cell"] == row.h3_cell
        if row.speed_kmh > 300:
            with pytest.raises(ValueError):
                parse_ping(row.raw_payload)
            continue
        ping = parse_ping(row.raw_payload)
        assert (ping.vehicle_id, ping.sequence_number) == (row.vehicle_id, row.sequence_number)
        assert (ping.latitude, ping.longitude, ping.speed_kmh) == (row.latitude, row.longitude, row.speed_kmh)
        assert ping.recorded_at.timestamp() == pytest.approx(row.recorded_at.timestamp(), abs=1e-3)
        assert row.message_key == row.vehicle_id.encode()


def test_trips_are_separated_by_more_than_five_minutes(spark: SparkSession, rows) -> None:
    """The upgrade 2 trip rule (a gap over 5 minutes) finds exactly the trips driven."""
    by_vehicle = Window.partitionBy("vehicle_id").orderBy("recorded_at", "sequence_number")
    pings = rows.select("vehicle_id", "sequence_number", "recorded_at").distinct()
    starts = pings.withColumn("previous", F.lag("recorded_at").over(by_vehicle)).where(
        F.col("previous").isNull()
        | (F.unix_seconds("recorded_at") - F.unix_seconds("previous") > 300)
    ).count()
    assert starts == trips(spark, SPEC).count()


def test_positions_and_days(rows) -> None:
    bounds = rows.agg(
        F.min("latitude"), F.max("latitude"), F.min("longitude"), F.max("longitude"),
        F.min("event_day"), F.max("event_day"),
    ).first()
    assert 40.69 < bounds[0] and bounds[1] < 40.81 and -74.03 < bounds[2] and bounds[3] < -73.89
    assert (bounds[4], bounds[5]) == (date(2026, 3, 2), date(2026, 3, 3))


def test_spec_rejects_bad_settings() -> None:
    with pytest.raises(ValueError):
        ScaleSpec(vehicles=0, days=1, start_date=date(2026, 1, 1))
    with pytest.raises(ValueError):
        ScaleSpec(vehicles=1, days=1, start_date=date(2026, 1, 1), ping_interval_seconds=0)

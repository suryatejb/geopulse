from collections.abc import Iterator
from datetime import date, datetime, timezone
import json
import os
import sys
from unittest.mock import Mock

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.batch_analytics import busiest_cells, hourly_traffic_heatmap
from streaming.batch_main import build_batch_reports
from streaming.backfill import generate_backfill_events, merge_backfill_events
from streaming.lake_archive import parse_kafka_events


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[1]")
        .appName("geopulse-lake-archive-test")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_archive_parser_keeps_raw_and_invalid_kafka_events(spark: SparkSession) -> None:
    valid_payload = json.dumps(
        {
            "vehicle_id": "vehicle-1",
            "sequence_number": 12,
            "latitude": 40.7128,
            "longitude": -74.006,
            "speed_kmh": 20.5,
            "recorded_at": "2026-12-01T10:00:00Z",
        }
    ).encode()
    invalid_payload = b"\xffnot-json"
    records = spark.createDataFrame(
        [
            ("pings", 2, 17, datetime(2026, 12, 1, 10, 0), b"vehicle-1", valid_payload),
            ("pings", 0, 3, datetime(2026, 12, 2, 11, 0), b"unknown", invalid_payload),
            ("pings", 0, 4, datetime(2026, 12, 2, 11, 1), None, None),
        ],
        "topic string, partition int, offset long, timestamp timestamp, "
        "key binary, value binary",
    )

    archived = parse_kafka_events(records).orderBy(
        "source_partition", "source_offset"
    ).collect()

    assert len(archived) == 3
    assert bytes(archived[0].raw_payload) == invalid_payload
    assert archived[0].vehicle_id is None
    assert archived[0].event_day.isoformat() == "2026-12-02"
    assert archived[1].raw_payload is None
    assert archived[1].event_day.isoformat() == "2026-12-02"
    assert bytes(archived[2].raw_payload) == valid_payload
    assert archived[2].vehicle_id == "vehicle-1"
    assert archived[2].sequence_number == 12
    assert archived[2].event_day.isoformat() == "2026-12-01"


@pytest.mark.parametrize(
    ("bootstrap_servers", "topic", "message"),
    [
        ("", "pings", "bootstrap_servers is required"),
        ("kafka:9092", "", "topic is required"),
    ],
)
def test_read_kafka_events_requires_source_configuration(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    message: str,
) -> None:
    from streaming.lake_archive import read_kafka_events

    with pytest.raises(ValueError, match=message):
        read_kafka_events(
            spark,
            bootstrap_servers=bootstrap_servers,
            topic=topic,
        )


def test_batch_analytics_bounds_period_and_excludes_invalid_pings(
    spark: SparkSession,
) -> None:
    events = spark.createDataFrame(
        [
            (
                "a", 1, 40.7128, -74.006, 20.0,
                datetime(2026, 1, 1, 8, 15, tzinfo=timezone.utc),
            ),
            (
                "b", 1, 40.7128, -74.006, 40.0,
                datetime(2026, 1, 1, 18, 30, tzinfo=timezone.utc),
            ),
            (
                "c", 1, 40.7580, -73.9855, 60.0,
                datetime(2026, 1, 1, 8, 45, tzinfo=timezone.utc),
            ),
            (
                "d", 1, 40.7128, -74.006, 80.0,
                datetime(2026, 1, 2, 8, 0, tzinfo=timezone.utc),
            ),
            (
                "invalid", 1, 91.0, 0.0, 10.0,
                datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc),
            ),
        ],
        "vehicle_id string, sequence_number long, latitude double, "
        "longitude double, speed_kmh double, recorded_at timestamp",
    )

    busiest = busiest_cells(
        events,
        start_date=date(2026, 1, 1),
        end_date=date(2026, 1, 1),
        limit=2,
    ).collect()
    heatmap = hourly_traffic_heatmap(
        events,
        start_date=date(2026, 1, 1),
        end_date=date(2026, 1, 1),
    ).collect()

    assert [(row.h3_cell, row.ping_count) for row in busiest] == [
        ("882a107289fffff", 2),
        ("882a100d67fffff", 1),
    ]
    downtown_hours = [
        (row.event_hour_utc, row.ping_count, row.average_speed_kmh)
        for row in heatmap
        if row.h3_cell == "882a107289fffff"
    ]
    assert downtown_hours == [(8, 1, 20.0), (18, 1, 40.0)]


def test_batch_analytics_rejects_invalid_period_and_limit(
    spark: SparkSession,
) -> None:
    empty = spark.createDataFrame(
        [],
        "vehicle_id string, sequence_number long, latitude double, "
        "longitude double, speed_kmh double, recorded_at timestamp",
    )
    day = date(2026, 1, 1)

    with pytest.raises(ValueError, match="start_date"):
        busiest_cells(empty, start_date=day, end_date=date(2025, 12, 31))
    with pytest.raises(ValueError, match="limit"):
        busiest_cells(empty, start_date=day, end_date=day, limit=0)


def test_batch_report_combines_top_cells_and_hourly_heatmap(
    spark: SparkSession,
) -> None:
    events = spark.createDataFrame(
        [
            (
                "a", 1, 40.7128, -74.006, 20.0,
                datetime(2026, 1, 1, 8, 15, tzinfo=timezone.utc),
            ),
            (
                "b", 1, 40.7128, -74.006, 40.0,
                datetime(2026, 1, 1, 18, 30, tzinfo=timezone.utc),
            ),
        ],
        "vehicle_id string, sequence_number long, latitude double, "
        "longitude double, speed_kmh double, recorded_at timestamp",
    )
    reports = build_batch_reports(
        events,
        start_date=date(2026, 1, 1),
        end_date=date(2026, 1, 1),
        busiest_limit=1,
    ).collect()

    busiest = [row for row in reports if row.analysis_type == "busiest_cells"]
    heatmap = [row for row in reports if row.analysis_type == "hourly_traffic_heatmap"]
    assert len(busiest) == 1
    assert busiest[0].ping_count == 2
    assert busiest[0].average_speed_kmh is None
    assert {(row.event_hour_utc, row.ping_count) for row in heatmap} == {
        (8, 1),
        (18, 1),
    }


def test_backfill_generates_bounded_repeatable_utc_events(spark: SparkSession) -> None:
    arguments = {
        "record_count": 20,
        "day_count": 7,
        "vehicle_count": 5,
        "run_id": "test-run",
        "end_date": date(2026, 1, 7),
    }

    first = generate_backfill_events(spark, **arguments).orderBy("source_offset").collect()
    second = generate_backfill_events(spark, **arguments).orderBy("source_offset").collect()

    assert first == second
    assert len(first) == 20
    assert {row.source_topic for row in first} == {"phase7-backfill-test-run"}
    assert {row.event_day.isoformat() for row in first} <= {
        "2026-01-01",
        "2026-01-02",
        "2026-01-03",
        "2026-01-04",
        "2026-01-05",
        "2026-01-06",
        "2026-01-07",
    }
    hours = {
        row.event_hour_utc
        for row in generate_backfill_events(spark, **arguments)
        .select(F.hour("recorded_at").alias("event_hour_utc"))
        .distinct()
        .collect()
    }
    assert hours == {8, 18}
    payload = json.loads(bytes(first[0].raw_payload))
    assert payload["vehicle_id"] == first[0].vehicle_id
    assert payload["sequence_number"] == first[0].sequence_number


def test_backfill_merge_updates_existing_source_offsets() -> None:
    spark = Mock()
    events = Mock()

    merge_backfill_events(spark, events)

    statement = " ".join(spark.sql.call_args.args[0].split())
    assert (
        "ON target.source_topic = source.source_topic "
        "AND target.source_partition = source.source_partition "
        "AND target.source_offset = source.source_offset"
    ) in statement
    assert "AND target.event_day" not in statement
    assert "WHEN MATCHED THEN UPDATE SET" in statement
    assert "target.event_day = source.event_day" in statement
    spark.catalog.dropTempView.assert_called_once_with("phase7_backfill_source")


@pytest.mark.parametrize("record_count", [0, 100_001])
def test_backfill_rejects_unbounded_record_counts(
    spark: SparkSession, record_count: int
) -> None:
    with pytest.raises(ValueError, match="record_count"):
        generate_backfill_events(
            spark,
            record_count=record_count,
            day_count=7,
            vehicle_count=100,
            run_id="test-run",
            end_date=date(2026, 1, 7),
        )

from collections.abc import Iterator
from datetime import datetime
import json
import os
import sys

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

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

import os

from streaming.lake_archive import (
    ensure_raw_pings_table,
    read_kafka_events,
    write_raw_pings,
)
from streaming.lake_session import create_lake_spark_session


def main() -> None:
    checkpoint_location = os.getenv("SPARK_CHECKPOINT_LOCATION")
    if not checkpoint_location:
        raise RuntimeError("SPARK_CHECKPOINT_LOCATION is required for the Phase 7 archiver.")
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "geopulse-kafka-bootstrap.kafka.svc:9092",
    )
    topic = os.getenv("KAFKA_TOPIC", "pings")
    spark = create_lake_spark_session("geopulse-raw-ping-archiver")
    try:
        ensure_raw_pings_table(spark)
        events = read_kafka_events(
            spark,
            bootstrap_servers=bootstrap_servers,
            topic=topic,
        )
        query = write_raw_pings(events, checkpoint_location=checkpoint_location)
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

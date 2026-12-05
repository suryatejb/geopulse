import os

from pyspark.sql import SparkSession

from streaming.lake_archive import (
    ensure_raw_pings_table,
    read_kafka_events,
    write_raw_pings,
)


def _required_environment(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} is required for the Phase 7 archiver.")
    return value


def main() -> None:
    minio_endpoint = _required_environment("MINIO_ENDPOINT")
    _required_environment("AWS_ACCESS_KEY_ID")
    _required_environment("AWS_SECRET_ACCESS_KEY")
    checkpoint_location = _required_environment("SPARK_CHECKPOINT_LOCATION")
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "geopulse-kafka-bootstrap.kafka.svc:9092",
    )
    topic = os.getenv("KAFKA_TOPIC", "pings")
    warehouse = os.getenv("ICEBERG_WAREHOUSE", "s3://geopulse/warehouse")

    spark = (
        SparkSession.builder.appName("geopulse-raw-ping-archiver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SHUFFLE_PARTITIONS", "2"),
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.geopulse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.geopulse.type", "hadoop")
        .config("spark.sql.catalog.geopulse.warehouse", warehouse)
        .config(
            "spark.sql.catalog.geopulse.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.geopulse.s3.endpoint", minio_endpoint)
        .config("spark.sql.catalog.geopulse.s3.path-style-access", "true")
        .getOrCreate()
    )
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

import os

from pyspark.sql import SparkSession


def _required_environment(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} is required for Phase 7 lake jobs.")
    return value


def create_lake_spark_session(app_name: str) -> SparkSession:
    minio_endpoint = _required_environment("MINIO_ENDPOINT")
    _required_environment("AWS_ACCESS_KEY_ID")
    _required_environment("AWS_SECRET_ACCESS_KEY")
    warehouse = os.getenv("ICEBERG_WAREHOUSE", "s3://geopulse/warehouse")
    return (
        SparkSession.builder.appName(app_name)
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

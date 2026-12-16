"""Spark session for the data lake: Apache Iceberg tables, chosen by configuration.

LAKE_CATALOG picks where Iceberg keeps its list of tables:

  glue    (EKS) The AWS Glue Data Catalog; table files on S3 (S3FileIO). Credentials
          come from the AWS SDK's default chain, which on EKS finds the Pod Identity
          endpoint: no access keys anywhere. Needs AWS_REGION.
  hadoop  (local, the default) Iceberg's file-based catalog: the table list is kept in
          the warehouse folder itself. ICEBERG_WAREHOUSE can be a local folder
          (file:///...) or s3:// with LAKE_S3_ENDPOINT pointing at an S3 emulator.

Other settings:
  ICEBERG_WAREHOUSE   Required. Root of the table files, e.g. s3://<bucket>/lake/session-<id>.
  LAKE_NAMESPACE      The Iceberg namespace (= the Glue database). Default "analytics".
  LAKE_S3_ENDPOINT    Only for an S3 emulator (MinIO, moto): its URL, path-style access.
  LAKE_GLUE_ENDPOINT  Only for a Glue emulator (moto).
  SPARK_SHUFFLE_PARTITIONS  Default 2.

On AWS, S3 is reached with virtual-hosted addresses (<bucket>.s3.<region>.amazonaws.com),
the SDK's default; path-style is only switched on for an emulator.
"""

import os
import re

from pyspark.sql import SparkSession

CATALOG = "geopulse"
CATALOG_TYPES = ("glue", "hadoop")
DEFAULT_NAMESPACE = "analytics"
# Glue database names: lower-case letters, digits and underscores (Glue lower-cases
# names, so upper case would make Spark and Glue disagree).
_NAMESPACE_PATTERN = re.compile(r"[a-z][a-z0-9_]{0,63}")


def lake_namespace() -> str:
    namespace = os.getenv("LAKE_NAMESPACE", DEFAULT_NAMESPACE)
    if not _NAMESPACE_PATTERN.fullmatch(namespace):
        raise ValueError(
            "LAKE_NAMESPACE must be 1-64 lower-case letters, digits or underscores, "
            "starting with a letter."
        )
    return namespace


def lake_table(name: str) -> str:
    """Full Spark name of a lake table, e.g. geopulse.analytics.raw_pings."""
    return f"{CATALOG}.{lake_namespace()}.{name}"


def lake_catalog_settings(environment: dict[str, str] | None = None) -> dict[str, str]:
    """The Spark settings for the geopulse Iceberg catalog (no secrets: none are needed)."""
    env = os.environ if environment is None else environment
    catalog_type = env.get("LAKE_CATALOG", "hadoop")
    if catalog_type not in CATALOG_TYPES:
        raise ValueError(f"LAKE_CATALOG must be one of {', '.join(CATALOG_TYPES)}")
    warehouse = env.get("ICEBERG_WAREHOUSE", "")
    if not warehouse:
        raise RuntimeError("ICEBERG_WAREHOUSE is required for the lake jobs.")

    prefix = f"spark.sql.catalog.{CATALOG}"
    settings = {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.warehouse": warehouse.rstrip("/"),
    }
    on_s3 = warehouse.startswith("s3://")
    if catalog_type == "glue":
        if not on_s3:
            raise ValueError("With LAKE_CATALOG=glue, ICEBERG_WAREHOUSE must be an s3:// URL.")
        region = env.get("AWS_REGION", "")
        if not region:
            raise RuntimeError("AWS_REGION is required with LAKE_CATALOG=glue.")
        settings[f"{prefix}.catalog-impl"] = "org.apache.iceberg.aws.glue.GlueCatalog"
        settings[f"{prefix}.client.region"] = region
        if env.get("LAKE_GLUE_ENDPOINT"):
            settings[f"{prefix}.glue.endpoint"] = env["LAKE_GLUE_ENDPOINT"]
    else:
        settings[f"{prefix}.type"] = "hadoop"
        if on_s3 and env.get("AWS_REGION"):
            settings[f"{prefix}.client.region"] = env["AWS_REGION"]
    if on_s3:
        settings[f"{prefix}.io-impl"] = "org.apache.iceberg.aws.s3.S3FileIO"
        if env.get("LAKE_S3_ENDPOINT"):
            settings[f"{prefix}.s3.endpoint"] = env["LAKE_S3_ENDPOINT"]
            settings[f"{prefix}.s3.path-style-access"] = "true"
    return settings


def create_lake_spark_session(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        # No console progress bar: it is noise in pod logs and garbles printed results.
        .config("spark.ui.showConsoleProgress", "false")
        .config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SHUFFLE_PARTITIONS", "2"),
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
    )
    for key, value in lake_catalog_settings().items():
        builder = builder.config(key, value)
    return builder.getOrCreate()

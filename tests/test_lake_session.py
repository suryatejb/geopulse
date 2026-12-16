import pytest

from streaming.lake_session import lake_catalog_settings, lake_namespace, lake_table

PREFIX = "spark.sql.catalog.geopulse"


def test_glue_catalog_on_aws_has_no_endpoint_keys_or_path_style() -> None:
    settings = lake_catalog_settings(
        {
            "LAKE_CATALOG": "glue",
            "ICEBERG_WAREHOUSE": "s3://data-bucket/lake/session-0badc0de/",
            "AWS_REGION": "us-east-1",
        }
    )

    assert settings == {
        PREFIX: "org.apache.iceberg.spark.SparkCatalog",
        f"{PREFIX}.warehouse": "s3://data-bucket/lake/session-0badc0de",
        f"{PREFIX}.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
        f"{PREFIX}.client.region": "us-east-1",
        f"{PREFIX}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    }
    assert not any("key" in name.lower() or "endpoint" in name for name in settings)


def test_glue_catalog_against_an_emulator_sets_endpoints_and_path_style() -> None:
    settings = lake_catalog_settings(
        {
            "LAKE_CATALOG": "glue",
            "ICEBERG_WAREHOUSE": "s3://data-bucket/lake/session-1",
            "AWS_REGION": "us-east-1",
            "LAKE_S3_ENDPOINT": "http://moto:5000",
            "LAKE_GLUE_ENDPOINT": "http://moto:5000",
        }
    )

    assert settings[f"{PREFIX}.glue.endpoint"] == "http://moto:5000"
    assert settings[f"{PREFIX}.s3.endpoint"] == "http://moto:5000"
    assert settings[f"{PREFIX}.s3.path-style-access"] == "true"


def test_local_hadoop_catalog_on_a_folder_uses_no_s3_settings() -> None:
    settings = lake_catalog_settings({"ICEBERG_WAREHOUSE": "file:///tmp/lake"})

    assert settings == {
        PREFIX: "org.apache.iceberg.spark.SparkCatalog",
        f"{PREFIX}.warehouse": "file:///tmp/lake",
        f"{PREFIX}.type": "hadoop",
    }


@pytest.mark.parametrize(
    ("environment", "message"),
    [
        ({"LAKE_CATALOG": "minio", "ICEBERG_WAREHOUSE": "s3://b/l"}, "LAKE_CATALOG"),
        ({"LAKE_CATALOG": "glue"}, "ICEBERG_WAREHOUSE"),
        ({"LAKE_CATALOG": "glue", "ICEBERG_WAREHOUSE": "file:///tmp/l", "AWS_REGION": "x"}, "s3://"),
        ({"LAKE_CATALOG": "glue", "ICEBERG_WAREHOUSE": "s3://b/l"}, "AWS_REGION"),
    ],
)
def test_catalog_settings_reject_incomplete_configuration(environment, message) -> None:
    with pytest.raises((ValueError, RuntimeError), match=message):
        lake_catalog_settings(environment)


def test_namespace_and_table_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LAKE_NAMESPACE", raising=False)
    assert lake_table("raw_pings") == "geopulse.analytics.raw_pings"
    monkeypatch.setenv("LAKE_NAMESPACE", "geopulse_analytics")
    assert lake_namespace() == "geopulse_analytics"
    assert lake_table("raw_pings") == "geopulse.geopulse_analytics.raw_pings"
    for bad in ("Analytics", "1lake", "lake-db", "a;drop"):
        monkeypatch.setenv("LAKE_NAMESPACE", bad)
        with pytest.raises(ValueError):
            lake_namespace()

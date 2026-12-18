"""Where the daily pipeline keeps its data. Standard library only: the Airflow side imports it too.

Everything lives under GEOPULSE_PIPELINE_HOME (default ~/geopulse-upgrade3/data), outside
the repository:

  landing/<day>/      generated files waiting to be archived (the simulated archiver's input)
  lake/               the Iceberg warehouse, with Iceberg's file-based catalog
  extracts/<day>/     one day's raw rows, registry and manifest for dbt, and its build database
  analytics.duckdb    the published analytics tables
  alerts.log          failure and deadline notices, one JSON line each
"""

from __future__ import annotations

import os
from pathlib import Path

ICEBERG_JAR_NAME = "iceberg-spark-runtime-4.0_2.13-1.12.0.jar"
NAMESPACE = "pipeline"  # the Iceberg namespace of the pipeline's tables


def home() -> Path:
    return Path(os.environ.get("GEOPULSE_PIPELINE_HOME", Path.home() / "geopulse-upgrade3" / "data"))


def landing() -> Path:
    return home() / "landing"


def warehouse() -> Path:
    return home() / "lake"


def extracts() -> Path:
    return home() / "extracts"


def published_db() -> Path:
    return home() / "analytics.duckdb"


def alerts_log() -> Path:
    return home() / "alerts.log"


def iceberg_jar() -> Path:
    """The Iceberg runtime jar (setup.sh downloads it and checks its SHA-256)."""
    default = Path.home() / "geopulse-upgrade3" / "jars" / ICEBERG_JAR_NAME
    return Path(os.environ.get("GEOPULSE_ICEBERG_JAR", default))

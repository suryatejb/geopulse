"""Shared paths for the analytics tests. Run from the repository root:

  python -m pytest analytics/tests

The sample and the build must exist first (generate_sample.py, then pipeline.py); the
tests fail, rather than skip, when they do not.
"""

import sys
from pathlib import Path

import pytest

ANALYTICS = Path(__file__).resolve().parents[1]
ROOT = ANALYTICS.parent
for path in (ROOT, ANALYTICS / "contracts"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

SAMPLE = ANALYTICS / "data"
BUILD_DB = ANALYTICS / "target" / "geopulse.duckdb"


@pytest.fixture(scope="session")
def sample_dir() -> Path:
    assert (SAMPLE / "raw_pings.parquet").exists(), "run analytics/generate_sample.py first"
    return SAMPLE


@pytest.fixture(scope="session")
def build_db() -> Path:
    assert BUILD_DB.exists(), "run analytics/pipeline.py first"
    return BUILD_DB

"""End to end: two daily runs of the real DAG with dag.test(), Spark, Iceberg and dbt included.

Day 1 lands with one vehicle's messages held back; they arrive with day 2, and the day 2
run must reprocess day 1 so that it holds every ping exactly once.

Runs only when GEOPULSE_E2E=1 (the orchestration CI job sets it), in Airflow's
environment with a migrated database, and needs GEOPULSE_JOBS_PYTHON (the jobs
environment) and GEOPULSE_ICEBERG_JAR. Takes a few minutes.
"""

from __future__ import annotations

import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("GEOPULSE_E2E") != "1", reason="set GEOPULSE_E2E=1 to run")

REPO = Path(__file__).resolve().parents[2]


def job(*args: str) -> dict:
    result = subprocess.run([os.environ["GEOPULSE_JOBS_PYTHON"], "-m", *args], cwd=REPO, check=True,
                            capture_output=True, text=True)
    return json.loads(result.stdout.strip().splitlines()[-1])


def run_day(dag, day: int):
    """The run for 2026-01-<day>. dag.test() takes the data interval from the logical date
    (the day before it), so the logical date is the next midnight."""
    midnight = datetime(2026, 1, day + 1, tzinfo=UTC)
    run = dag.test(run_after=midnight, logical_date=midnight)
    states = {(ti.task_id, ti.map_index): ti.state for ti in run.get_task_instances()}
    assert run.state == "success" and states[("process_day.publish_analytics", 0)] == "success", states
    return states


def test_two_days_with_a_late_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow.models.dagbag import DagBag

    monkeypatch.setenv("GEOPULSE_PIPELINE_HOME", str(tmp_path))
    dag = DagBag(dag_folder=str(REPO / "orchestration" / "dags"), include_examples=False).dags[
        "geopulse_daily_pipeline"]
    # Airflow 3.1.3's dag.test() fails on a deadline measured from the run's queue time: it
    # looks up the run's queued_at before the run is stored. The Deadline Alert is shown on
    # a real scheduler instead (infra/airflow/local/scenarios.sh, scenario 6).
    dag.deadline = None

    job("orchestration.simulate", "day", "2026-01-01", "--hold-back", "vehicle-00007")
    run_day(dag, 1)
    first = job("orchestration.analytics_day", "checksums", "--first", "2026-01-01", "--last", "2026-01-02")

    job("orchestration.simulate", "late", "2026-01-01")
    job("orchestration.simulate", "day", "2026-01-02")
    states = run_day(dag, 2)
    assert states[("process_day.publish_analytics", 1)] == "success"  # day 1 again, and day 2
    after = job("orchestration.analytics_day", "checksums", "--first", "2026-01-01", "--last", "2026-01-02")

    held = json.loads((tmp_path / "landing" / "2026-01-01" / "held_back" / "manifest.json").read_text())
    pings = after["fact_pings"]
    assert pings["2026-01-01"][0] == first["fact_pings"]["2026-01-01"][0] + held["valid_unique_pings"]
    assert "2026-01-02" in pings and after["duplicates"] == {"ping_key": 0, "trip_id": 0}
    lake = job("orchestration.lake", "checksums", "--first", "2026-01-01", "--last", "2026-01-02")
    assert lake["duplicate_pings"] == 0
    assert {day: rows for day, (rows, _) in lake["pings_clean"].items()} == {
        day: rows for day, (rows, _) in pings.items()}

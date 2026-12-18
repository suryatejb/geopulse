"""The DAG file imports cleanly and has the schedule, deadline and retry settings it promises.

Runs in Airflow's environment (the orchestration CI job), not the jobs environment.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

DAGS = Path(__file__).resolve().parents[1] / "dags"
JOB_TASKS = {"detect", "process_day.stage", "process_day.build_models", "process_day.publish_lake",
             "process_day.publish_analytics"}


@pytest.fixture(scope="module")
def dag():
    from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    assert set(bag.dag_ids) == {"geopulse_daily_pipeline"}
    return bag.dags["geopulse_daily_pipeline"]  # parsed from the file; no database needed


def test_switching_on_does_not_start_a_run(dag) -> None:
    from airflow.timetables.base import TimeRestriction
    from airflow.timetables.trigger import CronTriggerTimetable

    assert isinstance(dag.timetable, CronTriggerTimetable)
    assert dag.start_date is None and dag.catchup is False and dag.is_paused_upon_creation is True
    # What the scheduler asks when the DAG is switched on and has never run:
    first = dag.timetable.next_dagrun_info(last_automated_data_interval=None,
                                           restriction=TimeRestriction(earliest=None, latest=None, catchup=False))
    now = datetime.now(UTC)
    assert now < first.run_after <= now + timedelta(days=1)  # the next midnight, not a past one
    assert (first.run_after.hour, first.run_after.minute) == (0, 0)
    assert first.data_interval.end - first.data_interval.start == timedelta(days=1)
    assert first.data_interval.end == first.run_after


def test_one_run_at_a_time_retries_and_alerts(dag) -> None:
    from orchestration.alerts import task_failed, task_retrying

    assert dag.max_active_runs == 1
    tasks = {t.task_id: t for t in dag.tasks}
    assert JOB_TASKS <= set(tasks)
    for task_id in JOB_TASKS:
        task = tasks[task_id]
        assert task.pool == "geopulse_lake", task_id
        assert task.retries == 2 and task.retry_exponential_backoff, task_id
        assert task.on_failure_callback in (task_failed, [task_failed]), task_id
        assert task.on_retry_callback in (task_retrying, [task_retrying]), task_id
    # nothing downstream of the mapped group (see the DAG file)
    assert not any(t.downstream_task_ids for t in dag.tasks if t.task_id.startswith("process_day.publish_analytics"))
    assert all(value is not True for value in dag.params.dump().values() if isinstance(value, bool))
    assert dag.params.dump()["bug"] is None and dag.params.dump()["slow_seconds"] == 0


def test_deadline_alert_uses_an_awaitable_callback(dag) -> None:
    from airflow.sdk.definitions.deadline import AsyncCallback, DeadlineReference

    alerts = dag.deadline if isinstance(dag.deadline, list) else [dag.deadline]
    [alert] = alerts
    assert alert.reference == DeadlineReference.DAGRUN_QUEUED_AT
    assert alert.interval == timedelta(minutes=60)
    assert isinstance(alert.callback, AsyncCallback)
    assert alert.callback.path == "orchestration.alerts.deadline_missed"


def test_a_blocked_job_names_the_failed_checks(monkeypatch) -> None:
    import importlib.util

    from airflow.exceptions import AirflowFailException

    spec = importlib.util.spec_from_file_location("geopulse_daily_pipeline_under_test",
                                                  DAGS / "geopulse_daily_pipeline.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    results = {
        "orchestration.analytics_day": {"failed": ["relationships_fact_pings_vehicle_id__vehicle_id__ref_dim_vehicle_"]},
        "orchestration.lake": {"checks": [{"check": "has_rows", "ok": True, "value": 10},
                                          {"check": "one_row_per_ping", "ok": False, "value": "12 rows, 10 pings"}]},
    }
    monkeypatch.setattr(module, "run_job", lambda job, *args: (module.BLOCKED, results[job]))
    with pytest.raises(AirflowFailException, match="relationships_fact_pings_vehicle_id"):
        module._run("orchestration.analytics_day", "build", "--day", "2026-01-05")
    with pytest.raises(AirflowFailException, match=r"one_row_per_ping \(12 rows, 10 pings\)$"):
        module._run("orchestration.lake", "stage", "--day", "2026-01-05")

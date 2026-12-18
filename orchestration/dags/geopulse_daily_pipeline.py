"""geopulse_daily_pipeline: one run per day of data, from the lake's raw pings to published analytics.

The run's data interval is one UTC day [D, D+1). For that day, and for any earlier day
that received late pings since the last run:

  detect             what is there to do: D's rows in raw_pings, and earlier published days
                     whose raw row count grew since they were published (late pings)
  plan               the days to process, or skip the rest of the run if there are none
  process_day[day]   one mapped group per day, run one at a time (pool geopulse_lake)
    stage              Write-Audit: the day's curated rows go to a branch of pings_clean and
                       are audited there; the day's raw rows, registry and manifest are
                       extracted for dbt
    build_models       data-interval check, then dbt build of the upgrade 2 models on that day;
                       every dbt test must pass
    publish_lake       Publish: fast-forward pings_clean's main branch to the audited branch
                       (if another day was published since stage, written and audited again)
    publish_analytics  replace the day's rows in the published DuckDB tables, in one transaction

Nothing reaches main or the published tables unless the audit and every dbt test passed.
Every step can be rerun: a rerun replaces the same day's rows with the same rows.

Switching the DAG on does not start a run: the first scheduled run is the next midnight.
That needs both run_immediately=False and no start_date; with a start_date, Airflow
runs the latest past interval at once, even with catchup off (aws-lessons-learned.md,
lesson 45). Older days are run with `airflow backfill create`.

Test switches (params, off by default): bug, fail_first_try, slow_seconds.
"""

from __future__ import annotations

import os
from datetime import timedelta

from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import DAG, Param, task, task_group
from airflow.sdk.definitions.deadline import AsyncCallback, DeadlineAlert, DeadlineReference
from airflow.timetables.trigger import CronTriggerTimetable

from orchestration.alerts import deadline_missed, task_failed, task_retrying
from orchestration.runner import BLOCKED, run_job

POOL = "geopulse_lake"  # one slot: one Spark or dbt job at a time
DEADLINE_MINUTES = int(os.environ.get("GEOPULSE_PIPELINE_DEADLINE_MINUTES", "60"))


def _failed_checks(result: dict | None) -> list[str]:
    """The names of the checks that blocked a job: dbt checks, or lake audit checks."""
    if not result:
        return []
    return [str(c) for c in result.get("failed") or []] + [
        f"{c['check']} ({c.get('value')})" for c in result.get("checks") or [] if not c.get("ok", True)]


def _run(module: str, *args: object) -> dict | None:
    """Run a pipeline job. A failed check fails the task without retries; an error retries."""
    code, result = run_job(module, *args)
    if code == BLOCKED:
        failed = ", ".join(_failed_checks(result)) or "see the job output above"
        raise AirflowFailException(f"blocked by a check: {module} {args[0]}: {failed}")
    if code != 0:
        raise RuntimeError(f"{module} {args[0]} failed with exit code {code}")
    return result


with DAG(
    dag_id="geopulse_daily_pipeline",
    description="Daily: audit and publish the day's pings in the lake, build and publish the analytics models",
    # At midnight UTC, for the day that just ended: data interval [D, D+1).
    schedule=CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(days=1),
                                  run_immediately=False),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["geopulse", "upgrade3"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=2),
        "on_failure_callback": task_failed,
        "on_retry_callback": task_retrying,
    },
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=DEADLINE_MINUTES),
        callback=AsyncCallback(deadline_missed, kwargs={"deadline_minutes": DEADLINE_MINUTES}),
    ),
    params={
        "bug": Param(None, type=["null", "string"], enum=[None, "skip_dedup"],
                     description="Test switch: a fault in the curation step (the audit must block it)"),
        "fail_first_try": Param(False, type="boolean",
                                description="Test switch: stage fails on its first try (a transient failure)"),
        "slow_seconds": Param(0, type="integer", minimum=0,
                              description="Test switch: build_models waits this long first"),
        "max_late_days": Param(7, type="integer", minimum=0,
                               description="Earlier days older than this are reported, not reprocessed"),
    },
) as dag:

    @task(pool=POOL)
    def detect(data_interval_start=None, params=None) -> dict:
        if data_interval_start is None:
            raise AirflowFailException("this DAG needs a data interval (its timetable's interval)")
        return _run("orchestration.lake", "detect", "--day", data_interval_start.date().isoformat(),
                    "--max-late-days", params["max_late_days"])

    @task
    def plan(found: dict) -> dict:
        if found["too_old"]:
            print("late rows for days older than the reprocessing window, not reprocessed:", found["too_old"])
        if not found["days"]:
            raise AirflowSkipException(f"nothing to process for {found['day']} (rows: {found.get('rows', 0)})")
        print(f"days to process: {found['days']} (late: {found['late_days']})")
        return {"days": found["days"], "raw_snapshot": found["raw_snapshot"]}

    @task
    def days_of(work: dict) -> list[str]:
        return work["days"]

    @task
    def snapshot_of(work: dict) -> int:
        return work["raw_snapshot"]

    @task_group
    def process_day(day: str, snapshot: int):
        @task(pool=POOL)
        def stage(day: str, snapshot: int, params=None, ti=None) -> dict:
            if params["fail_first_try"] and ti.try_number == 1:
                raise RuntimeError("test switch fail_first_try: failing try 1")
            bug = ("--bug", params["bug"]) if params["bug"] else ()
            return _run("orchestration.lake", "stage", "--day", day, "--snapshot", snapshot, *bug)

        @task(pool=POOL)
        def build_models(day: str, params=None) -> dict:
            return _run("orchestration.analytics_day", "build", "--day", day,
                        "--slow-seconds", params["slow_seconds"])

        @task(pool=POOL)
        def publish_lake(day: str, snapshot: int, params=None) -> dict:
            bug = ("--bug", params["bug"]) if params["bug"] else ()
            return _run("orchestration.lake", "publish", "--day", day, "--snapshot", snapshot, *bug)

        @task(pool=POOL)
        def publish_analytics(day: str, run_id=None) -> dict:
            return _run("orchestration.analytics_day", "publish", "--day", day, "--run-id", run_id)

        stage(day, snapshot) >> build_models(day) >> publish_lake(day, snapshot) >> publish_analytics(day)

    # Nothing runs after the mapped group: when a cleared run maps fewer days than before
    # (a backfill of a day whose first run also reprocessed a late day), Airflow 3.1.3 marks
    # the extra mapped tasks "removed", and an unmapped task downstream of them is never
    # runnable under all_success or none_failed (the scheduler reports a task deadlock).
    work = plan(detect())
    process_day.partial(snapshot=snapshot_of(work)).expand(day=days_of(work))

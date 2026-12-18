"""Trigger the daily pipeline's run for one day, as the scheduler would at the next midnight.

Run with the Airflow environment's Python (airflow.sh trigger DAY does). For a manual run,
Airflow 3.1 takes the data interval from the run's run_after time, not from
--logical-date, and `airflow dags trigger` sets run_after to now. So the demo days
(2026-01-01 on) are triggered through the same Airflow function with run_after set to
the end of the day: data interval [DAY, DAY+1), run after DAY+1 00:00 and logical
date DAY, exactly what the scheduler and `airflow backfill create` give that day's run.

  python trigger_day.py 2026-01-02 [--run-id ID] [--conf '{"fail_first_try": true}']
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime, time, timedelta

from airflow.api.common.trigger_dag import trigger_dag
from airflow.utils.types import DagRunTriggeredByType

DAG_ID = "geopulse_daily_pipeline"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--run-id")
    parser.add_argument("--conf", type=json.loads, default={})
    args = parser.parse_args()
    start = datetime.combine(args.day, time(0), UTC)
    run = trigger_dag(DAG_ID, triggered_by=DagRunTriggeredByType.CLI, logical_date=start,
                      run_after=start + timedelta(days=1), conf=args.conf,
                      run_id=args.run_id or f"daily__{args.day.isoformat()}")
    print(f"triggered {run.run_id}: data interval {run.data_interval_start} to {run.data_interval_end}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

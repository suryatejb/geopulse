"""Print what Airflow recorded about the pipeline's runs: every task try, its state and duration.

Reads Airflow's own metadata database (SQLite, opened read-only), so the scenario results
come from Airflow's records, not from the pipeline's logs. Earlier tries of a retried task
come from task_instance_history; deadlines from the deadline table.

  python -m orchestration.records                       # every run
  python -m orchestration.records --run RUN_ID [RUN_ID ...]
  python -m orchestration.records --json                # the same, as JSON

The database defaults to $AIRFLOW_HOME/airflow.db.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

DAG_ID = "geopulse_daily_pipeline"


def _connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    return db


def _days(db: sqlite3.Connection, run_id: str) -> list[str]:
    row = db.execute("SELECT value FROM xcom WHERE dag_id = ? AND run_id = ? AND task_id = 'days_of' "
                     "AND key = 'return_value'", [DAG_ID, run_id]).fetchone()
    if row is None:
        return []
    value = row["value"]
    days = json.loads(value if isinstance(value, str) else value.decode())
    return days if isinstance(days, list) else []


def _seconds(start: str | None, end: str | None) -> float | None:
    """From the start and end times Airflow recorded. Not its duration column: in 3.1.3 that
    column disagreed with the times (about twice as long, once negative)."""
    if not start or not end:
        return None
    return round((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds(), 1)


def runs(db: sqlite3.Connection, run_ids: list[str]) -> list[dict]:
    query = ("SELECT id, run_id, run_type, state, data_interval_start, queued_at, start_date, end_date, "
             "backfill_id, conf FROM dag_run WHERE dag_id = ?")
    args: list = [DAG_ID]
    if run_ids:
        query += f" AND run_id IN ({','.join('?' * len(run_ids))})"
        args += run_ids
    result = []
    for run in db.execute(query + " ORDER BY id", args):
        days = _days(db, run["run_id"])
        tries = db.execute(
            """SELECT * FROM (
                   SELECT task_id, map_index, try_number, state, start_date, end_date
                       FROM task_instance_history WHERE dag_id = ? AND run_id = ?
                   UNION ALL
                   SELECT task_id, map_index, try_number, state, start_date, end_date
                       FROM task_instance WHERE dag_id = ? AND run_id = ?)
               ORDER BY start_date IS NULL, start_date, map_index, try_number""",
            [DAG_ID, run["run_id"], DAG_ID, run["run_id"]]).fetchall()
        deadlines = db.execute("SELECT deadline_time, callback_state FROM deadline WHERE dagrun_id = ?",
                               [run["id"]]).fetchall()
        result.append({
            "run_id": run["run_id"], "run_type": run["run_type"], "state": run["state"],
            "day": (run["data_interval_start"] or "")[:10], "backfill_id": run["backfill_id"],
            "conf": json.loads(run["conf"]) if isinstance(run["conf"], str) and run["conf"] else None,
            "started": run["start_date"], "ended": run["end_date"],
            "tasks": [{
                "task": t["task_id"] + (f"[{days[t['map_index']]}]" if t["map_index"] >= 0 and
                                        t["map_index"] < len(days) else
                                        f"[{t['map_index']}]" if t["map_index"] >= 0 else ""),
                "try": t["try_number"], "state": t["state"],
                "seconds": _seconds(t["start_date"], t["end_date"]),
            } for t in tries],
            "deadlines": [{"deadline_time": d["deadline_time"], "callback_state": d["callback_state"]}
                          for d in deadlines],
        })
    return result


def render(records: list[dict]) -> str:
    lines = []
    for run in records:
        lines.append(f"run {run['run_id']}  ({run['run_type']}, day {run['day']}): {run['state']}")
        if run["conf"]:
            lines.append(f"  conf: {json.dumps(run['conf'])}")
        width = max((len(t["task"]) for t in run["tasks"]), default=4)
        for t in run["tasks"]:
            seconds = "" if t["seconds"] is None else f"{t['seconds']:>7.1f} s"
            lines.append(f"  {t['task']:<{width}}  try {t['try']}  {t['state'] or 'none':<16}{seconds}")
        for d in run["deadlines"]:
            lines.append(f"  deadline {d['deadline_time']}: callback {d['callback_state'] or 'not needed'}")
        lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", type=Path,
                        default=Path(os.environ.get("AIRFLOW_HOME", Path.home() / "airflow")) / "airflow.db")
    parser.add_argument("--run", action="extend", nargs="+", default=[], help="run IDs")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    db = _connect(args.db)
    try:
        records = runs(db, args.run)
    finally:
        db.close()
    print(json.dumps(records, indent=2) if args.json else render(records))
    return 0


if __name__ == "__main__":
    sys.exit(main())

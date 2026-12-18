"""Failure, retry and deadline notices of the daily pipeline. Standard library only.

Each notice is one JSON line appended to settings.alerts_log(). A real deployment would
send these to a chat channel or a pager; a local file shows exactly what would be sent
and stays inspectable.

  task_failed / task_retrying  task callbacks (on_failure_callback, on_retry_callback),
                               run by Airflow where the task ran
  deadline_missed              the DAG's Deadline Alert callback. Airflow 3.1 runs it in
                               the triggerer and only accepts an awaitable callback
                               (AsyncCallback): a synchronous one raises NotImplementedError
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

from orchestration import settings


def notify(kind: str, **details) -> dict:
    notice = {"at": datetime.now(UTC).isoformat(timespec="seconds"), "alert": kind, **details}
    path = settings.alerts_log()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as log:
        log.write(json.dumps(notice, default=str) + "\n")
    return notice


def _task_details(context) -> dict:
    ti = context.get("ti") or context.get("task_instance")
    error = context.get("exception")
    return {
        "dag_id": getattr(ti, "dag_id", None),
        "run_id": getattr(ti, "run_id", None),
        "task_id": getattr(ti, "task_id", None),
        "map_index": getattr(ti, "map_index", None),
        "try_number": getattr(ti, "try_number", None),
        "error": f"{type(error).__name__}: {error}"[:300] if error else None,
    }


def task_failed(context) -> None:
    notify("task_failed", **_task_details(context))


def task_retrying(context) -> None:
    notify("task_retrying", **_task_details(context))


async def deadline_missed(context: dict | None = None, **kwargs) -> None:
    run = (context or {}).get("dag_run", {})
    deadline = (context or {}).get("deadline", {})
    notify("deadline_missed", dag_id=run.get("dag_id"), run_id=run.get("dag_run_id") or run.get("run_id"),
           state=run.get("state"), queued_at=run.get("queued_at"),
           deadline_time=deadline.get("deadline_time"), **kwargs)

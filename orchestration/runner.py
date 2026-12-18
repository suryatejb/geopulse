"""Runs one of the pipeline's jobs for an Airflow task. Standard library only.

The jobs (orchestration.lake, orchestration.analytics_day) need PySpark, dbt and DuckDB,
so they run with the jobs environment's Python, not Airflow's. Their output goes to the
task log as it comes; their last line is a JSON result.

Exit codes: 0 done, BLOCKED (3) a check failed (the audit, the data-interval check or a
dbt test), anything else an error. The DAG fails a blocked task at once: retrying cannot
change the data. Errors are retried.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

BLOCKED = 3
REPO = Path(__file__).resolve().parent.parent


def jobs_python() -> str:
    return os.environ.get("GEOPULSE_JOBS_PYTHON", str(Path.home() / "geopulse-upgrade3/jobs-venv/bin/python"))


def run_job(module: str, *args: object, python: str | None = None) -> tuple[int, dict | None]:
    """Run `python -m module args`, echo its output, return its exit code and JSON result."""
    command = [python or jobs_python(), "-m", module, *(str(a) for a in args)]
    print("running:", " ".join(command), flush=True)
    process = subprocess.Popen(command, cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, bufsize=1)
    last = ""
    assert process.stdout is not None
    for line in process.stdout:
        print(line, end="", flush=True)
        if line.strip():
            last = line.strip()
    code = process.wait()
    try:
        result = json.loads(last) if last.startswith("{") else None
    except json.JSONDecodeError:
        result = None
    return code, result

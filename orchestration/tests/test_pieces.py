"""The pipeline's smaller pieces: manifests of late parts, notices, Airflow's records, job exit codes."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from orchestration import alerts, lake, records, runner


def manifest(part: str, messages: int, unique: int, late: int, invalid: int) -> dict:
    return {"part": part, "messages": messages, "valid_unique_pings": unique, "trips_driven": 4,
            "duplicates_planted": 1, "late_planted": late, "borderline_planted": 0,
            "invalid_planted": {"unparseable_payload": invalid}, "changed_vehicle": "vehicle-00043"}


def test_late_parts_add_to_the_days_manifest() -> None:
    total = lake.sum_manifests([manifest("main", 100, 90, 2, 3), manifest("held_back", 12, 10, 10, 0)])
    assert (total["messages"], total["valid_unique_pings"], total["trips_driven"]) == (112, 100, 8)
    assert (total["late_planted"], total["invalid_planted"]) == (12, {"unparseable_payload": 3})
    assert total["changed_vehicle"] == "vehicle-00043" and total["parts"] == ["main", "held_back"]
    assert lake.sum_manifests([manifest("main", 100, 90, 2, 3)])["messages"] == 100


def test_notices_are_json_lines(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GEOPULSE_PIPELINE_HOME", str(tmp_path))

    class TaskInstance:
        dag_id, run_id, task_id, map_index, try_number = "geopulse_daily_pipeline", "daily__2026-01-04", "stage", 0, 1

    alerts.task_retrying({"ti": TaskInstance(), "exception": RuntimeError("boom")})
    asyncio.run(alerts.deadline_missed(
        context={"dag_run": {"dag_id": "geopulse_daily_pipeline", "dag_run_id": "daily__2026-01-06"},
                 "deadline": {"deadline_time": "2026-12-18T04:00:00+00:00"}}, deadline_minutes=2))
    lines = [json.loads(line) for line in (tmp_path / "alerts.log").read_text(encoding="utf-8").splitlines()]
    assert [n["alert"] for n in lines] == ["task_retrying", "deadline_missed"]
    assert lines[0]["error"] == "RuntimeError: boom" and lines[0]["try_number"] == 1
    assert lines[1]["run_id"] == "daily__2026-01-06" and lines[1]["deadline_minutes"] == 2


def test_deadline_callback_is_awaitable() -> None:
    # Airflow 3.1 runs Deadline Alert callbacks in the triggerer and accepts only awaitables.
    assert asyncio.iscoroutinefunction(alerts.deadline_missed)


def airflow_db(path: Path) -> Path:
    """The few columns of Airflow's metadata tables that records.py reads."""
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE dag_run (id INTEGER, dag_id TEXT, run_id TEXT, run_type TEXT, state TEXT,
            data_interval_start TEXT, queued_at TEXT, start_date TEXT, end_date TEXT, backfill_id INTEGER, conf TEXT);
        CREATE TABLE task_instance (dag_id TEXT, run_id TEXT, task_id TEXT, map_index INTEGER, try_number INTEGER,
            state TEXT, start_date TEXT, end_date TEXT);
        CREATE TABLE task_instance_history AS SELECT * FROM task_instance;
        CREATE TABLE deadline (dagrun_id INTEGER, deadline_time TEXT, callback_state TEXT);
        CREATE TABLE xcom (dag_id TEXT, run_id TEXT, task_id TEXT, key TEXT, value TEXT);
        INSERT INTO dag_run VALUES (1, 'geopulse_daily_pipeline', 'daily__2026-01-04', 'manual', 'success',
            '2026-01-04 00:00:00', NULL, NULL, NULL, NULL, '{"fail_first_try": true}');
        INSERT INTO xcom VALUES ('geopulse_daily_pipeline', 'daily__2026-01-04', 'days_of', 'return_value',
            '["2026-01-04"]');
        INSERT INTO task_instance_history VALUES ('geopulse_daily_pipeline', 'daily__2026-01-04',
            'process_day.stage', 0, 1, 'failed', '2026-12-18 03:00:00.000000', '2026-12-18 03:00:01.500000');
        INSERT INTO task_instance VALUES ('geopulse_daily_pipeline', 'daily__2026-01-04',
            'process_day.stage', 0, 2, 'success', '2026-12-18 03:00:20.000000', '2026-12-18 03:00:33.300000');
        INSERT INTO deadline VALUES (1, '2026-12-18 04:00:00', NULL);
    """)
    db.commit()
    db.close()
    return path


def test_records_show_every_try_from_airflows_tables(tmp_path: Path) -> None:
    db = records._connect(airflow_db(tmp_path / "airflow.db"))
    [run] = records.runs(db, [])
    db.close()
    assert run["day"] == "2026-01-04" and run["conf"] == {"fail_first_try": True}
    assert run["tasks"] == [
        {"task": "process_day.stage[2026-01-04]", "try": 1, "state": "failed", "seconds": 1.5},
        {"task": "process_day.stage[2026-01-04]", "try": 2, "state": "success", "seconds": 13.3},
    ]
    text = records.render([run])
    assert "try 1  failed" in text and "callback not needed" in text


def test_runner_returns_the_exit_code_and_the_last_json_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                             capsys: pytest.CaptureFixture) -> None:
    module = tmp_path / "fake_job.py"
    module.write_text("import json, sys\nprint('working')\nprint(json.dumps({'ok': False}))\n"
                      f"sys.exit({runner.BLOCKED})\n", encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    code, result = runner.run_job("fake_job", python=sys.executable)
    assert (code, result) == (runner.BLOCKED, {"ok": False})
    assert "working" in capsys.readouterr().out  # the job's output reaches the task log

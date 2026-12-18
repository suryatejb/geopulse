import json

from streaming.lakehouse.report import read_records, report


def _record(**data) -> str:
    return json.dumps(data)


def _query(seconds: float, files_read: int, files_skipped: int, same: bool = True) -> dict:
    return {
        "seconds": seconds,
        "all_seconds": [seconds, seconds, seconds],
        "files_read": files_read,
        "files_skipped": files_skipped,
        "bytes_planned": 1_000_000,
        "same_answer_as_baseline": same,
    }


LOG = [
    "26/12/18 00:19:25 WARN NativeCodeLoader: Unable to load native-hadoop library",
    _record(
        kind="step",
        step="baseline",
        change="arrival order",
        seconds=645.4,
        table={"files": 10000, "bytes": 9_382_382_403, "rows": 202_291_652},
    ),
    '{"kind": "step", "broken json',
    _record(kind="queries", step="baseline", engine="spark", queries={"daily_totals": _query(69.833, 10000, 0)}),
    _record(kind="queries", step="compact", engine="spark", queries={"daily_totals": _query(5.159, 18, 0, same=False)}),
    _record(
        kind="queries",
        step="baseline",
        engine="athena",
        queries={"daily_totals": {"seconds": 2.907, "all_seconds": [2.907], "bytes_scanned": 535_300_000}},
    ),
]


def test_read_records_keeps_only_result_lines() -> None:
    records = read_records(LOG)

    assert [(r["kind"], r["step"]) for r in records] == [
        ("step", "baseline"),
        ("queries", "baseline"),
        ("queries", "compact"),
        ("queries", "baseline"),
    ]


def test_steps_report_shows_logged_values() -> None:
    lines = report(read_records(LOG), "steps")

    assert lines[0].split() == ["step", "change", "seconds", "files", "GB", "rows"]
    assert lines[2].split() == ["baseline", "arrival", "order", "645.4", "10,000", "9.38", "202,291,652"]


def test_queries_report_has_one_row_per_step_and_flags_a_different_answer() -> None:
    lines = report(read_records(LOG), "queries", "spark")

    assert lines[0] == "files read / all files:"
    assert lines[3].split() == ["baseline", "10,000/10,000"]
    assert lines[4].split() == ["compact", "18/18"]
    assert lines[6] == "seconds (median of the runs):"
    assert lines[9].split() == ["baseline", "69.833"]
    assert lines[10].split() == ["compact", "5.159"]
    assert lines[-2] == "runs per query: 3"
    assert lines[-1] == "same answer as the baseline: NO: compact/daily_totals"


def test_athena_tables_show_megabytes_scanned_and_seconds() -> None:
    lines = report(read_records(LOG), "queries", "athena")

    assert lines[0] == "MB scanned:"
    assert lines[3].split() == ["baseline", "535.3"]
    assert lines[8].split() == ["baseline", "2.907"]
    assert lines[-2] == "runs per query: 1"
    assert lines[-1] == "same answer as the baseline: yes, every query"

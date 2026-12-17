"""Tests for infra/kubernetes/eks/load_check.py (the Stage 7 load-test checks)."""
import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "infra" / "kubernetes" / "eks" / "load_check.py"
spec = importlib.util.spec_from_file_location("load_check", SCRIPT)
load_check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(load_check)


def result(**overrides):
    base = {
        "run_id": "t", "target_rate": 10, "vehicles": 4, "iterations": 10,
        "requests": 10, "accepted": 9, "failed": 1, "achieved_per_s": 10.0,
        "failed_ratio": 0.1, "dropped": 0, "p50_ms": 2.0, "p95_ms": 5.0,
        "p99_ms": 9.0, "max_ms": 12.0, "max_vus": 5,
    }
    base.update(overrides)
    return base


def stored_for(iterations, vehicles=4):
    return [(i % vehicles, i // vehicles + 1) for i in iterations]


def test_pairs_pass_when_every_accepted_ping_is_stored():
    report = load_check.check_pairs(result(), {7: 0}, False, stored_for(set(range(10)) - {7}))
    assert report["pass"]
    assert report["lost"] == report["unexpected"] == report["duplicates"] == 0
    assert report["stored_after_failure"] == 0


def test_a_ping_stored_after_a_client_timeout_is_not_an_error():
    report = load_check.check_pairs(result(), {7: 0}, False, stored_for(range(10)))
    assert report["pass"]
    assert report["stored_after_failure"] == 1


def test_a_lost_ping_fails_and_is_named():
    report = load_check.check_pairs(result(), {7: 0}, False, stored_for(set(range(10)) - {3, 7}))
    assert not report["pass"]
    assert report["lost"] == 1
    assert report["lost_examples"] == [3]


def test_duplicates_and_unexpected_rows_fail():
    rows = stored_for(set(range(10)) - {7})
    dup = load_check.check_pairs(result(), {7: 0}, False, rows + [rows[0]])
    assert not dup["pass"] and dup["duplicates"] == 1
    extra = load_check.check_pairs(result(), {7: 0}, False, rows + stored_for([12]) + [(9, 1)])
    assert not extra["pass"] and extra["unexpected"] == 2


def test_an_incomplete_failure_log_cannot_pass():
    rows = stored_for(set(range(10)) - {7})
    truncated = load_check.check_pairs(result(), {7: 0}, True, rows)
    assert not truncated["pass"]
    missing = load_check.check_pairs(result(failed=2, accepted=8), {7: 0}, False, rows)
    assert not missing["pass"] and not missing["failure_log_complete"]


def test_k6_log_is_parsed(tmp_path):
    log = tmp_path / "k6.log"
    log.write_text(
        'time="x" level=info msg="FAILED 4 0" source=console\n'
        'time="x" level=info msg="FAILED 9 503" source=console\n'
        'time="x" level=info msg="FAILED_LOG_TRUNCATED" source=console\n'
        "RESULT " + json.dumps(result()) + "\n",
        encoding="utf-8",
    )
    parsed, failed, truncated = load_check.read_k6_log(str(log))
    assert parsed["iterations"] == 10
    assert failed == {4: 0, 9: 503}
    assert truncated


def test_lag_growth_compares_with_the_sample_a_window_earlier():
    samples = load_check.parse_lag("100:500,130:900,160:1500,190:2600")
    assert load_check.lag_growth(samples, 60) == (2600, 1700)


@pytest.mark.parametrize(
    ("overrides", "lag", "passed", "reason"),
    [
        ({}, "0:100,60:150,120:120", True, None),
        ({"failed": 20, "accepted": 980, "requests": 1000}, "0:0,60:0", False, "errors"),
        ({"dropped": 30, "requests": 1000, "failed": 0}, "0:0,60:0", False, "errors"),
        ({"p95_ms": 400.0}, "0:0,60:0", False, "p95"),
        ({}, "0:1000,60:5000,120:9000", False, "lag still growing"),
        ({}, "0:100,60:1900,120:1950", True, None),
        ({}, "", False, "no Kafka lag"),
    ],
)
def test_step_stop_rules(overrides, lag, passed, reason):
    res = result(requests=1000, accepted=1000, failed=0, iterations=1000)
    res.update(overrides)
    verdict = load_check.evaluate_step(res, load_check.parse_lag(lag), 250, 1.0, 2000, 1000)
    assert verdict["passed"] is passed
    if reason:
        assert any(reason in r for r in verdict["reasons"])


def test_table_marks_the_stop_step():
    steps = [
        {**result(target_rate=250, accepted=45000), "error_pct": 0.0, "passed": True,
         "end_lag": 120, "writers": 2, "stored_per_s": 249, "api_cores": 0.3,
         "writer_cores": 0.4, "k6_cores": 0.2},
        {**result(target_rate=1000, accepted=180000), "error_pct": 0.0, "passed": False,
         "end_lag": 9000, "writers": 6, "stored_per_s": 930, "api_cores": 1.1,
         "writer_cores": 2.9, "k6_cores": 0.6},
        {**result(target_rate=1000, accepted=180000), "error_pct": 0.0, "passed": True,
         "end_lag": 40, "writers": 6, "stored_per_s": 1000, "api_cores": 1.1,
         "writer_cores": 0.9, "k6_cores": 0.6, "writer_batch": 500},
    ]
    table = load_check.format_table(steps).splitlines()
    assert table[0].split()[:5] == ["WRITERS", "STORE", "API", "PODS", "TARGET/S"]
    assert table[1].endswith("pass") and table[2].endswith("STOP")
    assert "9,000" in table[2]
    # Ladder steps (no writer_batch) store one ping at a time; follow-up steps say batch size.
    assert table[1].lstrip().startswith("1 at a time")
    assert table[3].lstrip().startswith("batches of 500") and table[3].endswith("pass")

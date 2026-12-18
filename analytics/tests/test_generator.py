"""The sample generator is deterministic: the same anchor gives identical data."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import duckdb

GENERATOR = Path(__file__).resolve().parents[1] / "generate_sample.py"
ANCHOR = "2026-06-01T12:00:00Z"


def generate(out: Path) -> dict:
    subprocess.run([sys.executable, str(GENERATOR), "--anchor", ANCHOR, "--out", str(out)],
                   check=True, capture_output=True)
    return json.loads((out / "manifest.json").read_text(encoding="utf-8"))


def test_same_anchor_same_data(tmp_path: Path) -> None:
    first, second = generate(tmp_path / "a"), generate(tmp_path / "b")
    assert first == second
    con = duckdb.connect()
    for name in ("raw_pings", "vehicle_changes"):
        a, b = (f"read_parquet('{(tmp_path / d / f'{name}.parquet').as_posix()}')" for d in "ab")
        differing = con.execute(
            f"SELECT count(*) FROM ((SELECT * FROM {a} EXCEPT ALL SELECT * FROM {b}) "
            f"UNION ALL (SELECT * FROM {b} EXCEPT ALL SELECT * FROM {a}))"
        ).fetchone()[0]
        assert differing == 0, name
    assert con.execute(f"SELECT count(*) FROM read_parquet('{(tmp_path / 'a' / 'raw_pings.parquet').as_posix()}')"
                       ).fetchone()[0] == first["messages"]
    con.close()
    # What the tests rely on is planted.
    assert first["duplicates_planted"] > 0 and first["late_planted"] > 0
    assert sum(first["invalid_planted"].values()) > 0 and first["trips_driven"] > first["vehicles"]


def generate_day(out: Path, day: str, *extra: str) -> dict:
    subprocess.run([sys.executable, str(GENERATOR), "--day", day, "--out", str(out), *extra],
                   check=True, capture_output=True)
    return json.loads((out / "manifest.json").read_text(encoding="utf-8"))


def test_multi_day_mode_continues_the_fleet(tmp_path: Path) -> None:
    day1, day2 = generate_day(tmp_path / "d1", "2026-01-01"), generate_day(tmp_path / "d2", "2026-01-02")
    assert generate_day(tmp_path / "d2-again", "2026-01-02") == day2  # deterministic
    assert (day1["changed_vehicle"], day2["changed_vehicle"]) == ("vehicle-00042", "vehicle-00043")
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    for out, manifest in ((tmp_path / "d1", day1), (tmp_path / "d2", day2)):
        raw = f"read_parquet('{(out / 'raw_pings.parquet').as_posix()}')"
        # the changed vehicle has pings under both versions of its details
        before, after = con.execute(
            f"SELECT count(*) FILTER (WHERE recorded_at < ?::TIMESTAMPTZ), "
            f"count(*) FILTER (WHERE recorded_at >= ?::TIMESTAMPTZ) FROM {raw} WHERE vehicle_id = ?",
            [manifest["vehicle_changed_at"], manifest["vehicle_changed_at"], manifest["changed_vehicle"]],
        ).fetchone()
        assert before > 0 and after > 0
    # sequence numbers and Kafka offsets keep rising from day to day
    raw2 = f"read_parquet('{(tmp_path / 'd2' / 'raw_pings.parquet').as_posix()}')"
    assert con.execute(f"SELECT min(sequence_number) > 100000, min(source_offset) >= 10000000 FROM {raw2} "
                       "WHERE vehicle_id IS NOT NULL AND sequence_number > 0").fetchone() == (True, True)
    # the registry keeps every earlier change: 250 vehicles, one change per day so far
    registry = f"read_parquet('{(tmp_path / 'd2' / 'vehicle_changes.parquet').as_posix()}')"
    assert con.execute(f"SELECT count(*) FROM {registry}").fetchone()[0] == 252
    con.close()


def test_held_back_messages_add_up_to_the_whole_day(tmp_path: Path) -> None:
    whole = generate_day(tmp_path / "whole", "2026-01-02")
    main = generate_day(tmp_path / "split", "2026-01-02", "--hold-back", "vehicle-00007")
    held = json.loads((tmp_path / "split" / "held_back" / "manifest.json").read_text(encoding="utf-8"))
    for key in ("messages", "valid_unique_pings", "trips_driven", "duplicates_planted"):
        assert main[key] + held[key] == whole[key], key
    assert held["part"] == "held_back" and sum(held["invalid_planted"].values()) == 0
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    late = f"read_parquet('{(tmp_path / 'split' / 'held_back' / 'raw_pings.parquet').as_posix()}')"
    # recorded on day 2, reaching Kafka at 02:00 on day 3
    assert con.execute(f"SELECT min(event_day)::VARCHAR, max(event_day)::VARCHAR, "
                       f"min(kafka_timestamp) >= TIMESTAMPTZ '2026-01-03 02:00:00+00', count(*) FROM {late}"
                       ).fetchone() == ("2026-01-02", "2026-01-02", True, held["messages"])
    con.close()

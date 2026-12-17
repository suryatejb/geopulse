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

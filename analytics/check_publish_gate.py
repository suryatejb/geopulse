"""Show that the publish gate works: a good sample is published, bad ones are not.

Runs pipeline.py four times, in a scratch folder (analytics/target/gate_check), and
checks the "published" schema after each run:

  1. a normal sample                  -> published
  2. a sample with pings from a vehicle missing from the registry
                                      -> blocked by the tests; published unchanged
  3. a stale sample (three days old)  -> blocked by source freshness; published unchanged
  4. a normal sample again            -> published

Exit code 0 when all four behave as expected.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

ANALYTICS = Path(__file__).resolve().parent
WORK = ANALYTICS / "target" / "gate_check"
DATA, DB = WORK / "data", WORK / "gate.duckdb"


def run(*args: str) -> subprocess.CompletedProcess[str]:
    result = subprocess.run([sys.executable, *args], cwd=ANALYTICS, capture_output=True, text=True)
    return result


def generate(*extra: str) -> None:
    result = run("generate_sample.py", "--out", str(DATA), *extra)
    if result.returncode != 0:
        sys.exit(f"generate_sample.py failed:\n{result.stdout}{result.stderr}")


def pipeline() -> tuple[int, str]:
    result = run("pipeline.py", "--data-dir", str(DATA), "--db", str(DB))
    lines = result.stdout.splitlines()
    start = next((i for i, line in enumerate(lines) if line.startswith(("PUBLISHED", "BLOCKED"))), None)
    if start is None:  # crashed before reaching a verdict
        return result.returncode, (result.stdout + result.stderr)[-2000:]
    return result.returncode, "\n".join(lines[start:])


def published_state() -> tuple[int, int, int]:
    """(publish runs logged, published pings, published trips)."""
    con = duckdb.connect(str(DB), read_only=True)
    try:
        return con.execute(
            "SELECT (SELECT count(*) FROM published.publish_log),"
            " (SELECT count(*) FROM published.fact_pings),"
            " (SELECT count(*) FROM published.fact_trips)"
        ).fetchone()
    finally:
        con.close()


def main() -> int:
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    failures = []

    def expect(name: str, ok: bool, detail: str) -> None:
        print(f"[{'ok' if ok else 'FAILED'}] {name}\n{detail}\n", flush=True)
        if not ok:
            failures.append(name)

    generate()
    code, verdict = pipeline()
    expect("1. normal sample is published", code == 0 and verdict.startswith("PUBLISHED"), verdict)
    good = published_state()
    print(f"    published: {good[0]} publish run(s), {good[1]} pings, {good[2]} trips\n")

    generate("--break", "unknown-vehicle")
    code, verdict = pipeline()
    after = published_state()
    expect("2. unknown vehicle is blocked, published unchanged",
           code == 1 and "BLOCKED: dbt build failed" in verdict and "fact_pings_vehicle_key" in verdict
           and after == good, verdict + f"\n    published: {after}")

    stale = (datetime.now(UTC) - timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:00Z")
    generate("--anchor", stale)
    code, verdict = pipeline()
    after = published_state()
    expect("3. stale sample is blocked by freshness, published unchanged",
           code == 1 and "BLOCKED: source freshness failed" in verdict and after == good,
           verdict + f"\n    published: {after}")

    generate()
    code, verdict = pipeline()
    after = published_state()
    expect("4. normal sample is published again",
           code == 0 and after[0] == good[0] + 1 and after[1:] == good[1:], verdict + f"\n    published: {after}")

    print(json.dumps({"checks": 4, "failed": failures}))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())

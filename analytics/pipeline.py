"""Build, test and publish the analytics models. Nothing is published unless every check passes.

  1. dbt source freshness  the raw pings must be recent (error if the newest is over 24 h old)
  2. dbt build             builds every model into the "build" schema and runs every test
  3. publish               in one transaction, replaces the tables in the "published"
                           schema with the new build and adds a row to published.publish_log

If step 1 or 2 fails, step 3 does not run and "published" keeps the last good version.
Readers only ever use "published", so they see either the old or the new tables, never
a half-built or failing set.

  python analytics/pipeline.py                     # the sample in analytics/data
  python analytics/pipeline.py --data-dir DIR --db FILE

Exit code 0 = published, 1 = blocked (the reason is printed).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb

ANALYTICS = Path(__file__).resolve().parent
PUBLISHED_TABLES = [
    "fact_pings",
    "fact_trips",
    "dim_vehicle",
    "dim_cell",
    "agg_cell_minute_stats",
    "stg_pings_rejected",
]


def dbt(*args: str, env: dict[str, str]) -> int:
    executable = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    return subprocess.run([str(executable), *args], cwd=ANALYTICS, env=env).returncode


def failed_checks(results_file: Path) -> list[str]:
    """Names of the dbt nodes (tests, models or sources) that did not pass."""
    if not results_file.exists():
        return ["(no results written)"]
    results = json.loads(results_file.read_text(encoding="utf-8"))["results"]

    def name(unique_id: str) -> str:
        # generic test: test.project.name.hash; singular test (data_tests/*.sql): test.project.name;
        # model.project.name; source.project.src.table
        kind, _, *rest = unique_id.split(".")
        return ".".join(rest[:-1] if kind == "test" and len(rest) > 1 else rest)

    return [
        f"{name(r['unique_id'])}: {r['status']}"
        + (f" ({r['failures']} rows)" if r.get("failures") else "")
        for r in results
        if r["status"] not in ("success", "pass", "warn", "skipped")
    ]


def publish(db_file: Path, data_dir: Path) -> dict[str, int]:
    manifest = json.loads((data_dir / "manifest.json").read_text(encoding="utf-8"))
    con = duckdb.connect(str(db_file))
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute("CREATE SCHEMA IF NOT EXISTS published")
        counts = {}
        for table in PUBLISHED_TABLES:
            con.execute(f"CREATE OR REPLACE TABLE published.{table} AS SELECT * FROM build.{table}")
            counts[table] = con.execute(f"SELECT count(*) FROM published.{table}").fetchone()[0]
        con.execute(
            "CREATE TABLE IF NOT EXISTS published.publish_log "
            "(published_at TIMESTAMPTZ, sample_seed BIGINT, sample_day_start VARCHAR, row_counts VARCHAR)"
        )
        con.execute(
            "INSERT INTO published.publish_log VALUES (?, ?, ?, ?)",
            [datetime.now(UTC), manifest["seed"], manifest["day_start"], json.dumps(counts)],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=ANALYTICS / "data")
    parser.add_argument("--db", type=Path, default=ANALYTICS / "target" / "geopulse.duckdb")
    args = parser.parse_args()
    data_dir, db_file = args.data_dir.resolve(), args.db.resolve()
    db_file.parent.mkdir(parents=True, exist_ok=True)

    env = dict(os.environ)
    env.update(
        DBT_PROFILES_DIR=str(ANALYTICS),
        GEOPULSE_SAMPLE_DIR=data_dir.as_posix(),
        GEOPULSE_DUCKDB_PATH=db_file.as_posix(),
    )

    print("== 1. source freshness", flush=True)
    if dbt("source", "freshness", env=env) != 0:
        print("BLOCKED: source freshness failed:", *failed_checks(ANALYTICS / "target" / "sources.json"), sep="\n  ")
        return 1

    print("== 2. build and test", flush=True)
    if dbt("build", env=env) != 0:
        print("BLOCKED: dbt build failed:", *failed_checks(ANALYTICS / "target" / "run_results.json"), sep="\n  ")
        return 1

    print("== 3. publish", flush=True)
    counts = publish(db_file, data_dir)
    print("PUBLISHED:", json.dumps(counts))
    return 0


if __name__ == "__main__":
    sys.exit(main())

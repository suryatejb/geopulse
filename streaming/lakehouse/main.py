"""Upgrade 1, the lakehouse at scale: generate, tune and measure, prove the features.

  python -m streaming.lakehouse.main all --vehicles 10000 --days 7 --interval 5 --baseline-files 20000
  python -m streaming.lakehouse.main experiments ...   (generate, baseline, tuning steps)
  python -m streaming.lakehouse.main features|wap ...

Uses the lake's Spark session (streaming/lake_session.py): the same catalog settings
as the EKS jobs (Glue on AWS; moto locally). Set ATHENA_WORKGROUP to also run the query
set on Athena.

Every result is printed as one JSON line and appended to the lakehouse_results table.
Each step looks there, and at the experiment table's tags, before running, so a run
that stopped (a Spot interruption) continues where it left off when started again.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession

from streaming.lake_session import create_lake_spark_session, lake_namespace, lake_table
from streaming.lakehouse import features, layout, wap
from streaming.lakehouse.generator import ScaleSpec
from streaming.lakehouse.queries import Athena, QueryParams, choose_params, query_set, run_on_spark

RESULTS_TABLE = "lakehouse_results"


class Results:
    def __init__(self, spark: SparkSession, run_id: str) -> None:
        self.spark, self.run_id, self.table = spark, run_id, lake_table(RESULTS_TABLE)
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.table} (run_id STRING, recorded_at TIMESTAMP, kind STRING, "
            "step STRING, name STRING, engine STRING, data STRING) USING iceberg "
            "TBLPROPERTIES ('format-version' = '2')"
        )

    def add(self, kind: str, step: str, name: str = "", engine: str = "", **data) -> dict:
        record = {"kind": kind, "step": step, "name": name, "engine": engine, **data}
        print(json.dumps(record, default=str), flush=True)
        self.spark.createDataFrame(
            [(self.run_id, datetime.now(timezone.utc), kind, step, name, engine, json.dumps(data, default=str))],
            "run_id string, recorded_at timestamp, kind string, step string, name string, engine string, data string",
        ).writeTo(self.table).append()
        return record

    def has(self, kind: str, step: str, engine: str = "") -> bool:
        return self.spark.sql(
            f"SELECT count(*) FROM {self.table} WHERE run_id = '{self.run_id}' AND kind = '{kind}' "
            f"AND step = '{step}' AND engine = '{engine}'"
        ).first()[0] > 0

    def get(self, kind: str, step: str, engine: str = "") -> dict | None:
        row = self.spark.sql(
            f"SELECT data FROM {self.table} WHERE run_id = '{self.run_id}' AND kind = '{kind}' "
            f"AND step = '{step}' AND engine = '{engine}' ORDER BY recorded_at DESC LIMIT 1"
        ).first()
        return json.loads(row.data) if row else None


def _has_tag(spark: SparkSession, table: str, name: str) -> bool:
    try:
        return spark.sql(f"SELECT count(*) FROM {table}.refs WHERE name = '{name}'").first()[0] > 0
    except Exception:  # noqa: BLE001 - no table yet
        return False


def _params(spark: SparkSession, results: Results, table: str, spec: ScaleSpec) -> QueryParams:
    saved = results.get("params", "baseline")
    if saved:
        return QueryParams(saved["vehicle_id"], date.fromisoformat(saved["day"]), saved["hour"], saved["h3_cell"])
    p = choose_params(spark, table, spec.start_date, spec.days)
    results.add("params", "baseline", vehicle_id=p.vehicle_id, day=p.day.isoformat(), hour=p.hour, h3_cell=p.h3_cell)
    return p


def experiments(spark: SparkSession, spec: ScaleSpec, results: Results, args) -> None:
    table = layout.experiment_table()
    athena = None
    if os.getenv("ATHENA_WORKGROUP"):
        athena = Athena(os.environ["ATHENA_WORKGROUP"], lake_namespace(), os.environ["AWS_REGION"])
    # Every step must give the baseline's answers; after a restart they come from the
    # results table.
    saved = results.get("queries", "baseline", "spark")
    reference: dict[str, list] = {q: m["result"] for q, m in (saved or {}).get("queries", {}).items()}
    for step in layout.STEPS:
        tag = f"step_{step.number}_{step.name}"
        if not _has_tag(spark, table, tag):
            started = time.perf_counter()
            if step.name == "baseline":
                layout.create_naive_table(spark, table)
                layout.write_baseline(spark, spec, table, args.baseline_files)
                layout.tag(spark, table, step)
                outcome = {"rows_expected_about": spec.expected_rows()}
            else:
                outcome = layout.apply_step(spark, table, step)
            results.add("step", step.name, engine="spark", change=step.change,
                        seconds=round(time.perf_counter() - started, 1), outcome=outcome,
                        table=layout.table_stats(spark, table))
        p = _params(spark, results, table, spec)
        engines = [("spark", table)] + ([("athena", layout.EXPERIMENT_TABLE)] if athena else [])
        for engine, name in engines:
            if results.has("queries", step.name, engine):
                continue
            measured = {}
            for query, sql in query_set(name, p).items():
                if engine == "spark":
                    measured[query] = run_on_spark(spark, sql, args.repeats)
                else:
                    measured[query] = athena.run(sql, args.athena_repeats)
            if engine == "spark":
                for query, m in measured.items():
                    reference.setdefault(query, m["result"])
                    m["same_answer_as_baseline"] = m["result"] == reference[query]
            results.add("queries", step.name, engine=engine, queries=measured)


def run_features(spark: SparkSession, spec: ScaleSpec, results: Results) -> None:
    if results.has("features", "all"):
        return
    source = layout.experiment_table()
    p = _params(spark, results, source, spec)
    new_day = spec.start_date + timedelta(days=2)
    new_day_sql = f"SELECT * FROM {source} WHERE event_day = DATE '{new_day.isoformat()}'"
    proofs = features.run_all(spark, source, spec.start_date, new_day_sql, p.vehicle_id)
    results.add("features", "all", proofs=proofs, passed=all(x["passed"] for x in proofs))


def run_wap(spark: SparkSession, spec: ScaleSpec, results: Results) -> None:
    if results.has("wap", "all"):
        return
    raw = spark.table(layout.experiment_table())
    table = wap.ensure_clean_table(spark)
    d0, d1, d2 = (spec.start_date + timedelta(days=i) for i in range(3))
    good = wap.publish_day(spark, raw, d2, "r1")
    blocked = wap.publish_day(spark, raw, d0, "r1", bug="skip_dedup")
    outside_files = {r.file_path for r in spark.sql(f"SELECT file_path FROM {table}.files").collect()}
    first = wap.backfill(spark, raw, d0, d1, "b1")
    sums_first = wap.day_checksums(spark, table, d0, d1)
    second = wap.backfill(spark, raw, d0, d1, "b2")
    sums_second = wap.day_checksums(spark, table, d0, d1)
    d2_files_now = {
        r._file for r in spark.sql(
            f"SELECT DISTINCT _file FROM {table} WHERE event_day = DATE '{d2.isoformat()}'").collect()
    }
    results.add(
        "wap", "all",
        good_publish=good, blocked_publish=blocked,
        backfill_runs=[[r["day"], r["published"]] for r in first + second],
        checksums_first=sums_first, checksums_second=sums_second,
        backfill_identical=sums_first == sums_second and len(sums_first) == 2,
        day_outside_range_untouched=d2_files_now <= outside_files and len(d2_files_now) > 0,
        passed=good["published"] and not blocked["published"] and blocked["main_unchanged"]
        and all(r["published"] for r in first + second) and sums_first == sums_second,
    )


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["all", "experiments", "features", "wap"])
    parser.add_argument("--vehicles", type=int, required=True)
    parser.add_argument("--days", type=int, required=True)
    parser.add_argument("--interval", type=int, default=5, help="seconds between pings while driving")
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 3, 2))
    parser.add_argument("--baseline-files", type=int, required=True)
    parser.add_argument("--repeats", type=int, default=3, help="runs of each query on Spark (the median is kept)")
    parser.add_argument("--athena-repeats", type=int, default=1,
                        help="runs of each query on Athena (each run is billed by the data it scans)")
    parser.add_argument("--run-id", default="run1")
    return parser.parse_args()


def main() -> None:
    args = _arguments()
    spec = ScaleSpec(vehicles=args.vehicles, days=args.days, start_date=args.start_date,
                     ping_interval_seconds=args.interval)
    if args.days < 3:
        raise ValueError("--days must be at least 3 (the proofs use three different days)")
    spark = create_lake_spark_session("geopulse-lakehouse")
    try:
        results = Results(spark, args.run_id)
        if args.command in ("all", "experiments"):
            experiments(spark, spec, results, args)
        if args.command in ("all", "features"):
            run_features(spark, spec, results)
        if args.command in ("all", "wap"):
            run_wap(spark, spec, results)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

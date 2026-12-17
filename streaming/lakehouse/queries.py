"""The fixed query set, and how each query is measured on Spark and on Athena.

Five questions someone would really ask of the archive. Each is one SQL text that both
Spark and Athena (Trino) accept, so both engines answer exactly the same question:

  vehicle_window   one vehicle's pings over two hours
  cell_hour        per-cell statistics for one hour (all cells)
  daily_totals     pings, vehicles and average speed per day (the whole table)
  vehicle_trips    one vehicle's trips on one day (a new trip after a 5-minute gap,
                   the upgrade 2 rule)
  cell_day         one cell's traffic over one day

Spark: each query runs `repeats` times; the median time is kept, with the files Iceberg
planned and skipped and the bytes it planned to read (Iceberg's scan metrics, from the
last run). Athena: the same, with Athena's own engine time and bytes scanned; Athena
does not report files read.
"""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class QueryParams:
    vehicle_id: str
    day: date
    hour: int
    h3_cell: str

    def ts(self, hours: float = 0) -> str:
        start = datetime(self.day.year, self.day.month, self.day.day, tzinfo=timezone.utc)
        return (start + timedelta(hours=hours)).strftime("TIMESTAMP '%Y-%m-%d %H:%M:%S UTC'")


def query_set(table: str, p: QueryParams) -> dict[str, str]:
    day_start, day_end = p.ts(0), p.ts(24)
    return {
        "vehicle_window": f"""
            SELECT count(*) AS pings, round(avg(speed_kmh), 6) AS average_speed_kmh,
                   min(recorded_at) AS first_ping, max(recorded_at) AS last_ping
            FROM {table}
            WHERE vehicle_id = '{p.vehicle_id}'
              AND recorded_at >= {p.ts(p.hour)} AND recorded_at < {p.ts(p.hour + 2)}""",
        "cell_hour": f"""
            SELECT count(*) AS cells, sum(pings) AS pings, max(vehicles) AS busiest_cell_vehicles
            FROM (
                SELECT h3_cell, count(*) AS pings, count(DISTINCT vehicle_id) AS vehicles
                FROM {table}
                WHERE recorded_at >= {p.ts(p.hour)} AND recorded_at < {p.ts(p.hour + 1)}
                GROUP BY h3_cell
            ) AS per_cell""",
        "daily_totals": f"""
            SELECT event_day, count(*) AS pings, count(DISTINCT vehicle_id) AS vehicles,
                   round(avg(speed_kmh), 6) AS average_speed_kmh
            FROM {table}
            GROUP BY event_day
            ORDER BY event_day""",
        "vehicle_trips": f"""
            SELECT count(*) AS trips
            FROM (
                SELECT recorded_at,
                       lag(recorded_at) OVER (ORDER BY recorded_at, sequence_number) AS previous
                FROM {table}
                WHERE vehicle_id = '{p.vehicle_id}'
                  AND recorded_at >= {day_start} AND recorded_at < {day_end}
            ) AS ordered
            WHERE previous IS NULL OR recorded_at > previous + INTERVAL '5' MINUTE""",
        "cell_day": f"""
            SELECT count(*) AS pings, count(DISTINCT vehicle_id) AS vehicles,
                   round(avg(speed_kmh), 6) AS average_speed_kmh
            FROM {table}
            WHERE h3_cell = '{p.h3_cell}'
              AND recorded_at >= {day_start} AND recorded_at < {day_end}""",
    }


def choose_params(spark: SparkSession, table: str, first_day: date, days: int) -> QueryParams:
    """Fixed choices: a middle day, 17:00 UTC, vehicle 42 (or the last one), and that
    day's busiest cell, found once and then reused for every step."""
    day = first_day + timedelta(days=min(2, days - 1))
    vehicle = spark.sql(f"SELECT max(vehicle_id) AS v FROM {table} WHERE vehicle_id <= 'vehicle-00042'").first().v
    p = QueryParams(vehicle_id=vehicle, day=day, hour=17, h3_cell="")
    cell = spark.sql(
        f"SELECT h3_cell FROM {table} WHERE recorded_at >= {p.ts(0)} AND recorded_at < {p.ts(24)} "
        "GROUP BY h3_cell ORDER BY count(*) DESC, h3_cell LIMIT 1"
    ).first().h3_cell
    return QueryParams(vehicle_id=vehicle, day=day, hour=17, h3_cell=cell)


# Iceberg's Spark scan metrics (names as Iceberg 1.12 reports them).
_SCAN_METRICS = ("resultDataFiles", "skippedDataFiles", "totalDataFileSize", "scannedDataManifests",
                 "skippedDataManifests")


def _scan_metrics(df) -> dict[str, int]:
    """Sums Iceberg's metrics over every scan in the executed plan (walking into
    adaptive query stages). A query Iceberg answers from metadata alone has no scan."""
    found = {name: 0 for name in _SCAN_METRICS}
    nodes = [df._jdf.queryExecution().executedPlan()]
    while nodes:
        node = nodes.pop()
        name = node.getClass().getSimpleName()
        if name == "AdaptiveSparkPlanExec":
            nodes.append(node.executedPlan())
        elif "QueryStageExec" in name:
            nodes.append(node.plan())
        if "BatchScan" in name:
            metrics = node.metrics()
            for metric in _SCAN_METRICS:
                if metrics.contains(metric):
                    found[metric] += int(metrics.apply(metric).value())
        children = node.children()
        nodes.extend(children.apply(i) for i in range(children.size()))
    return found


def _normalize(rows: list) -> list[tuple]:
    def value(v):
        if isinstance(v, float):
            return round(v, 6)
        if isinstance(v, datetime):
            return round(v.timestamp(), 3)
        if isinstance(v, date):
            return v.isoformat()
        return v

    return [tuple(value(v) for v in row) for row in rows]


def run_on_spark(spark: SparkSession, sql: str, repeats: int) -> dict:
    seconds, metrics, rows = [], {}, []
    for _ in range(repeats):
        started = time.perf_counter()
        df = spark.sql(sql)
        rows = df.collect()
        seconds.append(time.perf_counter() - started)
        metrics = _scan_metrics(df)
    return {
        "engine": "spark",
        "seconds": round(statistics.median(seconds), 3),
        "all_seconds": [round(s, 3) for s in seconds],
        "files_read": metrics.get("resultDataFiles"),
        "files_skipped": metrics.get("skippedDataFiles"),
        "bytes_planned": metrics.get("totalDataFileSize"),
        "result": _normalize([tuple(r) for r in rows]),
    }


class Athena:
    """Runs SQL in one Athena workgroup; the workgroup enforces the scan limit."""

    def __init__(self, workgroup: str, database: str, region: str) -> None:
        import boto3  # only on the at-scale machine

        self.client = boto3.client("athena", region_name=region)
        self.workgroup, self.database = workgroup, database

    def run(self, sql: str, repeats: int, poll_seconds: float = 1.0) -> dict:
        engine_ms, scanned, rows = [], [], []
        for _ in range(repeats):
            qid = self.client.start_query_execution(
                QueryString=sql,
                QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": self.database},
                WorkGroup=self.workgroup,
            )["QueryExecutionId"]
            while True:
                execution = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
                state = execution["Status"]["State"]
                if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                    break
                time.sleep(poll_seconds)
            if state != "SUCCEEDED":
                reason = execution["Status"].get("StateChangeReason", "")
                return {"engine": "athena", "error": f"{state}: {reason}"[:500]}
            stats = execution["Statistics"]
            engine_ms.append(stats["EngineExecutionTimeInMillis"])
            scanned.append(stats["DataScannedInBytes"])
            result = self.client.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
            rows = [tuple(c.get("VarCharValue") for c in r["Data"]) for r in result[1:]]
        return {
            "engine": "athena",
            "seconds": round(statistics.median(engine_ms) / 1000, 3),
            "all_seconds": [round(ms / 1000, 3) for ms in engine_ms],
            "bytes_scanned": int(statistics.median(scanned)),
            "result_text": rows,
        }

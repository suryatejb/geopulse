import argparse
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from streaming.batch_analytics import (
    busiest_cells,
    cell_minute_stats,
    hourly_traffic_heatmap,
)
from streaming.lake_archive import METADATA_PROPERTIES, raw_pings_table
from streaming.lake_session import create_lake_spark_session, lake_table


BATCH_REPORTS = "batch_reports"
CELL_MINUTE_STATS = "cell_minute_stats"
MAX_REPORT_DAYS = 30
MAX_BUSY_CELLS = 100


def build_batch_reports(
    events: DataFrame,
    *,
    start_date: date,
    end_date: date,
    busiest_limit: int = 10,
) -> DataFrame:
    if not 1 <= busiest_limit <= MAX_BUSY_CELLS:
        raise ValueError(f"busiest_limit must be between 1 and {MAX_BUSY_CELLS}")

    report_start = F.lit(start_date.isoformat()).cast("date")
    report_end = F.lit(end_date.isoformat()).cast("date")
    busiest = (
        busiest_cells(
            events,
            start_date=start_date,
            end_date=end_date,
            limit=busiest_limit,
        )
        .withColumn("report_start_date", report_start)
        .withColumn("report_end_date", report_end)
        .withColumn("analysis_type", F.lit("busiest_cells"))
        .withColumn("event_hour_utc", F.lit(None).cast("int"))
        .withColumn("average_speed_kmh", F.lit(None).cast("double"))
        .select(
            "report_start_date",
            "report_end_date",
            "analysis_type",
            "h3_cell",
            "event_hour_utc",
            "ping_count",
            "average_speed_kmh",
        )
    )
    heatmap = (
        hourly_traffic_heatmap(events, start_date=start_date, end_date=end_date)
        .withColumn("report_start_date", report_start)
        .withColumn("report_end_date", report_end)
        .withColumn("analysis_type", F.lit("hourly_traffic_heatmap"))
        .select(
            "report_start_date",
            "report_end_date",
            "analysis_type",
            "h3_cell",
            "event_hour_utc",
            "ping_count",
            "average_speed_kmh",
        )
    )
    return busiest.unionByName(heatmap)


def ensure_batch_reports_table(spark: SparkSession) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {lake_table(BATCH_REPORTS)} (
            report_start_date DATE,
            report_end_date DATE,
            analysis_type STRING,
            h3_cell STRING,
            event_hour_utc INT,
            ping_count BIGINT,
            average_speed_kmh DOUBLE
        )
        USING iceberg
        PARTITIONED BY (report_end_date)
        TBLPROPERTIES ('format-version' = '2', {METADATA_PROPERTIES})
        """
    )


def write_batch_reports(reports: DataFrame) -> None:
    reports.writeTo(lake_table(BATCH_REPORTS)).overwritePartitions()


def ensure_cell_minute_table(spark: SparkSession) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {lake_table(CELL_MINUTE_STATS)} (
            event_day DATE,
            minute_start TIMESTAMP,
            h3_cell STRING,
            vehicle_count BIGINT,
            average_speed_kmh DOUBLE,
            ping_count BIGINT,
            late_pings BIGINT,
            borderline_pings BIGINT,
            on_time_vehicle_count BIGINT,
            on_time_average_speed_kmh DOUBLE
        )
        USING iceberg
        PARTITIONED BY (event_day)
        TBLPROPERTIES ('format-version' = '2', {METADATA_PROPERTIES})
        """
    )


def write_cell_minute_stats(stats: DataFrame) -> None:
    # Replaces only the days this run covers, so a re-run gives the same result.
    stats.writeTo(lake_table(CELL_MINUTE_STATS)).overwritePartitions()


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run bounded batch analytics on the lake.")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--end-date", type=date.fromisoformat)
    parser.add_argument("--busiest-limit", type=int, default=10)
    return parser.parse_args()


def main() -> None:
    args = _arguments()
    if not 1 <= args.days <= MAX_REPORT_DAYS:
        raise ValueError(f"days must be between 1 and {MAX_REPORT_DAYS}")
    end_date = args.end_date or (datetime.now(timezone.utc).date() - timedelta(days=1))
    start_date = end_date - timedelta(days=args.days - 1)

    spark = create_lake_spark_session("geopulse-nightly-batch-analytics")
    try:
        events = spark.read.format("iceberg").load(raw_pings_table())
        reports = build_batch_reports(
            events,
            start_date=start_date,
            end_date=end_date,
            busiest_limit=args.busiest_limit,
        )
        ensure_batch_reports_table(spark)
        write_batch_reports(reports)
        ensure_cell_minute_table(spark)
        write_cell_minute_stats(
            cell_minute_stats(events, start_date=start_date, end_date=end_date)
        )
    finally:
        spark.stop()
    print(
        f"Batch report written: start_date={start_date} end_date={end_date} "
        f"busiest_limit={args.busiest_limit} tables={BATCH_REPORTS},{CELL_MINUTE_STATS}"
    )


if __name__ == "__main__":
    main()

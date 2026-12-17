"""Small proofs of Iceberg features, on their own copy of two days of the data.

Each proof returns its evidence and a list of checks; a failed check is reported, not
hidden. The copy (pings_features) is partitioned like the tuned table.

  schema_evolution     add a column, rename one: old files are read by column ID, so
                       old rows keep their values under the new name
  partition_evolution  change the partition spec: old files keep the old spec, new
                       writes use the new one, nothing is rewritten, queries see both
  time_travel          query the table as it was at an earlier snapshot
  merge_upsert         MERGE corrected pings (update) and late ones (insert)
  branches_and_tags    write to a branch without changing main; a tag keeps a version
  row_level_delete     delete one vehicle on request; show the rows are still in old
                       snapshots, still in files while a tag holds them, and gone from
                       every file once the tag is dropped and snapshots expire
"""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from streaming.lake_archive import METADATA_PROPERTIES
from streaming.lake_session import CATALOG, lake_table
from streaming.lakehouse.layout import BUCKETS, _table_name

FEATURES_TABLE = "pings_features"
DELETED_VEHICLE = "vehicle-00007"


class Proof:
    def __init__(self, name: str) -> None:
        self.name, self.evidence, self.checks = name, {}, []

    def check(self, description: str, ok: bool) -> None:
        self.checks.append({"check": description, "ok": bool(ok)})

    def result(self) -> dict:
        return {"proof": self.name, "passed": all(c["ok"] for c in self.checks),
                "checks": self.checks, "evidence": self.evidence}


def _count(spark: SparkSession, sql: str) -> int:
    return spark.sql(sql).first()[0]


def _current_snapshot(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]


def create_features_table(spark: SparkSession, source: str, first_day, days: int = 2) -> str:
    table = lake_table(FEATURES_TABLE)
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"""
        CREATE TABLE {table}
        USING iceberg
        PARTITIONED BY (days(recorded_at), bucket({BUCKETS}, vehicle_id))
        TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write',
                       'write.update.mode' = 'copy-on-write', 'write.merge.mode' = 'copy-on-write',
                       {METADATA_PROPERTIES})
        AS SELECT * FROM {source}
        WHERE event_day >= DATE '{first_day.isoformat()}'
          AND event_day < date_add(DATE '{first_day.isoformat()}', {days})
        """
    )
    return table


def schema_evolution(spark: SparkSession, table: str) -> dict:
    p = Proof("schema_evolution")
    before = spark.sql(f"SELECT count(*) AS n, sum(speed_kmh) AS s FROM {table}").first()
    files_before = _count(spark, f"SELECT count(*) FROM {table}.files")
    spark.sql(f"ALTER TABLE {table} ADD COLUMN heading_degrees DOUBLE")
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN speed_kmh TO speed_reported_kmh")
    after = spark.sql(
        f"SELECT count(*) AS n, sum(speed_reported_kmh) AS s, count(heading_degrees) AS headings FROM {table}"
    ).first()
    files_after = _count(spark, f"SELECT count(*) FROM {table}.files")
    p.evidence.update(rows=before.n, files_before=files_before, files_after=files_after,
                      speed_sum_before=before.s, speed_sum_after_rename=after.s)
    p.check("old rows readable under the new column name, same values", after.n == before.n and after.s == before.s)
    p.check("the added column is empty for old rows", after.headings == 0)
    p.check("no data file was rewritten", files_after == files_before)
    # Put the name back, so the other proofs use the usual columns.
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN speed_reported_kmh TO speed_kmh")
    return p.result()


def partition_evolution(spark: SparkSession, table: str, new_rows_sql: str) -> dict:
    p = Proof("partition_evolution")
    old_files = {r.file_path for r in spark.sql(f"SELECT file_path FROM {table}.files").collect()}
    rows_before = _count(spark, f"SELECT count(*) FROM {table}")
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD vehicle_id_bucket WITH bucket(4, vehicle_id)")
    # The new rows get the table's current columns (the schema proof added one).
    columns = spark.table(table).columns
    source = spark.sql(new_rows_sql)
    added = source.select(*[c if c in source.columns else F.lit(None).cast(
        spark.table(table).schema[c].dataType).alias(c) for c in columns])
    n_added = added.count()
    added.writeTo(table).append()
    files = spark.sql(f"SELECT file_path, spec_id FROM {table}.files").collect()
    specs = {}
    for f in files:
        specs.setdefault(f.spec_id, 0)
        specs[f.spec_id] += 1
    still_there = old_files <= {f.file_path for f in files}
    new_spec_files = [f for f in files if f.file_path not in old_files]
    rows_after = _count(spark, f"SELECT count(*) FROM {table}")
    p.evidence.update(files_per_spec=specs, rows_before=rows_before, rows_added=n_added, rows_after=rows_after)
    p.check("old files kept as they were (none rewritten)", still_there)
    p.check("new files written with the new spec", len(new_spec_files) > 0
            and {f.spec_id for f in new_spec_files} == {max(specs)})
    p.check("queries see both old and new data", rows_after == rows_before + n_added)
    return p.result()


def time_travel(spark: SparkSession, table: str) -> dict:
    p = Proof("time_travel")
    snapshot = _current_snapshot(spark, table)
    # Spark formats the commit time itself (session time zone UTC): a Python datetime
    # would come back in the laptop's local time and point at the wrong moment.
    stamp = spark.sql(
        f"SELECT date_format(committed_at, 'yyyy-MM-dd HH:mm:ss.SSS') FROM {table}.snapshots "
        f"WHERE snapshot_id = {snapshot}"
    ).first()[0]
    rows = _count(spark, f"SELECT count(*) FROM {table}")
    spark.sql(f"DELETE FROM {table} WHERE speed_kmh > 300")  # remove the invalid rows
    now = _count(spark, f"SELECT count(*) FROM {table}")
    by_id = _count(spark, f"SELECT count(*) FROM {table} VERSION AS OF {snapshot}")
    by_time = _count(spark, f"SELECT count(*) FROM {table} TIMESTAMP AS OF '{stamp}'")
    p.evidence.update(rows_then=rows, rows_now=now, by_snapshot_id=by_id, by_timestamp=by_time)
    p.check("the table changed", now < rows)
    p.check("the earlier snapshot still answers as before (by ID and by time)", by_id == rows and by_time == rows)
    return p.result()


def branches_and_tags(spark: SparkSession, table: str) -> dict:
    p = Proof("branches_and_tags")
    main_rows = _count(spark, f"SELECT count(*) FROM {table}")
    spark.sql(f"ALTER TABLE {table} CREATE TAG before_merge")
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH experiment")
    spark.sql(f"INSERT INTO {table}.branch_experiment SELECT * FROM {table} LIMIT 100")
    on_branch = _count(spark, f"SELECT count(*) FROM {table} VERSION AS OF 'experiment'")
    on_main = _count(spark, f"SELECT count(*) FROM {table}")
    refs = {r.name: r.type for r in spark.sql(f"SELECT name, type FROM {table}.refs").collect()}
    spark.sql(f"ALTER TABLE {table} DROP BRANCH experiment")
    p.evidence.update(main_rows=main_rows, branch_rows=on_branch, refs=refs)
    p.check("a write to the branch is visible on the branch", on_branch == main_rows + 100)
    p.check("main is unchanged by the branch write", on_main == main_rows)
    p.check("the tag exists", refs.get("before_merge") == "TAG")
    return p.result()


def merge_upsert(spark: SparkSession, table: str, vehicle: str) -> dict:
    """Corrected pings (speed recalibrated by +1 km/h) for one vehicle's first 500,
    plus 50 late pings with new sequence numbers."""
    p = Proof("merge_upsert")
    rows_before = _count(spark, f"SELECT count(*) FROM {table}")
    source = spark.sql(
        f"""
        SELECT * FROM (
            SELECT *, row_number() OVER (PARTITION BY source_topic, vehicle_id, sequence_number
                                         ORDER BY kafka_timestamp) AS copy
            FROM {table} WHERE vehicle_id = '{vehicle}'
        ) WHERE copy = 1 ORDER BY sequence_number LIMIT 500
        """
    ).drop("copy")
    corrected = source.withColumn("speed_kmh", F.col("speed_kmh") + 1.0)
    late = source.limit(50).withColumn("sequence_number", F.col("sequence_number") + 1_000_000_000)
    # Freeze the 550 rows: a lazy query over the same table would be re-read after the
    # MERGE and no longer describe the corrections that were sent.
    lazy = corrected.unionByName(late)
    updates = spark.createDataFrame(lazy.collect(), lazy.schema)
    targets = _count(
        spark,
        f"SELECT count(*) FROM {table} t WHERE vehicle_id = '{vehicle}' AND sequence_number IN "
        f"({','.join(str(r.sequence_number) for r in source.select('sequence_number').collect())})",
    )
    updates.createOrReplaceTempView("ping_corrections")
    spark.sql(
        f"""
        MERGE INTO {table} t USING ping_corrections s
        ON t.source_topic = s.source_topic AND t.vehicle_id = s.vehicle_id
           AND t.sequence_number = s.sequence_number
        WHEN MATCHED THEN UPDATE SET t.speed_kmh = s.speed_kmh
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows_after = _count(spark, f"SELECT count(*) FROM {table}")
    snapshot = spark.sql(f"SELECT summary FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    corrected_now = _count(
        spark,
        f"SELECT count(*) FROM {table} t JOIN ping_corrections s ON t.vehicle_id = s.vehicle_id "
        "AND t.sequence_number = s.sequence_number AND t.speed_kmh = s.speed_kmh",
    )
    spark.catalog.dropTempView("ping_corrections")
    p.evidence.update(rows_before=rows_before, rows_after=rows_after, matched_rows=targets,
                      snapshot_summary={k: snapshot.get(k) for k in ("added-records", "deleted-records",
                                                                     "total-records")})
    p.check("50 late pings inserted, nothing else added", rows_after == rows_before + 50)
    p.check("every matched row (both copies of a retried ping) and every insert has the new value",
            corrected_now == targets + 50)
    return p.result()


def _rows_in_files(spark: SparkSession, table: str, vehicle: str) -> int:
    """Rows for the vehicle in every Parquet file under the table's data folder,
    read directly from storage, not through Iceberg's list of current files."""
    location = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("col_name = 'Location'").first().data_type
    data = location.rstrip("/").replace("s3://", "s3a://", 1) + "/data"
    raw = spark.read.option("recursiveFileLookup", "true").option("pathGlobFilter", "*.parquet").parquet(data)
    return raw.where(F.col("vehicle_id") == vehicle).count()


def row_level_delete(spark: SparkSession, table: str, vehicle: str = DELETED_VEHICLE) -> dict:
    p = Proof("row_level_delete")
    present = _count(spark, f"SELECT count(*) FROM {table} WHERE vehicle_id = '{vehicle}'")
    before_delete = _current_snapshot(spark, table)
    spark.sql(f"DELETE FROM {table} WHERE vehicle_id = '{vehicle}'")
    gone_now = _count(spark, f"SELECT count(*) FROM {table} WHERE vehicle_id = '{vehicle}'")
    in_old_snapshot = _count(
        spark, f"SELECT count(*) FROM {table} VERSION AS OF {before_delete} WHERE vehicle_id = '{vehicle}'")

    def expire() -> dict:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        return spark.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{_table_name(table)}', "
            f"older_than => TIMESTAMP '{now}', retain_last => 1)"
        ).first().asDict()

    first_expiry = expire()
    in_files_while_tagged = _rows_in_files(spark, table, vehicle)
    refs = [r.name for r in spark.sql(f"SELECT name FROM {table}.refs WHERE type = 'TAG'").collect()]
    for name in refs:
        spark.sql(f"ALTER TABLE {table} DROP TAG {name}")
    second_expiry = expire()
    in_files_after = _rows_in_files(spark, table, vehicle)
    try:
        spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF {before_delete}").first()
        old_snapshot_readable = True
    except Exception:  # noqa: BLE001 - the expired snapshot must be unreadable
        old_snapshot_readable = False
    p.evidence.update(rows_before=present, rows_after_delete=gone_now, rows_in_old_snapshot=in_old_snapshot,
                      rows_in_files_while_a_tag_held_them=in_files_while_tagged, tags_dropped=refs,
                      rows_in_files_after_expiry=in_files_after,
                      first_expiry=first_expiry, second_expiry=second_expiry)
    p.check("the vehicle had rows", present > 0)
    p.check("the delete removes them from the current table", gone_now == 0)
    p.check("an earlier snapshot still holds them (time travel)", in_old_snapshot == present)
    p.check("a tag keeps them in storage even after expiry", in_files_while_tagged > 0 or not refs)
    p.check("after dropping tags and expiring, no file holds them", in_files_after == 0)
    p.check("the expired snapshot can no longer be read", not old_snapshot_readable)
    return p.result()


def run_all(spark: SparkSession, source: str, first_day, new_day_sql: str, vehicle: str) -> list[dict]:
    table = create_features_table(spark, source, first_day)
    return [
        schema_evolution(spark, table),
        time_travel(spark, table),
        branches_and_tags(spark, table),
        merge_upsert(spark, table, vehicle),
        partition_evolution(spark, table, new_day_sql.format(table=table)),
        row_level_delete(spark, table),
    ]

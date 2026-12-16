"""Proves the lake's permissions before any lake job starts (run by deploy.ps1).

Runs in a pod with the Spark image and the geopulse-lake service account, so it uses
exactly the lake jobs' Java libraries and Pod Identity credentials. It checks:

Allowed (must work):
  1. Glue: read this session's database.
  2. Iceberg round trip in that database: create a table (Glue CreateTable, files under
     this session's lake/ prefix on S3), add a row, read it back, drop the table and
     delete its files, then count the files left at its location (must be 0: Iceberg
     deletes in bulk and only logs a refused delete, so a missing delete permission would
     otherwise go unnoticed until snapshot expiry silently keeps every old file).
  3. S3: write, list and delete a file under the archiver's checkpoint prefix, then
     check that it is gone.
Refused (must fail with "access denied"):
  4. Glue: list the tables of another database ("default").
  5. Glue: create a database.
  6. S3: list the lake/ folder above this session's prefix.
  7. S3: write a file under lake/ outside this session's prefix.
  8. S3: list the live-statistics job's checkpoints (another job's data).

Only "set"/"not set" is printed for the credentials, never a value, and the bucket name
is shown as <data-bucket>. Exit code 0 only if every check behaves as expected.
"""

import os
import re
import secrets
import sys

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession
from pyspark.errors import PySparkException

from streaming.lake_session import CATALOG, lake_catalog_settings, lake_namespace

# A new name each run: files left by an earlier, interrupted run cannot affect the count.
CHECK_TABLE_PREFIX = "permission_check_"
DENIED_MARKERS = ("AccessDenied", "Access Denied", "403", "not authorized", "Forbidden")


def _denied(error: Exception) -> bool:
    text = str(error)
    return any(marker in text for marker in DENIED_MARKERS)


def _short(error: Exception) -> str:
    """One line: the Java exception and its message (not py4j's generic first line)."""
    java = getattr(error, "java_exception", None)
    text = str(java.toString()) if java is not None else str(error).strip()
    text = text.splitlines()[0] if text else type(error).__name__
    bucket = os.environ.get("CHECK_BUCKET", "")
    if bucket:
        text = text.replace(bucket, "<data-bucket>")
    # AWS error messages name the role, whose ARN contains the account ID.
    return re.sub(r"\b\d{12}\b", "<account>", text)[:160]


class Checks:
    def __init__(self) -> None:
        self.ok = True

    def allowed(self, label: str, action) -> None:
        try:
            detail = action()
            print(f"ALLOWED  {label}: OK{f' ({detail})' if detail else ''}")
        except (Py4JJavaError, PySparkException) as error:
            self.ok = False
            print(f"ALLOWED  {label}: FAILED - {_short(error)}")

    def refused(self, label: str, action) -> None:
        try:
            action()
            self.ok = False
            print(f"REFUSED  {label}: FAILED - it was allowed")
        except (Py4JJavaError, PySparkException) as error:
            if _denied(error):
                print(f"REFUSED  {label}: OK (access denied)")
            else:
                self.ok = False
                print(f"REFUSED  {label}: FAILED - unexpected error: {_short(error)}")


def main() -> int:
    checkpoint = os.environ["CHECK_CHECKPOINT_LOCATION"].rstrip("/")
    other_checkpoint = os.environ["CHECK_OTHER_CHECKPOINT"].rstrip("/")
    warehouse = os.environ["ICEBERG_WAREHOUSE"].rstrip("/")
    if not (checkpoint.startswith("s3a://") and warehouse.startswith("s3://")):
        print("CHECK_CHECKPOINT_LOCATION must be s3a:// and ICEBERG_WAREHOUSE s3://")
        return 2
    bucket = warehouse.split("/")[2]
    os.environ["CHECK_BUCKET"] = bucket
    lake_root = f"s3a://{bucket}/{warehouse.split('/')[3]}"  # s3a://<bucket>/lake
    session_prefix = warehouse.split("/", 3)[3]
    namespace = lake_namespace()

    print("Pod Identity credentials endpoint:",
          "set" if os.environ.get("AWS_CONTAINER_CREDENTIALS_FULL_URI") else "not set")
    print("Pod Identity token file:",
          "set" if os.environ.get("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") else "not set")
    print("Access keys in the environment:",
          "present" if os.environ.get("AWS_ACCESS_KEY_ID") else "none")
    print(f"Catalog: {os.environ.get('LAKE_CATALOG', 'hadoop')}, database: {namespace}")
    print(f"Lake prefix: <data-bucket>/{session_prefix}/")
    print(f"Checkpoint prefix: <data-bucket>/{checkpoint.split('/', 3)[3]}/")

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("geopulse-lake-check")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
    )
    for key, value in lake_catalog_settings().items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    checks = Checks()
    table = f"{CATALOG}.{namespace}.{CHECK_TABLE_PREFIX}{secrets.token_hex(4)}"
    try:
        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        path = jvm.org.apache.hadoop.fs.Path

        def fs_for(location: str):
            return path(location).getFileSystem(conf)

        # 1-2. Glue and the lake prefix (Iceberg).
        checks.allowed(
            "Glue: read this session's database",
            lambda: spark.sql(f"DESCRIBE NAMESPACE {CATALOG}.{namespace}").count() and None,
        )

        def files_under(location: str) -> int:
            """Objects under an s3:// or s3a:// location, read through S3A (0 if none)."""
            directory = path("s3a://" + location.split("://", 1)[1].rstrip("/") + "/")
            fs = directory.getFileSystem(conf)
            if not fs.exists(directory):
                return 0
            files, count = fs.listFiles(directory, True), 0
            while files.hasNext():
                files.next()
                count += 1
            return count

        def round_trip() -> str:
            spark.sql(f"CREATE TABLE {table} (id INT, note STRING) USING iceberg")
            spark.sql(f"INSERT INTO {table} VALUES (1, 'lake permission check')")
            rows = spark.sql(f"SELECT note FROM {table}").collect()
            location = next(
                r.data_type
                for r in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
                if r.col_name == "Location"
            )
            written = files_under(location)
            spark.sql(f"DROP TABLE {table} PURGE")
            if [r.note for r in rows] != ["lake permission check"]:
                raise RuntimeError("read back the wrong rows")
            left = files_under(location)
            if left:
                raise RuntimeError(
                    f"DROP TABLE ... PURGE left {left} of {written} files in S3: "
                    "Iceberg's deletes were refused"
                )
            return f"created, wrote 1 row, read it back, dropped; {written} files -> 0"

        try:
            checks.allowed("Iceberg table in this database, files in the lake prefix", round_trip)
        except RuntimeError as error:
            checks.ok = False
            print(f"ALLOWED  Iceberg round trip: FAILED - {error}")

        # 3. The archiver's checkpoint prefix (Hadoop S3A, as the archiver uses it).
        def checkpoint_round_trip() -> str:
            directory = path(checkpoint + "/_lake-permission-check")
            fs = directory.getFileSystem(conf)
            stream = fs.create(path(directory, "check.txt"), True)
            stream.write(bytearray(b"geopulse lake check\n"))
            stream.close()
            listed = len(fs.listStatus(directory))
            fs.delete(directory, True)
            if fs.exists(directory):
                raise RuntimeError("the checkpoint check file could not be deleted")
            return f"wrote, listed {listed} object, deleted"

        try:
            checks.allowed("S3: the archiver's checkpoint prefix", checkpoint_round_trip)
        except RuntimeError as error:
            checks.ok = False
            print(f"ALLOWED  S3: the archiver's checkpoint prefix: FAILED - {error}")

        # 4-5. Glue outside this database.
        checks.refused(
            "Glue: list the tables of another database (default)",
            lambda: spark.sql(f"SHOW TABLES IN {CATALOG}.default").collect(),
        )
        checks.refused(
            "Glue: create a database",
            lambda: spark.sql(f"CREATE NAMESPACE {CATALOG}.geopulse_check_denied").collect(),
        )

        # 6-8. S3 outside this session's prefixes.
        checks.refused(
            "S3: list lake/ (above this session's prefix)",
            lambda: fs_for(lake_root + "/").listStatus(path(lake_root + "/")),
        )

        def write_outside() -> None:
            target = path(lake_root + "/not-this-session/check.txt")
            stream = fs_for(lake_root).create(target, True)
            stream.write(bytearray(b"must be refused\n"))
            stream.close()

        checks.refused("S3: write under lake/ outside this session", write_outside)
        checks.refused(
            "S3: list the live-statistics checkpoints",
            lambda: fs_for(other_checkpoint).listStatus(path(other_checkpoint + "/")),
        )
    finally:
        spark.stop()

    print(f"RESULT: {'PASS' if checks.ok else 'FAIL'}")
    return 0 if checks.ok else 1


if __name__ == "__main__":
    sys.exit(main())

"""Run the upgrade 1 lakehouse flow at small scale on this machine, with no AWS at all.

S3 and Glue are emulated by moto (a local server); Spark runs in local mode with the
same Iceberg, Hadoop-AWS and AWS SDK jars as the Spark image (Dockerfile.streaming).
Athena cannot be emulated, so the Athena half of the query set only runs on AWS.

One-time setup (both git-ignored, under .geopulse/):

  .geopulse/jars/       the three jars, checked against the Dockerfile's SHA-256 values
  .geopulse/moto-venv/  python -m venv .geopulse/moto-venv
                        .geopulse/moto-venv/Scripts/python -m pip install "moto[server]==5.2.7"

Then, from the repository root, with the analytics environment's Python (PySpark 4.0.5):

  analytics/.venv/Scripts/python infra/lakehouse/run_local.py all --vehicles 60 --days 3 --interval 30 --baseline-files 300

Every argument after the script name goes to streaming.lakehouse.main.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JARS = ROOT / ".geopulse" / "jars"
MOTO_PYTHON = ROOT / ".geopulse" / "moto-venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
JAR_NAMES = ("iceberg-spark-runtime-4.0_2.13-1.12.0.jar", "hadoop-aws-3.4.1.jar", "bundle-2.54.17.jar")
PORT = 5099
ENDPOINT = f"http://127.0.0.1:{PORT}"
BUCKET = "geopulse-local"
DATABASE = "geopulse_lakehouse"
REGION = "us-east-1"

SETUP = f"""
import boto3
kw = dict(endpoint_url="{ENDPOINT}", region_name="{REGION}")
boto3.client("s3", **kw).create_bucket(Bucket="{BUCKET}")
boto3.client("glue", **kw).create_database(DatabaseInput={{"Name": "{DATABASE}"}})
print("moto: bucket and Glue database created")
"""


def _local_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    env.update(
        # moto accepts any credentials; these are its documented placeholders, not keys.
        AWS_ACCESS_KEY_ID="testing",
        AWS_SECRET_ACCESS_KEY="testing",
        AWS_REGION=REGION,
        AWS_DEFAULT_REGION=REGION,
        AWS_EC2_METADATA_DISABLED="true",
        AWS_CONFIG_FILE=os.devnull,
        AWS_SHARED_CREDENTIALS_FILE=os.devnull,
    )
    return env


def _wait_for_port() -> None:
    for _ in range(60):
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=1):
                return
        except OSError:
            time.sleep(0.5)
    raise SystemExit("moto did not start")


def main() -> int:
    missing = [n for n in JAR_NAMES if not (JARS / n).exists()]
    if missing or not MOTO_PYTHON.exists():
        print(__doc__)
        raise SystemExit(f"missing: {missing or ''} {'' if MOTO_PYTHON.exists() else MOTO_PYTHON}")
    env = _local_env()
    moto = subprocess.Popen([str(MOTO_PYTHON), "-m", "moto.server", "-H", "127.0.0.1", "-p", str(PORT)],
                            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        _wait_for_port()
        subprocess.run([str(MOTO_PYTHON), "-c", SETUP], env=env, check=True)
        # On the driver's class path rather than --jars: in local mode the driver is the
        # only JVM, and --jars would need Hadoop's Windows helper (winutils) to copy them.
        jars = os.pathsep.join(str(JARS / n) for n in JAR_NAMES)
        s3a = {
            "spark.hadoop.fs.s3a.endpoint": ENDPOINT,
            "spark.hadoop.fs.s3a.endpoint.region": REGION,
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.aws.credentials.provider":
                "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider",
        }
        submit = [f'--driver-class-path "{jars}"', "--driver-memory 2g"] + [f"--conf {k}={v}" for k, v in s3a.items()]
        env.update(
            LAKE_CATALOG="glue",
            ICEBERG_WAREHOUSE=f"s3://{BUCKET}/lakehouse",
            LAKE_NAMESPACE=DATABASE,
            LAKE_S3_ENDPOINT=ENDPOINT,
            LAKE_GLUE_ENDPOINT=ENDPOINT,
            SPARK_SHUFFLE_PARTITIONS="4",
            PYSPARK_PYTHON=sys.executable,
            PYSPARK_SUBMIT_ARGS=" ".join(submit) + " pyspark-shell",
            PYTHONPATH=str(ROOT),
        )
        # Safety: everything AWS-shaped must point at the local emulator.
        assert env["LAKE_S3_ENDPOINT"].startswith("http://127.0.0.1") and "ATHENA_WORKGROUP" not in env
        args = sys.argv[1:]
        # A first argument ending in .py runs that script instead (for diagnostics).
        command = [sys.executable, *args] if args and args[0].endswith(".py") else [
            sys.executable, "-m", "streaming.lakehouse.main", *args]
        return subprocess.run(command, cwd=ROOT, env=env).returncode
    finally:
        moto.terminate()
        moto.wait(timeout=30)


if __name__ == "__main__":
    sys.exit(main())

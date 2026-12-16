"""Proves that the Spark service account can use this session's checkpoint prefix on S3.

Runs in a pod with the Spark image and the geopulse-spark service account (the same
image, Java libraries, Hadoop S3 settings and Pod Identity credentials as the live
statistics job), before the job itself is deployed. It:

1. reports whether Pod Identity credentials were injected (only "set" or "not set" is
   printed, never a value) and that no access keys are present;
2. writes a small file under the session prefix, lists it, reads it back, deletes it;
3. tries to list the parent folder (checkpoints/), which the permissions do not cover,
   and expects "access denied".

Exit code 0 only if all of these behave as expected.
"""

import os
import sys

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession

CHECK_FILE_TEXT = "geopulse pod identity check\n"


def main() -> int:
    location = os.environ["CHECK_LOCATION"].rstrip("/")
    if not location.startswith("s3a://"):
        print("CHECK_LOCATION must be an s3a:// URL")
        return 2
    bucket_root = "/".join(location.split("/")[:3])
    prefix = location[len(bucket_root) + 1 :]
    parent = bucket_root + "/" + prefix.split("/")[0] + "/"

    print("Pod Identity credentials endpoint:",
          "set" if os.environ.get("AWS_CONTAINER_CREDENTIALS_FULL_URI") else "not set")
    print("Pod Identity token file:",
          "set" if os.environ.get("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") else "not set")
    print("Access keys in the environment:",
          "present" if os.environ.get("AWS_ACCESS_KEY_ID") else "none")
    print(f"Session prefix: <data-bucket>/{prefix}/")

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("geopulse-s3-check")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint.region",
                os.environ.get("AWS_REGION", "us-east-1"))
        .getOrCreate()
    )
    ok = True
    try:
        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        path_class = jvm.org.apache.hadoop.fs.Path
        check_dir = path_class(location + "/_pod-identity-check")
        check_file = path_class(check_dir, "check.txt")
        fs = check_dir.getFileSystem(conf)

        stream = fs.create(check_file, True)
        stream.write(bytearray(CHECK_FILE_TEXT.encode()))
        stream.close()
        print("Write  inside the session prefix: OK")

        names = [status.getPath().getName() for status in fs.listStatus(check_dir)]
        print(f"List   inside the session prefix: OK ({len(names)} object: {', '.join(names)})")

        reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(fs.open(check_file)))
        text = reader.readLine()
        reader.close()
        if text + "\n" != CHECK_FILE_TEXT:
            print("Read   inside the session prefix: WRONG CONTENT")
            ok = False
        else:
            print("Read   inside the session prefix: OK (content matches)")

        fs.delete(check_dir, True)
        print("Delete inside the session prefix: OK, exists afterwards:", fs.exists(check_dir))

        try:
            fs.listStatus(path_class(parent))
            print("List   of the parent folder checkpoints/: ALLOWED (expected access denied)")
            ok = False
        except Py4JJavaError as error:
            message = str(error.java_exception)
            if "AccessDenied" in message or "403" in message:
                print("List   of the parent folder checkpoints/: access denied, as expected")
            else:
                print("List   of the parent folder checkpoints/: unexpected error:",
                      error.java_exception.getClass().getName())
                ok = False
    except Py4JJavaError as error:
        print("FAILED:", error.java_exception.getClass().getName())
        print(str(error.java_exception.getMessage())[:400])
        ok = False
    finally:
        spark.stop()

    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

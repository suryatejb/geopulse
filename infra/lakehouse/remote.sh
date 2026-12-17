#!/usr/bin/env bash
# Runs on the lakehouse EC2 machine (upgrade 1), as root, sent by session.ps1 through
# AWS Systems Manager (no SSH). session.ps1 first unpacks the code archive (git archive
# of one commit) into /opt/geopulse, then runs one of:
#
#   remote.sh build
#       Builds Dockerfile.streaming, then infra/lakehouse/Dockerfile on top of it.
#
#   remote.sh run <name> <bucket prefix> <session prefix> <database> <workgroup> <region> <main.py args...>
#       Runs python -m streaming.lakehouse.main in the image with the machine's role
#       credentials (no keys), prints only the result lines, keeps the full log in
#       /data/logs/<name>.log and copies it to the session prefix's logs/ folder.
#       The bucket name (<bucket prefix>-<account ID>) is worked out here, so the
#       commands sent through SSM never contain the account ID.
set -euo pipefail

src=/opt/geopulse

case "${1:-}" in
    build)
        cloud-init status --wait > /dev/null || true # Docker is installed by user data
        started=$(date +%s)
        docker build --quiet -f "$src/Dockerfile.streaming" -t geopulse-streaming:lakehouse "$src"
        docker build --quiet -f "$src/infra/lakehouse/Dockerfile" -t geopulse-lakehouse "$src/infra/lakehouse"
        echo "images built in $(( $(date +%s) - started )) s"
        ;;
    run)
        name=$2 bucket_prefix=$3 session_prefix=$4 database=$5 workgroup=$6 region=$7
        shift 7
        export AWS_REGION="$region"
        account=$(aws sts get-caller-identity --query Account --output text)
        warehouse="s3://$bucket_prefix-$account/$session_prefix"
        log=/data/logs/$name.log
        # Spark runs in local mode on all 16 cores; the driver holds everything, so it gets
        # most of the 64 GiB (the rest: Python workers for the H3 UDF, Docker, the OS).
        # Shuffle spill goes to /data/spark on the machine's disk.
        status=0
        docker run --rm --name "geopulse-lakehouse-$name" --network host \
            -v /data/spark:/scratch \
            -e LAKE_CATALOG=glue \
            -e ICEBERG_WAREHOUSE="$warehouse" \
            -e LAKE_NAMESPACE="$database" \
            -e ATHENA_WORKGROUP="$workgroup" \
            -e AWS_REGION="$region" \
            -e SPARK_SHUFFLE_PARTITIONS=64 \
            -e PYSPARK_SUBMIT_ARGS="--driver-memory 44g --conf spark.local.dir=/scratch --conf spark.hadoop.fs.s3a.endpoint.region=$region pyspark-shell" \
            geopulse-lakehouse python -m streaming.lakehouse.main "$@" > "$log" 2>&1 || status=$?
        grep '^{"kind"' "$log" || true
        if [[ $status -ne 0 ]]; then
            echo "--- exit code $status; last lines of the log ---"
            grep -v '^\s*at ' "$log" | tail -n 25
        fi
        aws s3 cp --only-show-errors "$log" "$warehouse/logs/$name.log"
        exit "$status"
        ;;
    *)
        echo "usage: remote.sh build | run <name> <bucket prefix> <session prefix> <database> <workgroup> <region> <args...>" >&2
        exit 2
        ;;
esac

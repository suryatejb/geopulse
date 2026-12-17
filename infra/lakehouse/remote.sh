#!/usr/bin/env bash
# Runs on the lakehouse EC2 machine (upgrade 1), as root. The machine's start-up script
# (infra/terraform/aws/lakehouse/user_data.sh.tftpl) unpacks the code archive into
# /opt/geopulse, checks it, and starts:
#
#   remote.sh session <bucket prefix> <session prefix> <database> <workgroup> <region> <main.py args...>
#       The whole session, with nobody connected: build, then run, then shut down.
#       Every two minutes, and once more at the end, it writes status.json and copies
#       the logs (its own, the build's, the run's, the start-up script's and the SSM
#       agent's) to <session prefix>/status/ on S3, where session.ps1 -Action Watch
#       reads them. When the run ends, whether it succeeded or not, the machine shuts
#       down, which terminates it.
#
# The two steps can also be run by hand (for example through Systems Manager while
# debugging):
#
#   remote.sh build
#       Builds Dockerfile.streaming, then infra/lakehouse/Dockerfile on top of it.
#
#   remote.sh run <name> <bucket prefix> <session prefix> <database> <workgroup> <region> <main.py args...>
#       Runs python -m streaming.lakehouse.main in the image with the machine's role
#       credentials (no keys), prints only the result lines, keeps the full log in
#       /data/logs/<name>.log and copies it to the session prefix's logs/ folder.
#
# The bucket name (<bucket prefix>-<account ID>) is worked out here, so nothing passed
# to the machine contains the account ID.
set -euo pipefail

src=/opt/geopulse
logs=/data/logs

warehouse_of() { # <bucket prefix> <session prefix>
    local account
    account=$(aws sts get-caller-identity --query Account --output text)
    echo "s3://$1-$account/$2"
}

build_images() {
    cloud-init status --wait > /dev/null || true # Docker is installed by the start-up script
    local started
    started=$(date +%s)
    docker build --quiet -f "$src/Dockerfile.streaming" -t geopulse-streaming:lakehouse "$src"
    docker build --quiet -f "$src/infra/lakehouse/Dockerfile" -t geopulse-lakehouse "$src/infra/lakehouse"
    echo "images built in $(( $(date +%s) - started )) s"
}

run_main() { # <name> <bucket prefix> <session prefix> <database> <workgroup> <region> <args...>
    local name=$1 bucket_prefix=$2 session_prefix=$3 database=$4 workgroup=$5 region=$6
    shift 6
    export AWS_REGION="$region"
    local warehouse log status=0
    warehouse=$(warehouse_of "$bucket_prefix" "$session_prefix")
    log=$logs/$name.log
    # Spark runs in local mode on all 16 cores; the driver holds everything, so it gets
    # most of the 64 GiB (the rest: Python workers for the H3 UDF, Docker, the OS).
    # Shuffle spill goes to /data/spark on the machine's disk.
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
    return "$status"
}

# Reads one value from the instance metadata service (IMDSv2).
metadata() {
    local token
    token=$(curl -sf -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60') || return 0
    curl -sf -H "X-aws-ec2-metadata-token: $token" "http://169.254.169.254/latest/meta-data/$1" || true
}

write_status() { # <status uri> [exit code]
    local now elapsed
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    elapsed=$(( ($(date +%s) - $(cat "$logs/started-epoch")) / 60 ))
    printf '{"state": "%s", "step_started_utc": "%s", "started_utc": "%s", "updated_utc": "%s", "elapsed_min": %d, "exit_code": %s, "machine": "%s", "zone": "%s", "lifecycle": "%s"}\n' \
        "$(cat "$logs/state")" "$(cat "$logs/step-started")" "$(cat "$logs/started")" "$now" "$elapsed" "${2:-null}" \
        "$(cat "$logs/machine")" "$(cat "$logs/zone")" "$(cat "$logs/lifecycle")" > "$logs/status.json"
    aws s3 cp --only-show-errors "$logs/status.json" "$1/status.json" || true
}

upload_logs() { # <status uri>
    local file
    for file in "$logs"/*.log /var/log/cloud-init-output.log \
        /var/log/amazon/ssm/amazon-ssm-agent.log /var/log/amazon/ssm/errors.log; do
        if [[ -f "$file" ]]; then
            aws s3 cp --only-show-errors "$file" "$1/$(basename "$file")" || true
        fi
    done
}

set_state() {
    echo "$1" > "$logs/state"
    date -u +%Y-%m-%dT%H:%M:%SZ > "$logs/step-started"
}

case "${1:-}" in
    build)
        build_images
        ;;
    run)
        shift
        run_main "$@"
        ;;
    session)
        bucket_prefix=$2 session_prefix=$3 database=$4 workgroup=$5 region=$6
        shift 6
        export AWS_REGION="$region"
        mkdir -p "$logs"
        exec > "$logs/session.log" 2>&1
        status_uri="$(warehouse_of "$bucket_prefix" "$session_prefix")/status"
        date -u +%Y-%m-%dT%H:%M:%SZ > "$logs/started"
        date +%s > "$logs/started-epoch"
        metadata instance-type > "$logs/machine"
        metadata placement/availability-zone > "$logs/zone"
        metadata instance-life-cycle > "$logs/lifecycle"
        set_state building

        heartbeat() {
            while sleep 120; do
                write_status "$status_uri"
                upload_logs "$status_uri"
            done
        }
        heartbeat &
        heartbeat_pid=$!

        finish() {
            local code=$?
            pkill -P "$heartbeat_pid" sleep 2> /dev/null || true # its two-minute wait
            kill "$heartbeat_pid" 2> /dev/null || true
            if [[ $code -eq 0 ]]; then set_state done; else set_state failed; fi
            echo "session ended with exit code $code; shutting down"
            write_status "$status_uri" "$code"
            upload_logs "$status_uri"
            shutdown -h now "GeoPulse lakehouse: session ended"
        }
        trap finish EXIT

        write_status "$status_uri"
        upload_logs "$status_uri"
        build_images > "$logs/build.log" 2>&1
        set_state running
        write_status "$status_uri"
        run_main all "$bucket_prefix" "$session_prefix" "$database" "$workgroup" "$region" "$@"
        ;;
    *)
        echo "usage: remote.sh session|build|run ... (see the top of this file)" >&2
        exit 2
        ;;
esac

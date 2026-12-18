#!/usr/bin/env bash
# Runs the upgrade 3 scenarios on a fresh local pipeline and saves what Airflow recorded.
#
#   bash infra/airflow/local/scenarios.sh
#
# Needs setup.sh done, and Airflow started with airflow.sh start (the DAG switched on).
# Deletes and recreates the pipeline's data folder ($GEOPULSE_LOCAL_HOME/data) and writes
# one file per scenario to $GEOPULSE_LOCAL_HOME/scenarios. The demo days are 2026-01-01
# to 2026-01-07; each is triggered as the scheduler would at the next midnight.
#
#   1 three daily runs  days 1 to 3; one vehicle of day 2 uploads late, its pings land
#                       with day 3 and the day 3 run reprocesses day 2 (scenario 4)
#   2 transient         day 4: stage fails on its first try and succeeds on the retry
#   3 bad day           day 5 has pings from an unregistered vehicle: a dbt test blocks
#                       the publish, both main branches stay unchanged; the vehicle is
#                       registered and the run cleared, and it publishes
#   5 no data           day 7 has no data: the run skips cleanly
#   6 deadline          day 6 with a 2-minute deadline and a slow build: the Deadline
#                       Alert fires (Airflow restarted with the short deadline, then back)
#   7 backfill          days 1 to 3 backfilled twice; checksums equal before and after
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HOME_DIR="${GEOPULSE_LOCAL_HOME:-$HOME/geopulse-upgrade3}"
AF="bash $REPO/infra/airflow/local/airflow.sh"
OUT="$HOME_DIR/scenarios"
DB="$HOME_DIR/airflow/airflow.db"
DAG=geopulse_daily_pipeline

query() {  # query SQL [ARGS...]: one value from Airflow's database, read-only
  python3 - "$DB" "$@" <<'PY'
import sqlite3, sys
db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
row = db.execute(sys.argv[2], sys.argv[3:]).fetchone()
print("" if row is None or row[0] is None else row[0])
PY
}

run_state() { query "SELECT state FROM dag_run WHERE dag_id = '$DAG' AND run_id = ?" "$1"; }

wait_run() {  # wait_run RUN_ID: until the run is success or failed (at most 15 minutes)
  local start; start=$(date +%s)
  while :; do
    case "$(run_state "$1")" in success|failed) break ;; esac
    if [ $(( $(date +%s) - start )) -gt 900 ]; then echo "$1 still running after 15 minutes"; exit 1; fi
    sleep 5
  done
}

run_day() {  # run_day DAY [CONF]: trigger the day's run and wait for it
  local conf='{}'
  [ $# -gt 1 ] && conf=$2
  $AF trigger "$1" --run-id "daily__$1" --conf "$conf" 2>/dev/null | tail -1
  wait_run "daily__$1"
}

job() { $AF job "$@" 2>/dev/null | tail -1; }

checksums() {  # checksums FIRST LAST: the lake's and the published tables' per-day checksums
  echo "lake: $(job orchestration.lake checksums --first "$1" --last "$2")"
  echo "analytics: $(job orchestration.analytics_day checksums --first "$1" --last "$2")"
}

record() { $AF records --run "$@"; }

alerts() { if [ -f "$HOME_DIR/data/alerts.log" ]; then grep -h "$1" "$HOME_DIR/data/alerts.log" || true; fi; }

mkdir -p "$OUT"
[ "$(query "SELECT is_paused FROM dag WHERE dag_id = '$DAG'")" = "0" ] || { echo "switch the DAG on first"; exit 1; }
rm -rf "$HOME_DIR/data"

echo "== 1. three daily runs, with a late upload (scenarios 1 and 4)"
{
  echo "# day 1"
  job orchestration.simulate day 2026-01-01
  run_day 2026-01-01
  echo "# day 2: vehicle-00007's messages are held back (they reach Kafka at 02:00 on day 3)"
  job orchestration.simulate day 2026-01-02 --hold-back vehicle-00007
  run_day 2026-01-02
  echo "# published before the late upload"
  checksums 2026-01-01 2026-01-02
  echo "# day 3, and day 2's late messages"
  job orchestration.simulate late 2026-01-02
  job orchestration.simulate day 2026-01-03
  run_day 2026-01-03
  record daily__2026-01-01 daily__2026-01-02 daily__2026-01-03
  echo "# published after the day 3 run"
  checksums 2026-01-01 2026-01-03
} | tee "$OUT/1-daily-runs.txt"

echo "== 2. a transient failure"
{
  job orchestration.simulate day 2026-01-04
  run_day 2026-01-04 '{"fail_first_try": true}'
  record daily__2026-01-04
  echo "# notices"
  alerts daily__2026-01-04
} | tee "$OUT/2-transient-failure.txt"

echo "== 3. a bad day blocked, then fixed and rerun"
{
  echo "# before"
  checksums 2026-01-01 2026-01-05
  job orchestration.simulate day 2026-01-05 --break unknown-vehicle
  run_day 2026-01-05
  record daily__2026-01-05
  echo "# notices"
  alerts daily__2026-01-05
  echo "# after the blocked run (main and published must be unchanged)"
  checksums 2026-01-01 2026-01-05
  echo "# the fix: register the vehicle, then clear the run so every task runs again"
  job orchestration.simulate register vehicle-99999 --depot north --vehicle-type van \
    --changed-at 2025-12-01T00:00:00+00:00
  $AF airflow tasks clear "$DAG" -s 2026-01-05T00:00:00+00:00 -e 2026-01-05T00:00:00+00:00 -y >/dev/null 2>&1
  for _ in $(seq 24); do [ "$(run_state daily__2026-01-05)" != failed ] && break; sleep 5; done
  wait_run daily__2026-01-05
  record daily__2026-01-05
  echo "# after the rerun"
  checksums 2026-01-01 2026-01-05
} | tee "$OUT/3-bad-day.txt"

echo "== 5. no data"
{
  run_day 2026-01-07
  record daily__2026-01-07
} | tee "$OUT/5-no-data.txt"

echo "== 6. the deadline alert"
{
  echo "# Airflow restarted with GEOPULSE_PIPELINE_DEADLINE_MINUTES=2"
  $AF stop >/dev/null
  GEOPULSE_PIPELINE_DEADLINE_MINUTES=2 $AF start >/dev/null
  sleep 60
  job orchestration.simulate day 2026-01-06
  run_day 2026-01-06 '{"slow_seconds": 180}'
  sleep 10
  record daily__2026-01-06
  echo "# notices"
  alerts deadline_missed
  echo "# Airflow restarted with the default deadline (60 minutes)"
  $AF stop >/dev/null
  $AF start >/dev/null
  sleep 60
} | tee "$OUT/6-deadline.txt"

echo "== 7. backfill twice"
backfill() {  # backfill N: days 1 to 3 (the dates are run times: the runs after 2026-01-02 to 2026-01-04)
  local before; before=$(query "SELECT count(*) FROM backfill")
  $AF airflow backfill create --dag-id "$DAG" --from-date 2026-01-02T00:00:00+00:00 \
    --to-date 2026-01-04T00:00:00+00:00 --max-active-runs 1 --reprocess-behavior completed >/dev/null 2>&1
  local id; id=$(query "SELECT max(id) FROM backfill")
  [ "$id" ] && [ "$(query "SELECT count(*) FROM backfill")" -gt "$before" ] || { echo "backfill $1 not created"; exit 1; }
  local start; start=$(date +%s)
  until [ "$(query "SELECT completed_at FROM backfill WHERE id = ?" "$id")" ]; do
    if [ $(( $(date +%s) - start )) -gt 1500 ]; then echo "backfill $1 still running after 25 minutes"; exit 1; fi
    sleep 10
  done
  echo "# backfill $1 (id $id)"
  python3 - "$DB" "$id" <<'PY'
import sqlite3, sys
db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
for row in db.execute("SELECT run_id, run_type, state, data_interval_start FROM dag_run "
                      "WHERE backfill_id = ? ORDER BY data_interval_start", [sys.argv[2]]):
    print(" ", *row)
print("  runs at once (max_active_runs):", db.execute("SELECT max_active_runs FROM backfill WHERE id = ?",
                                                      [sys.argv[2]]).fetchone()[0])
PY
}
content() {  # the checksums without the lake's main snapshot ID, which every publish changes
  checksums 2026-01-01 2026-01-03 | sed -E 's/"main_snapshot": [0-9]+, //'
}
{
  echo "# before"
  content | tee "$OUT/7-before.json"
  backfill 1
  content | tee "$OUT/7-after-1.json"
  backfill 2
  content | tee "$OUT/7-after-2.json"
  cmp -s "$OUT/7-before.json" "$OUT/7-after-1.json" && cmp -s "$OUT/7-after-1.json" "$OUT/7-after-2.json" \
    && echo "IDENTICAL: row counts and checksums before, after backfill 1 and after backfill 2" \
    || echo "DIFFERENT: see 7-before.json, 7-after-1.json, 7-after-2.json"
} | tee "$OUT/7-backfill.txt"

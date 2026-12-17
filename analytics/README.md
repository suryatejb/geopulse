# Analytics: data model, quality gate and data contract

A dbt project (DuckDB) over the archived pings. It does three things:

- turns raw Kafka messages into a star schema;
- publishes that schema only when every quality check passes;
- holds the data contract for the `pings` topic.

Everything runs on a laptop from a generated sample, and the CI `analytics` job runs the same steps on every push.

## Run it

From the repository root, with Python 3.11 and Java 21 (Java is needed only for the batch comparison):

```
python -m venv analytics/.venv
analytics/.venv/Scripts/python -m pip install -r requirements.txt -r streaming/requirements.txt -r analytics/requirements.txt -c analytics/constraints.txt

analytics/.venv/Scripts/python analytics/generate_sample.py     # sample in analytics/data (not committed)
analytics/.venv/Scripts/python analytics/pipeline.py            # freshness, build, test, publish
analytics/.venv/Scripts/python analytics/compare_with_batch.py  # same numbers as the Spark batch job
analytics/.venv/Scripts/python analytics/check_docs.py          # every column documented
analytics/.venv/Scripts/python -m pytest analytics/tests        # contract and quality-check tests
analytics/.venv/Scripts/python analytics/check_publish_gate.py  # bad inputs are not published
```

On Linux or macOS, use `analytics/.venv/bin/python`. The DuckDB file is `analytics/target/geopulse.duckdb`: `build` holds the latest build and `published` holds the last one that passed.

## The sample

[generate_sample.py](generate_sample.py) writes about 226,000 messages with the same columns as the lake's `raw_pings` table. Each payload is the API's real Kafka message: 250 vehicles drive 3 to 5 trips each over 16 hours. The seed is fixed. The sample plants, and records in `data/manifest.json`:

- late pings (over 90 s to reach Kafka) and borderline ones (45 to 90 s);
- duplicate deliveries: the same vehicle and sequence number sent again, as an API retry would;
- 70 invalid messages of five kinds (unparseable, empty vehicle ID, no sequence number, latitude or speed out of range);
- one vehicle (`vehicle-00042`) whose depot and type change halfway through the day.

The tests check the models find exactly those.

## Models

| Model | Grain | Notes |
|---|---|---|
| `stg_raw_pings_checked` | archived message | Adds `reject_reason`, using the batch job's and the API's validation rules |
| `stg_pings_rejected` | invalid message | Kept with its reason, not dropped silently. Published |
| `stg_pings` | valid ping | Deduplicated on (vehicle, sequence number), keeping the first copy to reach Kafka; `copies_received` counts retries |
| `int_pings_with_trips` | valid ping | Assigns each ping to a trip (see below) |
| `fact_pings` | valid ping | Joined to the vehicle version valid at `recorded_at`, the cell and the trip |
| `fact_trips` | trip | Start, end, duration, ping count, distance, speeds, first and last cell |
| `dim_vehicle` | vehicle version | SCD Type 2: `valid_from` inclusive, `valid_to` exclusive (null = current) |
| `dim_cell` | H3 cell | Resolution 8, from `app.geo.location_cell`, the same function the API and the batch job use |
| `agg_cell_minute_stats` | cell and minute | The batch job's `cell_minute_stats` columns and rules |

**The trip rule.** Take a vehicle's pings in the order they were recorded (not the order they arrived). A trip starts at the first ping, and again whenever the vehicle has sent nothing for more than 5 minutes (`trip_gap_minutes`). While driving, a vehicle pings every few seconds, so a 5-minute silence means it parked. A late ping slots back into its place by `recorded_at` and doesn't split a trip.

**Why `dim_vehicle` is a model, not a snapshot.** The registry provides its full change log. Building the history from that log is deterministic and needs no stored state. A dbt snapshot would only record what the registry looked like at each run, and changes between runs would be lost.

Every model and column is described in the YAML files next to the SQL. [check_docs.py](check_docs.py) fails if a column in the built tables or the source files has no description.

## Quality gate

[pipeline.py](pipeline.py) runs three steps, and the third only happens if the first two pass:

1. `dbt source freshness`: errors if the newest ping reached Kafka more than 24 hours ago.
2. `dbt build`: builds into the `build` schema and runs every test.
3. publish: in one transaction, replaces the `published` tables with the new build and logs the run.

The tests:

- **Built in:** `unique`, `not_null`, `relationships` (ping → vehicle version, cell and trip), `accepted_values`.
- **Generic:** `value_between`, used for latitude, longitude and speed (including the service area) and for trip measures.
- **Custom** ([data_tests/](data_tests)), each with a test that breaks the data on purpose and checks the test then fails ([tests/test_quality_checks.py](tests/test_quality_checks.py)):

| Test | Catches |
|---|---|
| `assert_vehicle_versions_do_not_overlap` | A vehicle's versions overlapping, leaving gaps, or more or fewer than one current version |
| `assert_trips_do_not_overlap` | Two trips of one vehicle overlapping, or separated by less than the trip gap (they should be one trip) |
| `assert_sample_findings_match_planted` | Deduplication, trip splitting or late-arrival rules finding a different number than was planted |
| `assert_rejected_rows_match_planted` | An invalid message lost or rejected for the wrong reason, or a valid one rejected |
| `assert_changed_vehicle_history` | Pings not attributed to the vehicle version valid when they were recorded |
| `assert_cell_stats_reconcile` | The per-minute statistics losing or double-counting pings or vehicles |

[check_publish_gate.py](check_publish_gate.py) shows the gate at work:

- a normal sample is published;
- pings from a vehicle missing from the registry fail `not_null` and `relationships` on `fact_pings`, so they are blocked;
- a three-day-old sample fails freshness and is blocked;
- after each block, `published` is unchanged.

## Same numbers as the batch job

[compare_with_batch.py](compare_with_batch.py) runs the real Spark code (`streaming.batch_analytics.cell_minute_stats`) on the sample:

- **On deduplicated input**, every column of all 44,276 cell-minute rows equals `agg_cell_minute_stats`.
- **On the raw input** (431 duplicates planted), every column still matches: 225,518 pings, 684 late and 229 borderline on both sides. Since upgrade 1 the batch job keeps only the first copy of each ping to reach Kafka, as the writer does ([upgrade lessons, entry 8](../docs/upgrade-lessons.md#8-the-batch-job-counts-a-retried-ping-twice)). Before that, a retried message was counted twice.

## Data contract

[contracts/](contracts/README.md) holds:

- the JSON Schema for the `pings` topic;
- the drift and compatibility tests;
- a proposal for enforcing the contract at runtime.

# GeoPulse upgrade plan 1

This plan extends GeoPulse beyond the seven AWS stages already completed. It focuses on
the areas that matter most for large-scale data and backend systems: lakehouse depth,
data modelling and quality, orchestration, streaming correctness, throughput, and
engineering practice.

**Status:** upgrades 6 (CI/CD) and 2 (data modelling, quality and contracts) are done.
The rest of the plan has not been built yet.

Current focus: upgrades 1 and 3, in that order, followed by 12. The rest of the
plan comes afterwards.

---

## Where GeoPulse stands today

| Area | Result on EKS |
|---|---|
| Ingestion | 750 pings/s with 2 API pods; about 980 pings/s with 4 (writers the next limit). About 10% of the 10,000-vehicle target |
| Correctness | 0 lost, 0 duplicates across every checked run (315,002 pings in the load test) |
| Resilience | Writer outage and broker loss with no lost pings |
| Autoscaling | KEDA scaled writers 1 → 6 (the partition cap) on Kafka backlog |
| Streaming | Spark live statistics matched the database; resumed from an S3 checkpoint after a driver restart |
| Lake | Iceberg on S3 with Glue; live vs batch differed only by deliberate late pings |
| Cost | About $8.10 estimated from list prices across the seven stage sessions; billed amounts in [AWS results](aws-results.md#billed-cost) |

Details: [AWS results](aws-results.md) · [Lessons learned](aws-lessons-learned.md)

---

## Working principles (unchanged from Stages 1–7)

- Design and test offline first; nothing billable is created without an approved plan.
- Every apply and destroy needs an explicit approval of a summarised plan.
- Clusters and large machines are created per session and destroyed afterwards, with
  leftover checks.
- Results come from real, saved output only; images are redacted.
- At most one in-session fix per session; otherwise tear down and fix offline.

---

## Development environment

Development runs on a cloud machine so every tool runs in the same region as the
cluster and image registry.

| Item | Choice |
|---|---|
| Dev machine | Linux EC2, e.g. m6i.large (2 vCPU, 8 GB), opened from VS Code Remote-SSH or AWS Systems Manager |
| Disk | 50 GB gp3 |

Setup tasks:

- Port the PowerShell scripts to PowerShell 7 so they run on Linux (cross-platform
  scripts were also a readiness-review item).
- Switch the docs-capture tool from Microsoft Edge to headless Chromium.
- Give the machine an IAM role instead of copied credentials; allow connections only
  from one IP, or use Systems Manager with no open SSH port.
- Docker image builds and pushes run here, in the same region as ECR, so pushes are fast.

---

## Tier 1: Core data-engineering depth

### 1. Lakehouse at real scale

**Done.** About 200 million generated pings (15,000 vehicles over 7 days) in an Iceberg
table on S3 with the Glue catalog, built and measured on one EC2 Spot machine that
runs the session by itself. Code in [streaming/lakehouse/](../streaming/lakehouse/) and
[infra/lakehouse/](../infra/lakehouse/); results in
[the upgrade results](upgrade-results.md#upgrade-1-lakehouse-at-real-scale):

- a deterministic generator that reproduces the archive's late pings, API retries and
  invalid rows at any scale;
- six layouts measured one change at a time (an untuned table of many small files,
  compaction, partitioning by day, bucketing by vehicle, sorting by area, file size),
  each with five fixed queries on Spark and on Athena, and the same answers at every
  step. Tuning made four of the five Spark queries clearly faster; Athena gained only
  on the query the sort targeted and on whole-table scans, and scanned the least on
  the untuned table for three queries, explained (likely, not reproduced) in the
  results;
- proofs of schema evolution, partition evolution, time travel, MERGE, branches and
  tags, and a row-level delete that leaves no copy once snapshots expire;
- **Write-Audit-Publish:** each day is written to a branch, checked, and published only
  if every check passes. A day with a planted bug was blocked and the published table
  stayed unchanged. A backfill built on it gives identical rows when run twice;
- the batch job now keeps one copy of each ping, keyed by topic, vehicle and sequence
  number, with tests
  ([upgrade lessons, entry 8](upgrade-lessons.md#8-the-batch-job-counts-a-retried-ping-twice)).

Not done yet: running the upgrade 2 dbt models against this lake with Athena. What came
up is in [the upgrade lessons](upgrade-lessons.md#13-the-apply-waited-50-minutes-for-capacity-that-did-not-exist).

### 2. Data modelling, quality and contracts

**Done.** A dbt project on DuckDB in [analytics/](../analytics/README.md), built from a
generated sample shaped like the lake's `raw_pings` table:

- a deterministic sample generator that plants duplicate deliveries, late pings,
  invalid messages and a vehicle whose details change halfway through the day;
- a star schema: `fact_pings`, `fact_trips` (a new trip after more than 5 minutes
  without a ping), `dim_vehicle` with history (SCD Type 2), `dim_cell`, and
  `agg_cell_minute_stats`, which equals the Spark batch job's output on deduplicated
  input; invalid messages are kept with a reason, not dropped;
- tests as a gate: built-in, generic and six custom tests, plus source freshness.
  Nothing is published unless all pass; a run with pings from an unknown vehicle and a
  run with stale data are both blocked, and the published tables stay unchanged;
- every model and column documented, checked in CI;
- a data contract for the `pings` topic in JSON Schema (the topic carries JSON, and
  its format was not to change), with drift tests against the API's model and a
  compatibility check that passes an added optional field and rejects a removed or
  retyped one. Runtime enforcement is a [written proposal](../analytics/contracts/README.md);
- a CI job that runs all of it with every package pinned.

Not done yet: running the models against the real lake with Athena, which needs a lake
session (with upgrade 1). What came up is in
[the upgrade lessons](upgrade-lessons.md#8-the-batch-job-counts-a-retried-ping-twice).

### 3. Orchestration done properly

**Goal:** a production-style pipeline, not just a scheduled job.

- An Airflow DAG that works by date interval: extract new partitions, build the dbt
  models, test them, then publish (Write-Audit-Publish).
- Every task idempotent, with retries and SLAs.
- Incremental loads: only new data since the last run (a watermark or Iceberg
  snapshots), not a full reload.
- Late-arriving data: the batch side reprocesses the affected partitions.
- A backfill of a date range, run twice with the same result.
- Optional: lineage with OpenLineage.

**Evidence:** a backfill run twice with identical results; a late ping triggering
reprocessing of its partition.

**Runs on:** Airflow in Docker on the dev machine.

### 4. Streaming depth

**Goal:** show correctness beyond "nothing was lost".

- Change data capture: Debezium streaming PostgreSQL changes into Kafka, then into the
  lake.
- Stateful streaming: detect trips from pings (sessionization); one stream-stream join,
  e.g. pings against geofence events.
- End-to-end exactly-once: idempotent Kafka producers and transactions, or idempotent
  sink writes, with a test that proves it.
- Optional: reimplement live statistics in Apache Flink and compare with Spark.

**Evidence:** CDC changes appearing in the lake; trips detected correctly; an
exactly-once test under failure.

**Runs on:** a single EC2 instance for development, then an EKS session.

### 5. Reach the 10,000 pings/s target

**Goal:** close the gap from about 980 to 10,000 pings/s and show each bottleneck move.

- Writer batching on EKS (already implemented and tested offline).
- More Kafka partitions and writers.
- Several API processes per pod, and API autoscaling.
- A liveness check that doesn't restart a pod just for being busy (lesson 52).
- A new load ladder after each change.

**Prerequisite:** an on-demand vCPU quota increase to about 48.

**Evidence:** a ladder table per change, showing where each bottleneck moved.

**Runs on:** EKS with 6–10 nodes, 2–3 sessions.

---

## Tier 2: Engineering practice

### 6. CI/CD

**Done.** One GitHub Actions workflow, [ci.yml](../.github/workflows/ci.yml), checks every
push and pull request to main:

- ruff, then all tests on Python 3.11 (API image) and 3.12 (Spark image), with Java 21
  and a Redis service; a skipped test fails the job;
- Terraform: `fmt -check`, then init without a backend and `validate` for every stack;
- every EKS overlay rendered as `deploy.ps1` does and validated with kubeconform
  against Kubernetes 1.36 and the operators' schemas;
- every PowerShell script parsed with Windows PowerShell 5.1, PSScriptAnalyzer at error
  level, and the docs-capture self-test;
- a secret scan of the whole history (gitleaks) and an infrastructure scan (Trivy) that
  fails on any HIGH or CRITICAL finding not accepted, with each accepted finding's
  reason and files in `.gitleaksignore` and `.trivyignore.yaml`;
- the API image built and scanned, failing on CRITICAL vulnerabilities with a fix; the
  Spark and Airflow images are scanned weekly and on demand;
- the Markdown links and the workflow itself (actionlint).

It needs no AWS access and no secrets. What came up is in
[the upgrade lessons](upgrade-lessons.md).

### 7. Security

- Authentication on the ping API (API keys or JWT).
- TLS with a domain: ACM certificate and Route 53.
- Secrets Manager instead of Terraform-generated passwords.
- Container hardening: a `securityContext` for every pod (non-root with numeric IDs,
  no privilege escalation, dropped capabilities, read-only root filesystem where
  possible), tested in an EKS session. CI accepts these findings until 2027-03-17
  ([upgrade lessons, entries 5 and 6](upgrade-lessons.md#5-298-infrastructure-findings-accepted-file-by-file)).

### 8. Reliability

- Multiple Availability Zones.
- SLOs with error budgets.
- A short incident write-up based on one of the real failures in the lessons file.

### 9. Cost engineering

Measure and document cost per million pings and cost per query, using the billing data.

---

## Tier 3: Standout work

### 10. Data pipelines for machine learning

- Point-in-time-correct training data: features computed the same way online (Redis)
  and offline (Iceberg), with no leakage of future data.
- A small trip-time prediction model tracked with MLflow.
- Deduplication and quality filtering of the training data.

### 11. Query-engine comparison

Run the same queries on Spark, Athena (Trino) and DuckDB; compare time and cost.

### 12. Open-source contribution

A fix or documentation improvement to Apache Iceberg, Airflow or dbt, ideally related
to something found while building GeoPulse.

### 13. Written design

A design document, architecture decision records ("we chose X because Y"), and two or
three technical posts on specific problems (for example the writer outage, or live vs
batch).

---

## Suggested order

| Step | Work |
|---|---|
| 1 | Dev machine setup and script porting; CI/CD (6) |
| 2 | Data modelling, quality and contracts (2), done |
| 3 | Lakehouse at scale with Write-Audit-Publish (1), done |
| 4 | Orchestration (3) |
| 5 | Open-source contribution (12) |
| Later | 10,000 pings/s (5); security (7); streaming depth (4); ML data pipeline (10); multi-AZ (8); query-engine comparison (11) |
| Throughout | Written design and posts (13); cost engineering (9) |

Each upgrade follows the same pattern as Stages 1–7: offline design and proof first,
a summary for approval, then a paid session with separate approvals for apply and
destroy, and results recorded in [upgrade-results.md](upgrade-results.md) and
[upgrade-lessons.md](upgrade-lessons.md).

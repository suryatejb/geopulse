# GeoPulse upgrade plan 1

This plan extends GeoPulse beyond the seven AWS stages already completed. It focuses on
the areas that matter most for large-scale data and backend systems: lakehouse depth,
data modelling and quality, orchestration, streaming correctness, throughput, and
engineering practice.

**Status:** upgrade 6 (CI/CD) is done. The rest of the plan has not been built yet.

Current focus: upgrades 2, 1 and 3, in that order, followed by 12. The rest of the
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

**Goal:** show how the lake behaves and is tuned at realistic size.

- Generate 100 million to 1 billion synthetic pings (vehicles following routes over
  several days), about 10–50 GB of Parquet.
- Tune and measure: partition strategy (by day and area), file sizes, compaction,
  sorting, and query time before and after each change.
- Use Iceberg features: schema evolution, partition evolution, time travel, MERGE
  upserts, row-level deletes (delete one vehicle's data on request), branches and tags.
- **Write-Audit-Publish:** write to a branch, validate it, then publish to main. The
  pattern was popularised at Netflix, where Iceberg originated.

**Evidence:** a before/after table of query times and file counts; a WAP run where a
failed validation blocks publishing.

**Runs on:** a memory-heavy EC2 instance (e.g. r6i.2xlarge, 64 GB) for a few hours,
ideally Spot.

### 2. Data modelling, quality and contracts

**Goal:** turn raw pings into trustworthy, documented analytics tables.

- A dbt project with a star schema: `fact_pings`, `fact_trips` (pings grouped into
  trips), `dim_vehicle` with history (SCD Type 2) and `dim_cell`.
- Tests as a gate: if they fail, nothing is published. Freshness checks alert on stale
  data.
- Data contracts: an Avro or Protobuf schema with a schema registry for the Kafka topic,
  and a test showing that a breaking schema change is rejected. (Avro and a schema
  registry were part of the original project plan.)

**Evidence:** a dbt test run blocking a bad batch; an SCD Type 2 history for a changed
vehicle; a rejected breaking schema change.

**Runs on:** the dev machine with DuckDB for development, then Athena against the real
lake.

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
| 2 | Data modelling, quality and contracts (2) |
| 3 | Lakehouse at scale with Write-Audit-Publish (1) |
| 4 | Orchestration (3) |
| 5 | Open-source contribution (12) |
| Later | 10,000 pings/s (5); security (7); streaming depth (4); ML data pipeline (10); multi-AZ (8); query-engine comparison (11) |
| Throughout | Written design and posts (13); cost engineering (9) |

Each upgrade follows the same pattern as Stages 1–7: offline design and proof first,
a summary for approval, then a paid session with separate approvals for apply and
destroy, and results recorded in [aws-results.md](aws-results.md) and
[aws-lessons-learned.md](aws-lessons-learned.md).

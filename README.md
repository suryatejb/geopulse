# GeoPulse

[![CI](https://github.com/suryatejb/geopulse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/suryatejb/geopulse/actions/workflows/ci.yml)

GeoPulse is a real-time vehicle-tracking data platform, deployed and tested on AWS EKS
with Terraform. It covers streaming ingestion through Kafka, live statistics with Spark,
sharded PostgreSQL and an Iceberg lake on S3. On top of that are dbt models and a daily
Airflow pipeline, tested locally, and a 200-million-row lakehouse experiment on EC2.

Tech stack: Python (FastAPI), Kafka (Strimzi), Spark Structured Streaming,
PostgreSQL/Citus, Redis, Apache Iceberg, dbt, DuckDB, Airflow, AWS (EKS, EC2, S3, Glue,
Athena, ALB), Kubernetes, Terraform, KEDA, Prometheus, Grafana, k6, GitHub Actions.

**Highlights:**

- **No data lost under failure (EKS):** 600 of 600 pings stored through a writer
  outage, 900 of 900 through the loss of a Kafka broker, and every one of 315,002
  accepted load-test pings stored exactly once.
- **Throughput with measured bottlenecks (EKS):** 750 pings/s with 2 API pods (p95
  59 ms) and about 980 with 4. That is about 10% of the 10,000-vehicle target, in one
  test session. The limit moved from API CPU to the writers.
- **Lakehouse at scale (one EC2 machine):** 202 million pings in Iceberg. Layout tuning
  cut a whole-table Spark query from 69.8 s to 4.4 s, and Write-Audit-Publish blocked a
  day with a planted bug.
- **Trustworthy data:** a dbt star schema with 81 tests as a publish gate. Comparing it
  with the Spark batch job exposed a duplicate-counting bug, since fixed. On EKS, the
  nightly batch over the lake matched the database in 867 of 867 cell-minutes.
- **Production-style operations:** a daily Airflow pipeline (run locally) with late-data
  reprocessing and a backfill that gives identical checksums when run twice. CI runs
  tests and security scans on every push.

![The GeoPulse dashboard on EKS through the ALB, updating while the simulator runs (sped up, frames 5 s apart)](docs/img/aws/stage5/stage5-dashboard-live.gif)

*The dashboard on EKS, through the ALB, December 16, 2026: live per-cell statistics
from Spark, read from Redis. Headless browser capture, sped up: frames 5 s apart,
each shown for 0.5 s.*

**Details:** [AWS results](docs/aws-results.md) ·
[Upgrade results](docs/upgrade-results.md) ·
[Lessons learned](docs/aws-lessons-learned.md#highlights) ·
[Terraform runbook](infra/terraform/aws/README.md) ·
[Run it locally](docs/local-setup.md)

## Architecture

```mermaid
flowchart LR
    V["Vehicles (simulator or k6)"] --> ALB["ALB"]
    ALB --> A["API (2 pods)"]
    A --> K["Kafka: pings topic (3 brokers)"]
    K --> W["Writer (1 to 6 pods, scaled by KEDA)"]
    W --> C["Citus: coordinator and 2 workers"]
    W --> DLQ["Kafka: dead-letter topic"]
    K --> SP["Spark: live statistics"]
    SP --> R["Redis"]
    R --> A
    K --> AR["Spark: lake archiver"]
    AR --> L["Iceberg tables on S3, Glue catalog"]
    AF["Airflow"] --> B["Spark: nightly batch and snapshot expiry"]
    B --> L
```

This is the system as deployed on EKS (Stage 6 onward), with Prometheus, Grafana and
alerts watching it. The API also serves the dashboard, reading the live statistics from
Redis. Locally, the API can also write straight to PostgreSQL or Citus without Kafka,
for the baseline tests ([ingestion modes](docs/local-setup.md#ingestion-modes)).

A daily Airflow pipeline (upgrade 3) runs separately, locally only: it audits and
publishes each day in a local Iceberg lake, then builds the dbt models on DuckDB.

## What was built and tested

Terraform builds an EKS 1.36 cluster in us-east-1, behind an ALB open only to one IP
address. The cluster was created and destroyed in each session, and the leftover checks
after every destroy found nothing running except the kept registries and buckets. The
upgrades came after the seven stages.

| Step | Where | What it added | Result |
|---|---|---|---|
| 1. Foundation | EKS | Network, EKS cluster, gp3 storage, image registries | Built by Terraform in about 15 minutes; nothing left after destroy |
| 2. Core app | EKS | API and Citus (coordinator and 2 workers) behind the ALB | 1,200 of 1,200 pings accepted and stored through the ALB |
| 3. Kafka | EKS | 3-broker Kafka (Strimzi), API in Kafka mode, dead-letter topic | Writer outage: 600 of 600 stored 21 s after it came back. Broker loss: back in 29 s, 900 of 900 stored, no failed request |
| 4. Autoscaling and monitoring | EKS | KEDA scaling the writer on Kafka backlog; Prometheus, Grafana, alerts | 36,000 waiting pings: 1 → 5 → 6 writers in 39 s, all stored in 67 s, 0 lost, 0 duplicates |
| 5. Streaming | EKS | Spark live statistics into Redis, checkpoint on S3 | Spark matched the database in 14 of 14 minutes; after the driver was deleted, nothing was counted twice |
| 6. Data lake | EKS | Iceberg on S3 with Glue; archiver, backfill, batch and snapshot-expiry jobs; Airflow; no access keys | 18,000 of 18,000 pings archived once across a driver restart; batch matched the database in 867 of 867 cell-minutes |
| 7. Load testing | EKS | k6 on its own Spot node inside the cluster | 750 pings/s with 2 API pods (p95 59 ms); at 1,000/s the API ran out of CPU (23.7% errors); with 4 pods the writers were the limit at about 980/s. 315,002 accepted pings stored exactly once |
| [CI/CD](.github/workflows/ci.yml) | GitHub Actions | Lint and tests on Python 3.11 and 3.12, Terraform, manifests, PowerShell, secret, infrastructure and image scans, docs links | Runs on every push and pull request |
| [Analytics](analytics/README.md) | Laptop and CI | dbt star schema on DuckDB, 81 tests as a publish gate, JSON Schema contract for the pings topic | Bad or stale data blocked; a duplicate-counting bug found in the batch job and fixed |
| [Lakehouse at scale](docs/upgrade-results.md#upgrade-1-lakehouse-at-real-scale) | One EC2 Spot machine | 202 million pings in Iceberg, six table layouts on Spark and Athena, Write-Audit-Publish | Whole-table Spark query 69.8 s → 4.4 s; planted bad day blocked; Athena scanned the least on the untuned table for 3 of 5 queries |
| [Orchestration](docs/upgrade-results.md#upgrade-3-orchestration) | Laptop (WSL) | Daily Airflow 3.1 DAG: Write-Audit-Publish, dbt build and gate, per-day publish | Late data reprocessed with no duplicates; bad day blocked; backfill run twice with identical checksums |

**What these numbers are, and are not:** one session per stage, in one Availability
Zone on 3 to 4 m5.xlarge nodes, with k6 inside the cluster and no ALB in the load path.
They show where each configuration stops and why, not production capacity. The seven
EKS sessions cost about $8.10 in total, estimated from list prices
([billed amounts](docs/aws-results.md#billed-cost)). The full
[Stage 7 load ladder](docs/aws-results.md#stage-7-load-testing) has every step.

## Key engineering findings

- **The API is the first limit, locally and on EKS.** Each API pod runs one Python
  process, which can use about one CPU core. On EKS both API pods were at about 0.9
  core at 1,000 pings/s, and the health check then restarted them, turning slow answers
  into failed ones. With 4 pods, the writers became the limit at about 980 pings/s
  ([lessons 52 to 54](docs/aws-lessons-learned.md#52-the-health-check-turned-an-overloaded-api-into-a-restarting-one)).
- **Timed-out requests can still be stored, and retries can create duplicates.**
  Vehicle sequence numbers and idempotent inserts address this at the database.

## Run it locally

GeoPulse was first built in phases on a local kind cluster on Windows. With Docker
Desktop (WSL2), kind, kubectl, Helm and PowerShell installed, from the repository root:

```powershell
New-Item -ItemType Directory -Force .geopulse | Out-Null
kind create cluster --name geopulse --config .\infra\kind\cluster.yaml --kubeconfig .\.geopulse\kubeconfig --wait 120s
.\infra\kubernetes\phase1\deploy.ps1
.\infra\loadtest\run.ps1 -Rates 500,750,1000 -DurationSeconds 30
```

This runs the direct PostgreSQL baseline. Kafka mode, each phase's status and the
[local load results](docs/local-setup.md#local-load-results) are in
[docs/local-setup.md](docs/local-setup.md). The daily Airflow pipeline runs in WSL with
the scripts in [infra/airflow/local/](infra/airflow/local/).

## Limitations and next steps

- The EKS load test was one session in one Availability Zone, without the ALB in the
  load path, and reached about 10% of the 10,000-vehicle target. These are not
  production capacity claims. The local results share one laptop between the system
  and the load generator.
- The dbt models and the daily Airflow pipeline have run only locally and in CI,
  not against the lake on AWS.
- The simulator does not follow real roads yet, and the Phase 7 kind manifests have not
  been run ([local setup](docs/local-setup.md#phase-7-data-lake-and-batch-analytics)).
- Next steps (scaling toward 10,000 vehicles, multiple Availability Zones, TLS and a
  domain, Secrets Manager) are in
  [What I'd do next](docs/aws-lessons-learned.md#what-id-do-next) and
  [the upgrade plan](docs/upgrade-1.md).

## Repository layout

```text
app/            API, models, and database writer
simulator/      Vehicle ping generator
streaming/      Spark jobs: live statistics, lake archiver, batch, lakehouse experiment
analytics/      dbt models, quality tests and the pings data contract
orchestration/  Daily Airflow pipeline: the DAG, its jobs and tests
infra/          Kubernetes (kind and EKS), Kafka, monitoring, Airflow, Terraform, and load tests
tools/          Documentation capture tool (images from real, redacted output) and link checker
tests/          Automated tests
docs/           Results, lessons learned, local setup, and the engineering notebook
```

## License

MIT License. See [LICENSE](LICENSE).

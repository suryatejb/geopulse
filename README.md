# GeoPulse

[![CI](https://github.com/suryatejb/geopulse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/suryatejb/geopulse/actions/workflows/ci.yml)

GeoPulse is a real-time vehicle-tracking data platform. Vehicles send GPS pings to an
API; Kafka buffers them; a writer stores them in sharded PostgreSQL (Citus); Spark
turns them into live per-area statistics; and an Iceberg data lake on S3 keeps the
history for batch analytics. It is designed for up to 10,000 vehicles (~600k
pings/min). It was built on a local Kubernetes (kind) cluster, then deployed and tested
on Amazon EKS with Terraform in seven stages.

Tech stack: Python (FastAPI), Kafka (Strimzi), Spark Structured Streaming, PostgreSQL/Citus, Redis, Apache Iceberg, AWS (EKS, S3, Glue, ALB), Airflow, Kubernetes, Terraform, KEDA, Prometheus, Grafana, k6.

**Headline results on EKS:**

- **750 pings/s with 2 API pods, about 980 pings/s with 4**, every accepted ping stored
  exactly once: about 10% of the 10,000-vehicle target.
- **0 lost, 0 duplicates:** in the two load-test steps checked, every accepted ping
  (315,002) was in Citus exactly once.
- **Writer outage:** 600 of 600 pings accepted while the database writer was stopped,
  all stored once 21 seconds after it came back.
- **Live vs batch:** the nightly batch over the data lake matched the database in 867
  of 867 map-cell minutes.

![The GeoPulse dashboard on EKS through the ALB, updating while the simulator runs (sped up, frames 5 s apart)](docs/img/aws/stage5/stage5-dashboard-live.gif)

*The dashboard on EKS, through the ALB, December 16, 2026: live per-cell statistics
from Spark, read from Redis. Headless browser capture, sped up: frames 5 s apart,
each shown for 0.5 s.*

**Details:** [AWS results](docs/aws-results.md) ·
[AWS lessons learned](docs/aws-lessons-learned.md#highlights) ·
[Terraform runbook](infra/terraform/aws/README.md) ·
[Run it locally](docs/local-setup.md) ·
[Engineering notes](docs/engineering-notes.md)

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

## Results

| Test | Where | Result |
|---|---|---|
| Load ladder, k6 on its own node | EKS, Stage 7 | 750 pings/s with 2 API pods (0 errors, p95 59 ms). At 1,000 pings/s the API's two single-process pods ran out of CPU and 23.7% of pings failed. With 4 API pods, 1,000 pings/s were all accepted (p95 52 ms) and the 6 writers became the limit at about 980 pings/s. 0 lost, 0 duplicates |
| Writer outage | EKS, Stage 3 | 600 of 600 accepted while the writer was stopped; all stored once 21 s after it came back |
| Broker loss | EKS, Stage 3 | A Kafka broker deleted during a run: no failed request, back in 29 s on the same disk, 900 of 900 stored |
| Autoscaling | EKS, Stage 4 | 36,000 waiting pings: 1 → 5 → 6 writers in 39 s, all stored in 67 s, 0 lost, 0 duplicates |
| Live statistics vs database | EKS, Stage 5 | 14 of 14 minutes matched; after the Spark driver was deleted, nothing was counted twice |
| Data lake | EKS, Stage 6 | 18,000 of 18,000 pings archived once across a driver restart; batch = database in 867 of 867 cell-minutes |
| Direct PostgreSQL baseline | kind | Breaks at ~500 pings/s: p95 33 ms at 500/s, 3,929 ms at 600/s, timeouts at 700/s |
| Kafka ingestion | kind | 500/600/700 pings/s: p95 8.3/6.1/5.8 ms, zero failed requests |
| Writer outage | kind | 120 pings acknowledged while the writer was stopped; all stored once, 5.21 s catch-up |

![Stage 7 results: 250, 500 and 750 pings/s pass with 2 API pods; 1,000/s fails on API errors; with 4 API pods 1,000/s has 0 errors and the writers store 983/s](docs/img/aws/stage7/stage7-ladder-table.png)

*The Stage 7 load ladder and its follow-up on EKS, December 16 to 17, 2026. Rendered
from real terminal output; "API PODS" shows "-" for the ladder rows, which ran with 2.*

**What these numbers are, and are not:** on EKS, one session per stage, in one
Availability Zone, on 4 × m5.xlarge nodes, with k6 inside the cluster and no ALB in
the load path. On kind, single runs on one laptop; the baseline and Kafka runs were
not controlled like-for-like experiments. They show where each configuration stops
and why, not production capacity.

## AWS deployment

Terraform builds an EKS 1.36 cluster in us-east-1, with nodes and disks in one
Availability Zone, behind an ALB open only to one IP address. The cluster is created
and destroyed each session; after every destroy, the leftover checks found nothing
running except the kept registries and buckets. The stages follow the local phases:

| Stage | What it added | Local phase |
|---|---|---|
| 1. Foundation | Network, EKS 1.36 cluster (3 m5.xlarge nodes, 4 since Stage 6), gp3 storage, image registries | – |
| 2. Core app | API and Citus (coordinator and two workers on gp3 volumes) behind the ALB | 1, 4 |
| 3. Kafka | 3-broker Kafka (Strimzi, each message on 3 brokers), API in Kafka mode, dead-letter topic | 2 |
| 4. Autoscaling and monitoring | KEDA scaling the writer on the Kafka backlog; Prometheus, Grafana and alerts | 5, 6 |
| 5. Streaming | Redis and the Spark live-statistics job, its checkpoint on S3 through Pod Identity | 3 |
| 6. Data lake | Iceberg on S3 with the Glue catalog; archiver, backfill, batch and snapshot-expiry jobs; Airflow; Pod Identity with no access keys | 7 |
| 7. Load testing | k6 as a Kubernetes Job on its own Spot node, sending to the API inside the cluster | 1 (in-cluster k6) |

The Stage 7 session took 91 minutes and cost about $1.65 (estimated from list prices;
the billed amounts are in the [results](docs/aws-results.md#billed-cost)).

## Engineering findings

- **The API is the first limit, locally and on EKS.** Each API pod runs one Python
  process, which can use about one CPU core. Locally the API reached about one core
  while PostgreSQL used about 0.13. On EKS both API pods were at about 0.9 core at
  1,000 pings/s; the health check then restarted them, turning slow answers into
  failed ones. With 4 pods, the writers became the limit at about 980 pings/s
  ([lessons 52 to 54](docs/aws-lessons-learned.md#52-the-health-check-turned-an-overloaded-api-into-a-restarting-one)).
- Timed-out requests can still be stored; retries can create duplicates. Vehicle
  sequence numbers and idempotent inserts address this at the database.
- Kafka decouples ingestion from database writes and can buffer pings during a
  writer outage; the small recovery tests are not a guarantee for every failure.
- [CI](.github/workflows/ci.yml) checks every push and pull request: lint and all
  tests on Python 3.11 and 3.12 (none skipped), Terraform validation, the EKS
  manifests against Kubernetes schemas, the PowerShell scripts on Windows PowerShell
  5.1, secret and infrastructure scans, an API image scan, and the docs' links.
- [Analytics](analytics/README.md): a dbt star schema over the archived pings (trips,
  vehicle history, cells) behind a test gate that blocks bad or stale data, with a
  JSON Schema contract for the pings topic. Comparing it with the batch job showed the
  batch counted a retried ping twice, fixed in upgrade 1
  ([upgrade lessons, entry 8](docs/upgrade-lessons.md#8-the-batch-job-counts-a-retried-ping-twice)).
- [Lakehouse at scale](docs/upgrade-results.md#upgrade-1-lakehouse-at-real-scale): on
  202 million pings in Iceberg, layout tuning cut Spark's whole-table query from 69.8 s
  to 4.4 s, Write-Audit-Publish blocked a day with a planted bug, and Athena scanned
  the least on the untuned, arrival-ordered table for three of five queries.
- [Orchestration](docs/upgrade-results.md#upgrade-3-orchestration): an Airflow 3.1 DAG
  runs the lake and dbt jobs as a daily pipeline. Late data reprocesses its own day
  with no duplicates, a bad day is blocked with the published tables unchanged, and a
  backfill run twice gives identical checksums.

## Run it locally

GeoPulse was first built in phases on a local kind cluster on Windows:
0 Kubernetes and monitoring, 1 direct-write baseline, 2 Kafka ingestion, 3 live
statistics, 4 Citus sharding, 5 backlog autoscaling, 6 observability and failure
testing, 7 data lake (run on EKS; its kind manifests are not run). On Windows, install
Docker Desktop with WSL2, kind, kubectl, Helm, and PowerShell, then from the
repository root:

```powershell
New-Item -ItemType Directory -Force .geopulse | Out-Null
kind create cluster --name geopulse --config .\infra\kind\cluster.yaml --kubeconfig .\.geopulse\kubeconfig --wait 120s
.\infra\kubernetes\phase1\deploy.ps1
.\infra\loadtest\run.ps1 -Rates 500,750,1000 -DurationSeconds 30
```

This runs the direct PostgreSQL baseline. Kafka mode, each phase's status and how-to,
and the local results are in [docs/local-setup.md](docs/local-setup.md).

## Limitations and next steps

- The local results share one laptop between the system and the load generator. The
  EKS load test does not: k6 ran on its own node inside the cluster. But it was one
  session in one Availability Zone on 4 × m5.xlarge nodes, without the ALB in the load
  path, and it reached about 10% of the 10,000-vehicle target. These are not
  production capacity claims.
- Early simulator-based benchmarks were distorted by the load generator and Windows
  networking; in-cluster k6 replaced them for the baseline. See the
  [diagnosis](docs/engineering-notes.md#component-timing-diagnosis-november-13-2026)
  and [k6 baseline](docs/engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes).
- The simulator does not follow real roads yet.
- The Phase 7 kind manifests have not been run, and the kind Airflow is not yet updated
  for the DAG's new job templates.
- Next steps (scaling toward 10,000 vehicles, multiple Availability Zones, TLS and a
  domain, Secrets Manager, CI) are in
  [What I'd do next](docs/aws-lessons-learned.md#what-id-do-next), and developed
  further in [the upgrade plan](docs/upgrade-1.md).

## Repository layout

```text
app/         API, models, and database writer
simulator/   Vehicle ping generator
streaming/   Spark jobs: live statistics, lake archiver, batch
analytics/   dbt models, quality tests and the pings data contract
infra/       Kubernetes (kind and EKS), Kafka, monitoring, Airflow, Terraform, and load tests
tools/       Documentation capture tool (images from real, redacted output) and link checker
tests/       Automated tests
docs/        Results, lessons learned, local setup, and the engineering notebook
```

## License

MIT License. See [LICENSE](LICENSE).

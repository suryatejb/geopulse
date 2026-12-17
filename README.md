# GeoPulse

GeoPulse is a real-time vehicle-tracking data platform designed to simulate up to 10,000 vehicles
(~600k pings/min). It runs locally on Kubernetes with Spark Structured Streaming live statistics and
sharded PostgreSQL (Citus) storage, and the whole system (API, Kafka, writer, Citus, live statistics,
data lake) has been deployed and tested on Amazon EKS with Terraform: see
[AWS deployment](#aws-deployment). Load-tested on EKS, it took 750 pings/s with 2 API pods and about
980 pings/s with 4, every accepted ping stored exactly once: about 10% of the 10,000-vehicle target.

## Architecture

```mermaid
flowchart LR
    S[Simulator] --> A[API]
    A --> K[Kafka: pings topic]
    K --> SP[Spark Streaming] --> R[Redis]
    K --> W[Database writer]
    W --> DLQ[Kafka: DLQ]
    W --> P[PostgreSQL baseline]
    W -. "Citus mode" .-> C[Citus coordinator]
    A -. "direct-write baseline mode" .-> P
    A -. "direct-write Citus mode" .-> C
    C --> C1[Worker 1]
    C --> C2[Worker 2]
```

The API defaults to direct PostgreSQL writes; after deploying Kafka, enable it with
`.\infra\kubernetes\phase1\deploy.ps1 -IngestionMode kafka`. The Citus setup also
supports Kafka ingestion through a separate [mode switch](docs/engineering-notes.md#phase-4-sharding-with-citus).
See the [Kafka](docs/engineering-notes.md#phase-2-kafka) and
[Citus](docs/engineering-notes.md#phase-4-sharding-with-citus) notes.

## AWS deployment

**Status:** all seven stages are done: 1 (EKS foundation), 2 (core app), 3 (Kafka),
4 (KEDA autoscaling and monitoring), 5 (streaming: Redis and Spark), 6 (data lake:
Iceberg, Glue and Airflow) and 7 (load testing). The sections after this one (Key
results onward) are from the local kind cluster, except the first row of Key results.

![The GeoPulse dashboard on EKS through the ALB, updating while the simulator runs (sped up, frames 5 s apart)](docs/img/aws/stage5/stage5-dashboard-live.gif)

*The dashboard on EKS, through the ALB, December 16, 2026: live per-cell statistics
from Spark, read from Redis. Headless browser capture, sped up: frames 5 s apart,
each shown for 0.5 s.*

**Writer outage on EKS:** with the database writer stopped, the API kept
accepting pings into Kafka. 600 of 600 were accepted, the Kafka backlog grew to
600 while Citus stayed flat, and 21 seconds after the writer came back all 600
were stored, each exactly once: 0 lost, 0 duplicates.

**Live vs batch on EKS:** the nightly batch job, run over the data lake, matched
the pings in Citus in 867 of 867 map-cell minutes. The live statistics matched the
batch everywhere except 3 cells, the ones where the test had sent pings 138 seconds
late on purpose: the live job drops late pings, the batch counts them.

- Terraform builds an EKS 1.36 cluster in us-east-1 (3 nodes, 4 since Stage 6),
  nodes and disks in one Availability Zone. It is created and destroyed each
  session.
- Stage 2 ran the API and Citus (coordinator and two workers on gp3 volumes)
  behind an ALB open only to my IP.
- Stage 3 added a 3-broker Kafka cluster (Strimzi, each message on 3 brokers) and
  switched the API to Kafka. Deleting a broker during a run failed no request; it
  was back in 29 seconds on the same disk. Bad messages end up in a dead-letter
  topic instead of the database.
- Stage 4 added KEDA autoscaling, Prometheus, Grafana and alerts. With 36,000
  pings waiting, the writer scaled from 1 to 6 pods, stored them all in 67 seconds
  (0 lost, 0 duplicates) and went back to 1 pod 5 minutes later.
- Stage 5 added Redis and the Spark live-statistics job (Spark Operator), with its
  checkpoint on S3 through Pod Identity instead of a shared disk. In 14 of 14
  minutes compared, every cell's vehicle count and average speed matched the
  pings in Citus. After the driver was deleted, a new one continued at the next
  batch, and its first batch was stored 76 seconds after the deletion. Nothing
  was counted twice.
- Stage 6 added the data lake: Iceberg tables on S3 cataloged in AWS Glue, an
  archiver that copies every Kafka message into the lake once a minute, backfill,
  batch and snapshot-expiry Spark jobs, and Airflow starting them through the
  Spark Operator. The jobs use Pod Identity with no access keys, limited to the
  session's lake. All 18,000 pings of a run reached the lake once (0 lost, 0
  duplicates), across a deleted archiver driver.
- Stage 7 load-tested the Stage 6 system (without Airflow) with k6 running as a
  Kubernetes Job on its own Spot node, sending to the API inside the cluster, in
  3-minute steps from 250 pings/s up. With 2 API pods it took 750 pings/s with 0
  errors (p95 59 ms). At 1,000 pings/s the API broke first: each pod is one Python
  process, both ran out of CPU, the health check restarted them, and 23.7% of the
  pings failed. With 4 API pods, the only change, 1,000 pings/s were all accepted
  (p95 52 ms), and the 6 writers became the limit at about 980 pings/s. In both
  steps checked, every accepted ping (315,002) was in Citus exactly once.
- Each session builds the cluster, runs the tests and destroys it. The Stage 7
  session was 91 minutes, about $1.65 (estimated from list prices; the billed
  amounts are in the results). After every destroy, the leftover checks found
  nothing running except the kept registries and buckets.

![Stage 7 results: 250, 500 and 750 pings/s pass with 2 API pods; 1,000/s fails on API errors; with 4 API pods 1,000/s has 0 errors and the writers store 983/s](docs/img/aws/stage7/stage7-ladder-table.png)

*The Stage 7 ladder and its follow-up on EKS, December 16 to 17, 2026. Rendered from
real terminal output; "API PODS" is blank for the ladder rows, which ran with 2.*

**What these numbers are, and are not:** one session per stage, in one Availability
Zone, on 4 × m5.xlarge nodes, with k6 inside the cluster and no ALB in the load
path. They show where this configuration stops and why, not production capacity.

![Writer outage: backlog grows to 600 while the writer is stopped, then drains to 0 with 600 of 600 stored](docs/img/aws/stage3/stage3-test-b-writer-outage.png)

*Rendered from real terminal output (PowerShell), December 15, 2026.*

Details: [AWS results](docs/aws-results.md) ·
[AWS lessons learned](docs/aws-lessons-learned.md) ·
[Terraform runbook](infra/terraform/aws/README.md)

## Key results

| Test | Result |
|---|---|
| EKS load test (AWS Stage 7) | 750 pings/s with 2 API pods (0 errors, p95 59 ms); about 980 pings/s with 4 API pods, the writers then the limit; 0 lost, 0 duplicates. About 10% of the 10,000-vehicle target. [Details](docs/aws-results.md#stage-7-load-testing) |
| Direct PostgreSQL baseline | Breaks at ~500 pings/s: p95 33 ms at 500/s, 3,929 ms at 600/s, and timeouts at 700/s. |
| Kafka ingestion (highest rate tested) | At 500/600/700 pings/s, p95 was 8.3/6.1/5.8 ms, with zero failed requests. |
| Writer outage | 120 pings were acknowledged while the writer was stopped; all were stored exactly once after restart, with 5.21 s catch-up. |

![p95 latency versus target rate for the documented PostgreSQL baseline and Kafka runs](docs/img/p95-latency-vs-target-rate.svg)

*p95 latency per target rate, from the documented local runs (kind cluster on one laptop); logarithmic scale.*

Apart from the EKS row, these are single local runs on one laptop, not production capacity claims.
The [baseline](docs/engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes)
and [Kafka comparison](docs/engineering-notes.md#kafka-comparison-november-21-2026) were not controlled like-for-like experiments.

## Key engineering findings

- The API process was the bottleneck at about one CPU core, not PostgreSQL at
  about 0.13 core.
- Timed-out requests can still be stored; retries can create duplicates. Vehicle
  sequence numbers and idempotent inserts address this at the database.
- Kafka decouples ingestion from database writes and can buffer pings during a
  writer outage; the small recovery test is not a guarantee for every failure.

## Roadmap

| Phase | What | Status |
|---|---|---|
| 0 | Kubernetes and monitoring | Done |
| 1 | Simulator, API, PostgreSQL baseline | Done |
| 2 | Kafka ingestion and database writer | Done |
| 3 | Streaming area statistics and dashboard | Done |
| 4 | Citus sharding and migration | Done |
| 5 | Backlog-based autoscaling and infrastructure as code | Done (local experiment) |
| 6 | Alerts, tracing, and failure testing | Complete for the bounded local scope |
| 7 | Data lake and batch analytics | Done on EKS (AWS Stage 6); the kind manifests are not run |
| AWS | EKS migration with Terraform: foundation, core app, Kafka, KEDA autoscaling and monitoring, streaming, data lake, load testing (Stages 1 to 7) | Done; next steps in [lessons learned](docs/aws-lessons-learned.md#what-id-do-next) |

## Quickstart

On Windows, install Docker Desktop with WSL2, kind, kubectl, Helm, and PowerShell. Start Docker Desktop and
run these commands from the repository root; deployment requires at least 2 GiB free host memory. The load
test writes pings to the database.

```powershell
New-Item -ItemType Directory -Force .geopulse | Out-Null
kind create cluster --name geopulse --config .\infra\kind\cluster.yaml --kubeconfig .\.geopulse\kubeconfig --wait 120s
.\infra\kubernetes\phase1\deploy.ps1
.\infra\loadtest\run.ps1 -Rates 500,750,1000 -DurationSeconds 30
```

This runs the direct PostgreSQL baseline, not the full streaming stack. See the notebook for
[monitoring](docs/engineering-notes.md#prometheus-and-grafana), [Kafka](docs/engineering-notes.md#phase-2-kafka),
[Citus](docs/engineering-notes.md#phase-4-sharding-with-citus), and [memory troubleshooting](docs/engineering-notes.md#running-with-limited-memory).

### Kafka mode

From the repository root in PowerShell, deploy Strimzi and Kafka, then switch the API to Kafka ingestion
and repeat the in-cluster load test. Kafka needs about 2.5 GiB of extra memory; turn monitoring off if needed.

```powershell
$env:KUBECONFIG = (Resolve-Path .\.geopulse\kubeconfig).Path
helm repo add strimzi https://strimzi.io/charts/ --force-update
kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install strimzi strimzi/strimzi-kafka-operator --namespace kafka --version 1.3.1 -f .\infra\kafka\strimzi-values.yaml --wait --timeout 6m
kubectl apply -f .\infra\kafka\cluster.yaml
kubectl -n kafka wait kafka/geopulse --for=condition=Ready --timeout=600s
kubectl apply -f .\infra\kafka\topics.yaml
.\infra\kubernetes\phase1\deploy.ps1 -IngestionMode kafka
.\infra\loadtest\run.ps1 -Rates 500,600,700 -DurationSeconds 30
```

### Phase 5: Kafka backlog autoscaling

**Status:** Local live validation is complete as an experiment. The cluster is
Kubernetes 1.37, outside KEDA 2.21.1's tested range, so this is not a
production compatibility claim.

Phase 5 uses Terraform and Helm 3 to install KEDA and create a `ScaledObject` for the
existing Citus Kafka writer. It requires the three-node GeoPulse kind cluster,
Kafka with the six-partition `pings` topic, and the API already switched to
Citus Kafka mode. The script checks these prerequisites and the Kubernetes
version before Terraform can make changes.

From the repository root, switch to Kafka mode and deploy the autoscaler:

```powershell
.\infra\kubernetes\phase4\kafka-mode.ps1 -Mode kafka
.\infra\kubernetes\phase5\deploy.ps1
```

Terraform will ask for approval before applying. KEDA keeps at least one writer
running, scales up to six consumers (the topic's partition count) when the
consumer-group backlog grows, and waits ten minutes before scaling down. These
are initial tuning values, not measured capacity results. Terraform manages
KEDA and its scaler only; the kind cluster and Phase 0-4 resources still use
their existing setup scripts and manifests.

The current local cluster is Kubernetes 1.37; KEDA 2.21.1 is officially tested
only through 1.36. This local trial explicitly opts in to that untested version.
Optional workloads are paused to free memory; the trial uses a 2.0 GiB Phase 4
check and a 1.25 GiB Phase 5 check. These values are specific to this
resource-constrained test, not general recommendations:

```powershell
.\infra\kubernetes\phase4\kafka-mode.ps1 -Mode kafka -MinimumFreeGiB 2.0
.\infra\kubernetes\phase5\deploy.ps1 -AllowUntestedKubernetesVersion -MinimumFreeGiB 1.25
```

This is an experimental compatibility test, not a supported configuration.

Check the `ScaledObject`, HPA, writer replicas, and Kafka consumer lag while
testing. Before switching back to direct Citus writes, remove the Phase 5
resources with `terraform -chdir=infra/terraform/phase5 destroy`; then use
`.\infra\kubernetes\phase4\kafka-mode.ps1 -Mode postgres` to pause producers,
drain Kafka, and stop the writer safely. See the
[Phase 5 engineering notes](docs/engineering-notes.md#phase-5-backlog-autoscaling).

### Phase 6: observability and controlled failure testing

**Status:** Complete for the agreed bounded local scope, using lightweight
fault tests instead of Chaos Mesh. Chaos Mesh, internal network impairment,
high-load failures, and cluster loss remain unverified.

The API exposes bounded-cardinality request counters and latency histograms at
`/metrics`. OpenTelemetry trace context is propagated from an API request
through Kafka to the database writer when the optional OTLP endpoint is enabled.
The local Jaeger backend stores traces in memory only. Prometheus rules cover
API server errors, Kafka backlog, and writer availability; Alertmanager sends
firing and resolved notifications to the cluster-internal API log. The Grafana
dashboard shows request rate, 5xx rate, p95 latency, and writer lag.

The Kafka backlog alert starts above 1,000 messages for two minutes; it is an
initial local threshold, not a measured SLO. Configuration is in
[`infra/monitoring/`](infra/monitoring/) and
[`infra/kafka/cluster.yaml`](infra/kafka/cluster.yaml). Alerting uses the
existing monitoring stack and the Kafka exporter; it does not send data to an
external SaaS service.

On December 4, 2026, a staged low-footprint rollout verified API → Kafka →
writer tracing using one synthetic ping, then removed the test row. Prometheus
scrapes the API and Kafka exporter; a temporary alert fired and resolved through
Alertmanager; Grafana's four-panel dashboard was visually inspected. Host memory
readings ranged from 1.48 to 2.36 GiB free during this stage. This is a
light-load observation, not a guaranteed memory requirement.

A controlled writer outage accepted 12 pings while the writer was stopped;
all 12 were stored once after recovery, and the writer-unavailable alert fired
and resolved. A separate small broker-replacement drill stored all 15 accepted
test sequences once. A client-side delay test and synthetic backlog-threshold
test also passed. These checks do not prove reliability under high load or
loss of the cluster. See the
[Phase 6 runbook and limitations](docs/engineering-notes.md#phase-6-observability-and-controlled-failure-testing)
for the remaining validation.

### Phase 7: data lake and batch analytics

**Status:** Done on EKS. Phase 7 was first deployed as AWS Stage 6: Iceberg on
S3 with the Glue catalog, Pod Identity, and Airflow starting the batch through the
Spark Operator. The archive, backfill, live-vs-batch, snapshot-expiry and Airflow
tests passed there ([results](docs/aws-results.md#stage-6-data-lake-phase-7)). The
kind manifests (MinIO, standalone Airflow) are checked in but have not been run,
and the kind Airflow is not yet updated for the DAG's new job templates.

The archiver is designed to preserve each Kafka record's original bytes and
topic/partition/offset, including records that cannot be parsed as pings. It
also extracts ping fields for later analytics and writes by event day to an
Iceberg table (in MinIO on kind, in S3 on EKS). The batch job calculates busiest H3 cells and hourly
traffic counts from valid pings and writes them to an Iceberg report table.
The backfill generator defaults to 10,000 records across seven days and caps a
run at 100,000 records; on EKS it wrote 10,000 records to the lake twice with
the same run ID and still had 10,000 rows. The Spark
checkpoint is required for restart-safe streaming; losing or replacing it is
not covered by an exactly-once claim.
The 30-day and billion-ping figures in the project plan are examples, not the
initial local test size. See the
[Phase 7 implementation notes](docs/engineering-notes.md#phase-7-data-lake-and-batch-analytics).
The deployment script defaults to a 4-GiB free-host-memory guard. This is a
protective preflight, not a measured safe capacity threshold.

## Phase 0: Kubernetes and monitoring

Kind runs a local Kubernetes cluster with Prometheus and Grafana for CPU and memory visibility. The
monitoring setup supports later measurements. [Setup and monitoring](docs/engineering-notes.md#phase-0-the-kubernetes-playground).

## Phase 1: Direct-write baseline

The simulator sends validated GPS pings to an API backed by PostgreSQL. In-cluster k6 exposed the API
bottleneck and rising latency at 600 pings/s. [Baseline measurements](docs/engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes).

## Phase 2: Kafka ingestion

Strimzi manages Kafka; a separate writer stores consumed pings idempotently, and malformed messages go to
a DLQ. Local load and writer-outage checks measured ingestion latency and recovery.
[Kafka and recovery details](docs/engineering-notes.md#phase-2-kafka).

## Phase 3: Live statistics

Spark groups pings into one-minute event-time windows by H3 cell and vehicle using a one-minute watermark;
Redis holds vehicle counts and average speeds. Recovery testing verified Redis data survived a pod restart
and Spark resumed from its checkpoint to ingest a new batch. A dashboard shows the latest completed minute.
[Streaming details](docs/engineering-notes.md#phase-3-live-statistics).

## Phase 4: Citus sharding

The Citus setup distributes pings by vehicle ID across a coordinator and two workers. Local checks
verified migration, direct writes, Kafka-to-Citus writes, duplicate handling, and guarded rollback.
In one 500-pings/s Kafka-to-Citus run, all 15,001 requests were acknowledged and the writer later
drained; query measurements compared one-shard and cross-shard operations.
[Citus details](docs/engineering-notes.md#phase-4-sharding-with-citus).

## Limitations

- The local results share one laptop between the system and the load generator. The EKS load test
  does not: k6 ran on its own node inside the cluster. But it was one session in one Availability
  Zone on 4 × m5.xlarge nodes, without the ALB in the load path, and it reached about 10% of the
  10,000-vehicle target (750 pings/s with 2 API pods, about 980 with 4). These are not production
  capacity claims. See [Stage 7](docs/aws-results.md#stage-7-load-testing).
- Early simulator-based benchmarks were distorted by the load generator and Windows networking; in-cluster
  k6 replaced them for the baseline. See the [diagnosis](docs/engineering-notes.md#component-timing-diagnosis-november-13-2026)
  and [k6 baseline](docs/engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes).
- The simulator does not follow real roads yet.

## Repository layout

```text
app/         API, models, and database writer
simulator/   Vehicle ping generator
streaming/   Spark streaming and Redis sink
infra/       Kubernetes, Kafka, monitoring, and load tests
tests/       Automated tests
docs/        Detailed engineering notebook
```

## License

MIT License. See [LICENSE](LICENSE).

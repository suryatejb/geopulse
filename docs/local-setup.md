# Running GeoPulse locally (kind)

GeoPulse was built phase by phase on a local [kind](https://kind.sigs.k8s.io/) cluster
on Windows before it moved to Amazon EKS. This page has the local setup, the ingestion
modes and each phase's status and how-to. For the overview, see the
[README](../README.md); for the detailed notebook, the
[engineering notes](engineering-notes.md).

## Ingestion modes

The API defaults to direct PostgreSQL writes; after deploying Kafka, enable it with
`.\infra\kubernetes\phase1\deploy.ps1 -IngestionMode kafka`. The Citus setup also
supports Kafka ingestion through a separate [mode switch](engineering-notes.md#phase-4-sharding-with-citus).
See the [Kafka](engineering-notes.md#phase-2-kafka) and
[Citus](engineering-notes.md#phase-4-sharding-with-citus) notes.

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
[monitoring](engineering-notes.md#prometheus-and-grafana), [Kafka](engineering-notes.md#phase-2-kafka),
[Citus](engineering-notes.md#phase-4-sharding-with-citus), and [memory troubleshooting](engineering-notes.md#running-with-limited-memory).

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

## Local load results

| Test | Result |
|---|---|
| Direct PostgreSQL baseline | Breaks at ~500 pings/s: p95 33 ms at 500/s, 3,929 ms at 600/s, and timeouts at 700/s. |
| Kafka ingestion (highest rate tested) | At 500/600/700 pings/s, p95 was 8.3/6.1/5.8 ms, with zero failed requests. |
| Writer outage | 120 pings were acknowledged while the writer was stopped; all were stored exactly once after restart, with 5.21 s catch-up. |

![p95 latency versus target rate for the documented PostgreSQL baseline and Kafka runs](img/p95-latency-vs-target-rate.svg)

*p95 latency per target rate, from the documented local runs (kind cluster on one laptop); logarithmic scale.*

These are single local runs on one laptop, not production capacity claims. The load test on EKS,
with k6 on its own node, is in [AWS results, Stage 7](aws-results.md#stage-7-load-testing).
The [baseline](engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes)
and [Kafka comparison](engineering-notes.md#kafka-comparison-november-21-2026) were not controlled like-for-like experiments.

## Phase 0: Kubernetes and monitoring

Kind runs a local Kubernetes cluster with Prometheus and Grafana for CPU and memory visibility. The
monitoring setup supports later measurements. [Setup and monitoring](engineering-notes.md#phase-0-the-kubernetes-playground).

## Phase 1: Direct-write baseline

The simulator sends validated GPS pings to an API backed by PostgreSQL. In-cluster k6 exposed the API
bottleneck and rising latency at 600 pings/s. [Baseline measurements](engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes).

## Phase 2: Kafka ingestion

Strimzi manages Kafka; a separate writer stores consumed pings idempotently, and malformed messages go to
a DLQ. Local load and writer-outage checks measured ingestion latency and recovery.
[Kafka and recovery details](engineering-notes.md#phase-2-kafka).

## Phase 3: Live statistics

Spark groups pings into one-minute event-time windows by H3 cell and vehicle using a one-minute watermark;
Redis holds vehicle counts and average speeds. Recovery testing verified Redis data survived a pod restart
and Spark resumed from its checkpoint to ingest a new batch. A dashboard shows the latest completed minute.
[Streaming details](engineering-notes.md#phase-3-live-statistics).

## Phase 4: Citus sharding

The Citus setup distributes pings by vehicle ID across a coordinator and two workers. Local checks
verified migration, direct writes, Kafka-to-Citus writes, duplicate handling, and guarded rollback.
In one 500-pings/s Kafka-to-Citus run, all 15,001 requests were acknowledged and the writer later
drained; query measurements compared one-shard and cross-shard operations.
[Citus details](engineering-notes.md#phase-4-sharding-with-citus).

## Phase 5: Kafka backlog autoscaling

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
[Phase 5 engineering notes](engineering-notes.md#phase-5-backlog-autoscaling).

## Phase 6: observability and controlled failure testing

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
[`infra/monitoring/`](../infra/monitoring/) and
[`infra/kafka/cluster.yaml`](../infra/kafka/cluster.yaml). Alerting uses the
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
[Phase 6 runbook and limitations](engineering-notes.md#phase-6-observability-and-controlled-failure-testing)
for the remaining validation.

## Phase 7: data lake and batch analytics

**Status:** Done on EKS. Phase 7 was first deployed as AWS Stage 6: Iceberg on
S3 with the Glue catalog, Pod Identity, and Airflow starting the batch through the
Spark Operator. The archive, backfill, live-vs-batch, snapshot-expiry and Airflow
tests passed there ([results](aws-results.md#stage-6-data-lake-phase-7)). The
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
[Phase 7 implementation notes](engineering-notes.md#phase-7-data-lake-and-batch-analytics).
The deployment script defaults to a 4-GiB free-host-memory guard. This is a
protective preflight, not a measured safe capacity threshold.

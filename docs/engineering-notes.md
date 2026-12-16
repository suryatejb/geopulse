This is the detailed engineering notebook. For an overview, see [README](../README.md).
# GeoPulse

GeoPulse is a learning project: we build a small real-time vehicle-location
system, measure its limits, and then improve it one phase at a time.

## Phase 0: the Kubernetes playground

The project plan starts with a local three-node Kubernetes cluster and
monitoring. The cluster uses kind: each Kubernetes node runs inside a Docker
container. One node is the control plane, which manages the cluster; two are
workers, which run applications.

On Windows, install and start Docker Desktop with the WSL 2 backend, and install
kind, kubectl, and Helm. From the project folder in PowerShell, create the
cluster using a project-specific kubeconfig rather than changing your default
Kubernetes context:

```powershell
New-Item -ItemType Directory -Force .geopulse | Out-Null
kind create cluster --name geopulse --config .\infra\kind\cluster.yaml --kubeconfig .\.geopulse\kubeconfig --wait 120s
$env:KUBECONFIG = (Resolve-Path .\.geopulse\kubeconfig).Path
kubectl get nodes
```

Set `KUBECONFIG` again when opening a new PowerShell window. The `.geopulse`
folder is ignored by Git because the kubeconfig contains cluster credentials.
The existing Phase 1 API and database still run locally; moving them into
Kubernetes is a separate step.

### Prometheus and Grafana

The local monitoring stack uses the `kube-prometheus-stack` Helm chart version
`93.3.0` and the settings in `infra/monitoring/values.yaml`. Prometheus collects
metrics, node exporters provide CPU and memory measurements for each node,
and Grafana displays them. The checked-in values enable Alertmanager with a
cluster-internal webhook receiver; the existing Helm release must be upgraded
before those settings take effect. Metrics use one-day retention and are not
configured for persistent storage.

To install or recreate monitoring, first set `KUBECONFIG` as above, then
run the following from the project folder. This creates a random Grafana
password only if the secret does not already exist. The password is sent to
Kubernetes over standard input, not put in a command-line argument.

```powershell
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
if ($LASTEXITCODE -ne 0) { throw 'Failed to create monitoring namespace.' }
$existing = kubectl -n monitoring get secret geopulse-grafana-admin --ignore-not-found -o name
if ($LASTEXITCODE -ne 0) { throw 'Failed to check Grafana secret.' }
if (-not $existing) {
    $bytes = New-Object byte[] 24
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    $password = [Convert]::ToBase64String($bytes)
    $secret = @{
        apiVersion = 'v1'
        kind = 'Secret'
        metadata = @{ name = 'geopulse-grafana-admin'; namespace = 'monitoring' }
        type = 'Opaque'
        data = @{
            'admin-user' = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes('admin'))
            'admin-password' = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($password))
        }
    } | ConvertTo-Json -Depth 5 -Compress
    $secret | kubectl apply -f -
    if ($LASTEXITCODE -ne 0) { throw 'Failed to create Grafana secret.' }
    Remove-Variable bytes, password, secret
}

$helmRoot = Join-Path (Resolve-Path .\.geopulse).Path 'helm'
$env:HELM_REPOSITORY_CONFIG = Join-Path $helmRoot 'repositories.yaml'
$env:HELM_REPOSITORY_CACHE = Join-Path $helmRoot 'repository-cache'
New-Item -ItemType Directory -Force $env:HELM_REPOSITORY_CACHE | Out-Null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
if ($LASTEXITCODE -ne 0) { throw 'Failed to add Prometheus Helm repository.' }
helm repo update prometheus-community
if ($LASTEXITCODE -ne 0) { throw 'Failed to update Prometheus Helm repository.' }
helm upgrade --install geopulse-monitoring prometheus-community/kube-prometheus-stack --namespace monitoring --version 93.3.0 -f .\infra\monitoring\values.yaml --wait --timeout 12m
if ($LASTEXITCODE -ne 0) { throw 'Failed to install monitoring.' }
```

To open Grafana, run the following in a PowerShell window and leave it open:

```powershell
kubectl -n monitoring port-forward service/geopulse-monitoring-grafana 3000:80
```

Open <http://127.0.0.1:3000>. The username is `admin`. To see the password on
your own computer, use another PowerShell window with `KUBECONFIG` set:

```powershell
$secret = kubectl -n monitoring get secret geopulse-grafana-admin -o json | ConvertFrom-Json
[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($secret.data.'admin-password'))
```

Keep the password private. In Grafana, open **Dashboards** and search for
**Kubernetes / Compute Resources / Nodes Overview** or **Node Exporter / Nodes**
to see node CPU and memory. Stop port forwarding with Ctrl+C when finished.

### Running with limited memory

Prometheus and Grafana can be stopped while you work on other parts, then
started again. Their saved configuration is kept:

```powershell
.\infra\monitoring\toggle.ps1 -State off
.\infra\monitoring\toggle.ps1 -State on
```

Docker Desktop's Linux VM keeps memory it has used until it restarts. To cap
it, create `%USERPROFILE%\.wslconfig` containing:

```ini
[wsl2]
memory=7GB
swap=2GB
```

Then run `wsl --shutdown` and start Docker Desktop again. Quit Docker Desktop
when you are not working on the project to return its memory to Windows.

## Running the API in Kubernetes

The deployment uses a single PostgreSQL StatefulSet with a 2 GiB local-path
volume and a single API pod. By default the API writes directly to PostgreSQL.
The image is built on your computer and loaded directly into kind, not published
to a registry. A setup script creates random database credentials in a
Kubernetes Secret and never prints them.

From the project folder in PowerShell, with Docker Desktop running and at least
2 GiB of free host memory, deploy the API and database:

```powershell
.\infra\kubernetes\phase1\deploy.ps1
```

The script builds `geopulse-api:0.3.0`, loads it into the `geopulse` kind
cluster, creates the database and API resources, and waits for them to become
ready. It leaves the database in the cluster; it does not change your local
PostgreSQL installation or database.

To try the API, open one PowerShell window and forward the service:

```powershell
$env:KUBECONFIG = (Resolve-Path .\.geopulse\kubeconfig).Path
kubectl -n geopulse port-forward service/geopulse-api 8000:8000
```

In another PowerShell window, from the project folder, send a small test run:

```powershell
.\.venv\Scripts\python.exe -m simulator.vehicle_simulator --vehicles 10 --duration 3 --workers 10
```

The simulator assigns each vehicle an increasing sequence number and keeps
the counters in `.geopulse/simulator-sequences.sqlite3` across runs. Keep this
file: deleting it resets the counters. Each run commits numbers before sending,
so a crash or failed request can leave gaps; the simulator does not retry failed
pings. Concurrent simulators sharing the file allocate distinct numbers, but
can send them out of order. Simulators on separate machines need separately
assigned vehicle IDs or shared coordination.

In the default PostgreSQL mode, check <http://127.0.0.1:8000/health> and
<http://127.0.0.1:8000/api/v1/pings/count>; the count should rise by the
number of accepted pings. To stop the forward, press Ctrl+C in its window.

The database volume uses kind's local-path storage. It survives a PostgreSQL pod
restart, but deleting the cluster can delete the data. This is a learning setup,
not a backup or production database.

## Phase 1 baseline: where it breaks (in Kubernetes)

The earlier laptop benchmarks were limited by the simulator and Windows
networking, not by the system. To get a fair number, the load now comes from
[k6](https://k6.io) running as a Job inside the cluster, so the traffic never
touches Windows networking:

```powershell
.\infra\loadtest\run.ps1 -Rates 500,750,1000 -DurationSeconds 30
```

Each rate runs for 30 seconds against the single API pod and single PostgreSQL
pod. "Accepted" is the number of pings acknowledged by the API (either stored
in PostgreSQL in baseline mode or acknowledged by Kafka in Kafka mode).
"Stored" is the number of rows added to the database. API/DB cores are the CPU cores
the pod used on average during the run.

| Target pings/s | Achieved/s | Failed | Median latency | p95 latency | API cores | DB cores |
|---:|---:|---:|---:|---:|---:|---:|
| 250 | 250 | 0% | 2.2 ms | 5.3 ms | 0.33 | – |
| 500 | 500 | 0% | 2.4 ms | 33 ms | 0.67 | 0.14 |
| 600 | 502 | 0% | 1,460 ms | 3,929 ms | 1.14 | 0.15 |
| 700 | 410 | 10.9% | 3,258 ms | 10,000 ms (timeout) | 1.00 | 0.12 |
| 750 | 431 | 13.5% | 3,204 ms | 10,000 ms (timeout) | 1.01 | 0.13 |
| 1,000 | 464 | 25.6% | 2,707 ms | 10,000 ms (timeout) | – | 0.13 |
| 2,000 | 525 | 31.5% | 2,209 ms | 10,000 ms (timeout) | – | 0.12 |
| 3,000 | 475 | 31.9% | 2,144 ms | 10,000 ms (timeout) | – | 0.11 |

(The 250 pings/s row is from an earlier run of the same test, taken before
database CPU was measured. "–" means the reading was unreliable because the API
restarted during the run.)

**The baseline: this design breaks at about 500 pings per second.** At 500 it is
fast and loses nothing. At 600 it can no longer keep up: requests queue and
latency jumps from milliseconds to seconds. Above 700, requests time out and
Kubernetes restarts the API.

What the measurements show:

- **The API process is the bottleneck, not the database.** The API uses about one
  full CPU core (a single Python process) while PostgreSQL uses only about 0.13
  of a core. This differs from the plan's expectation that the database would
  fail first.
- **The API cannot answer even health checks when overloaded.** Kubernetes
  restarted it during the heavy runs because it did not reply to `/livez` within
  3 seconds. The cheap `/livez` check was added for this reason; `/health`
  checks the database too and is used for startup.
- **A timed-out ping may still be saved.** At 750 pings/s about 1,760 pings that
  the client treated as failed were in the database. If the client retried, the
  database would hold duplicates. This is the problem the plan's sequence numbers
  and Phase 4 de-duplication solve.

Limits of this test: the load generator runs on the same laptop and the same
cluster as the system under test, and both share about 6.8 GiB of memory. Each
rate was measured once.

## Phase 2: Kafka

Kafka is a waiting line for messages. The API can publish each ping to Kafka
instead of writing it straight to the database. The API uses the vehicle ID as
the Kafka key, so a vehicle's pings go to the same partition. Kafka preserves
the order in which it receives messages; it does not sort sequence numbers.
Concurrent requests, timeouts, retries, or multiple producers can still put
them out of order. Each ping carries a sequence number, and the API returns
success only after Kafka acknowledges it. The separate database writer consumes
the same `pings` topic. A sequence number is required in Kafka mode; PostgreSQL mode
still accepts older clients that do not send one.

[Strimzi](https://strimzi.io) is a Kubernetes operator: a program that creates
and looks after Kafka for us. Install it and the cluster from the project
folder:

```powershell
$env:KUBECONFIG = (Resolve-Path .\.geopulse\kubeconfig).Path
$helmRoot = Join-Path (Resolve-Path .\.geopulse).Path 'helm'
$env:HELM_REPOSITORY_CONFIG = Join-Path $helmRoot 'repositories.yaml'
$env:HELM_REPOSITORY_CACHE = Join-Path $helmRoot 'repository-cache'
helm repo add strimzi https://strimzi.io/charts/ --force-update
kubectl create namespace kafka
helm upgrade --install strimzi strimzi/strimzi-kafka-operator --namespace kafka --version 1.3.1 -f .\infra\kafka\strimzi-values.yaml --wait --timeout 6m
kubectl apply -f .\infra\kafka\cluster.yaml
kubectl -n kafka wait kafka/geopulse --for=condition=Ready --timeout=600s
kubectl apply -f .\infra\kafka\topics.yaml
```

What gets created:

- `cluster.yaml` — three Kafka servers (brokers), each with 2 GiB of storage, a
  512 MiB Java heap and a 768 MiB memory limit. Every message is copied to all
  three, and a write counts as saved only when at least two have it
  (`min.insync.replicas: 2`).
- `topics.yaml` — `pings` (6 partitions, each preserving its arrival order
  while different vehicles can be handled in parallel) and `pings-dlq`, the
  dead-letter topic for broken pings.

Limit of this laptop setup: kind has only two worker nodes, so two of the three
brokers share a node. A real cluster would put each on its own machine.

Check it with `kubectl -n kafka get kafka,kafkatopic,pods`. Kafka needs about
2.5 GiB of extra memory; turn monitoring off first if memory is tight.

PostgreSQL is the default in both Kubernetes and `.env.example`. To opt in to
the experimental Kafka path after installing Kafka, run:

```powershell
.\infra\kubernetes\phase1\deploy.ps1 -IngestionMode kafka
```

In this mode, the API returns HTTP 202 after Kafka acknowledges the ping. The
writer consumes it and stores it in PostgreSQL. Run the deployment script
without `-IngestionMode kafka` to restore the PostgreSQL baseline and remove
the writer.

New Kafka pings also include `h3_cell`, the H3 resolution 8 hexagon containing
their latitude and longitude (about 0.7 km² on average). Spark recalculates
the cell from coordinates so older messages without `h3_cell` are supported.
For each one-minute UTC window and cell, the pipeline keeps each vehicle's
latest speed; timestamps are ordered by sequence number and then speed to
break ties. Each vehicle contributes once to the average.

`streaming/main.py` reads Kafka pings and sends per-vehicle window updates to
Redis. A new checkpoint starts at the earliest available Kafka offset. Spark
logs a warning with topic, partition, and offset and skips invalid messages.
It also skips messages without an explicit `recorded_at` so replay remains
deterministic. The database writer handles its own DLQ publication; Spark does
not wait for or guarantee that publication.

Redis stores a vehicle count and speed sum for each cell and minute, with keys
expiring 24 hours after the window ends. Atomic updates make retries and older
observations idempotent. The deployment uses Redis AOF plus a PVC, and stores
the Spark checkpoint on a separate PVC mounted by the driver and executor.
These local kind volumes survive pod restarts, but do not protect against
losing the node or cluster.

Deploy Phase 3 with the Spark Operator, persistent Redis, and the Spark job
consuming the existing `pings` topic:

```powershell
.\infra\kubernetes\phase3\deploy.ps1
```

The script builds and loads the Spark 4.0.5 image, installs the Spark Operator
2.6.0 scoped to the `geopulse` namespace, then starts Redis and the
`SparkApplication`. It checks host memory before deployment. To verify Redis
and Spark recovery before starting the production Spark job, prepare the
infrastructure without the live application, then run the isolated test:

```powershell
.\infra\kubernetes\phase3\deploy.ps1 -SkipSparkApplication
.\infra\kubernetes\phase3\test-recovery.ps1
.\infra\kubernetes\phase3\deploy.ps1
```

The recovery test checks that Redis data survives a pod restart and that Spark
resumes from its existing checkpoint and continues ingesting. It removes its
test topic, application, Redis instance, and PVCs on completion. To stop the
live pipeline while retaining its data:

On November 23, 2026, the recovery test passed in kind: Redis data survived a
Redis pod restart, and Spark resumed from its checkpoint and ingested a new
batch. Recovery from node or cluster loss has not been tested.

```powershell
.\infra\kubernetes\phase3\remove.ps1
```

Use `-DeleteData` only when intentionally deleting the Redis and checkpoint
PVCs. Use `-RemoveOperator` to uninstall the Spark Operator release as well.

The API also serves a small live scoreboard at `/dashboard`. It uses the
coordinates you enter to select an H3 area, then shows that area's vehicle
count and average speed for the latest completed UTC minute. It refreshes every
minute. After Phase 3 is deployed, rebuild/redeploy the API with the same
ingestion mode you want to keep. For Kafka ingestion with the baseline database:

```powershell
.\infra\kubernetes\phase1\deploy.ps1 -IngestionMode kafka
```

For the PostgreSQL baseline, run the same script without the parameter. If the
API already uses Citus, follow the [Citus mode instructions](#phase-4-sharding-with-citus)
instead. Then forward its service:

```powershell
kubectl -n geopulse port-forward service/geopulse-api 8000:8000
```

Open <http://127.0.0.1:8000/dashboard>. The underlying read-only endpoint is
`/api/v1/stats/area`; `/docs` also documents its coordinate and optional
`minute_start` parameters. In a local API run, set `REDIS_URL` to enable it.

To run its local Spark test, install the separate streaming dependencies and
use a Java runtime supported by PySpark:

```powershell
.\.venv\Scripts\python.exe -m pip install -r .\streaming\requirements.txt
.\.venv\Scripts\python.exe -m pytest -q .\tests\test_streaming_aggregation.py .\tests\test_redis_sink.py .\tests\test_streaming_batch_sink.py
```

On Windows, the streaming/checkpoint tests are skipped because they need
native Hadoop libraries; run them on Linux to test those paths.
To test the Redis sink against a dedicated real Redis instance instead of the
emulator, set `GEOPULSE_TEST_REDIS_URL` to that instance's connection URL.

The API waits up to five seconds for Kafka. A timeout returns HTTP 503 with an
unknown outcome: the ping may still be written after the response. Retrying
could create a duplicate; producer idempotence only handles Kafka's internal
retries, not a new HTTP request. The project does not yet guarantee no loss,
deduplication, or sequence ordering during failures.

Malformed JSON and messages that fail model validation are sent to `pings-dlq`.
Kafka messages with a missing or null sequence number are also sent there.
Each DLQ message keeps the readable `reason` and `original` fields, plus
`original_base64` for the exact original bytes and `source` with the original
topic, partition, and offset. Decode `original_base64` to recover the bytes;
`null` means the Kafka value was null, while an empty string means empty bytes.
The readable `original` replaces invalid UTF-8 bytes and must not be used for
exact recovery. The original Kafka key is retained as the DLQ message key.

The DLQ envelope is larger than the original message. A large malformed message
can exceed the producer or broker message-size limit and fail to reach the DLQ.
The writer logs the failure, retries without confirming that source offset, and
can block subsequent processing until the problem is resolved. No truncation
or automatic handling of oversized DLQ messages is implemented yet.

An isolated Kafka check on November 22, 2026 ran the current writer code in the
API container against temporary topics. Invalid UTF-8 bytes, empty bytes, and
a null value all reached the DLQ with their original values, keys, and source
locations intact; the test group's committed offset advanced to 3. The test
topics and consumer group were removed afterward. This tested the malformed
message path, not a deployed writer or database writes.

Database failures are not sent to the DLQ; the writer leaves the Kafka offset
unconfirmed and retries because it is possible to recover by reconnecting or
waiting for PostgreSQL.

In PostgreSQL mode, the API writes each request to the database before replying.
This is easy to understand, but it means every vehicle request waits for a
database write. This direct-write mode remains available as a baseline against
the Kafka path. A new ping returns HTTP 201; a retry with an existing vehicle
and sequence number returns the existing ping with HTTP 200 instead of adding
a second row.

When Kafka mode is enabled, a separate `geopulse-kafka-writer` Deployment reads
`pings`, inserts each message into PostgreSQL, and manually confirms its Kafka
offset only after the database insert succeeds. PostgreSQL stores the same
vehicle and sequence number only once because it has a partial unique index on
that pair; Kafka may still contain duplicate messages. The writer also has a consumer group, so it resumes at the
unconfirmed offset after a restart.

### Writer recovery check

A small local recovery test stopped the writer, accepted 20 Kafka pings while
the writer was offline, and restarted the writer. PostgreSQL then contained all
20 rows exactly once: rows 20, distinct sequence numbers 20, with sequence
numbers 1 through 20. The test rows were removed afterward. This is a
small-run check, not a production durability guarantee.

A second isolated test used temporary Kafka topics and interrupted only the
writer's database connection via a local proxy; PostgreSQL itself stayed online.
While the connection was down, the committed offset remained at 2. After
reconnection, the two waiting pings were stored and the offset advanced to 4.
The test also verified that a ping missing its sequence number reached the DLQ.
Temporary topics and database rows were removed afterward.

A subsequent two-minute test stopped the writer, sent one ping per second for
120 seconds, and restarted it. All 120 requests were acknowledged, no rows
appeared while the writer was stopped, and all 120 sequence numbers were saved
once after restart. Catch-up took 5.21 seconds including pod startup. This
small test does not prove zero loss under all failures.

### Kafka comparison (November 21, 2026)

The in-cluster k6 test ran for 30 seconds at each rate with one API pod and
one writer. All requests were accepted, with no failed or dropped requests:

| Target pings/s | Achieved/s | HTTP median | HTTP p95 | API cores | DB cores |
|---:|---:|---:|---:|---:|---:|
| 500 | 500.0 | 2.9 ms | 8.3 ms | 0.58 | 0.15 |
| 600 | 599.9 | 2.4 ms | 6.1 ms | 0.59 | 0.15 |
| 700 | 699.9 | 2.3 ms | 5.8 ms | 0.65 | 0.15 |

For comparison, the earlier direct-write baseline had a p95 of 33 ms at
500/s, 3,929 ms at 600/s, and 10,000 ms at 700/s with 10.9% failed requests.
These are single local runs, not production capacity guarantees. The current
test includes sequence numbers and different vehicle IDs, and the database
schema and software have changed since the baseline, so the comparison is
indicative rather than a controlled like-for-like experiment.

Regenerate the README chart from the repository root with
`python docs/plot_benchmark_chart.py`.

The writer lagged during each Kafka run; the database row-count changes
measured during the runs (10,661, 12,517 and 12,826 respectively) can include
earlier backlog and are not per-run delivery counts. After the runs, the
writer's reported Kafka lag was zero in all six partitions. This is not a
per-ping proof of delivery. API, Kafka, PostgreSQL, writer and k6 shared the
same laptop; monitoring remained off.

### What is in this phase

- `app/main.py` — the FastAPI service and its database reads/writes.
- `app/models.py` — validation for each incoming GPS ping.
- `simulator/vehicle_simulator.py` — sends one ping per vehicle per second.
- `tests/` — checks the input rules without needing a running database.

The simulator currently generates sample coordinates inside a small New York
area. It does not follow actual roads yet; OpenStreetMap road routes can come
later.

## Phase 3: Live statistics

The Spark Structured Streaming job reads validated pings from Kafka, derives an
H3 cell from each ping's coordinates, and groups by one-minute event-time
windows, cell, and vehicle. It uses a one-minute watermark for late data and
selects each vehicle's latest speed for the window. `foreachBatch` writes these
updates to Redis, where atomic Lua updates maintain the vehicle count and speed
sum for each cell and minute.

The Spark query uses a persistent checkpoint so it can resume Kafka offsets
after a driver restart. The November 23, 2026 recovery test verified that Redis
data survived a Redis pod restart and that Spark resumed from its checkpoint
and ingested a new batch. Recovery from node or cluster loss has not been
tested. See the [implementation](../streaming/aggregation.py) and
[recovery test](../infra/kubernetes/phase3/test-recovery.ps1).

## Phase 4: Sharding with Citus

Citus splits the pings table across **three PostgreSQL servers total**: one
coordinator and two workers. The coordinator accepts queries and sends each
ping to the worker selected by its `vehicle_id`. A request for one vehicle's
route can go to that vehicle's shard; a count across all pings must gather
results from the workers.

The Phase 4 deployment uses the pinned `citusdata/citus:14.2.0-pg17` image.
It creates a separate Citus cluster, copies the existing PostgreSQL pings
without deleting the original database, and then points the API at Citus. The
API is briefly stopped during the copy to pause its writes. The old
PostgreSQL database remains available for rollback. This image is for the
local learning cluster, not a production deployment.

With the API in PostgreSQL mode and at least 2.25 GiB of free host memory, run:

```powershell
.\infra\kubernetes\phase4\deploy.ps1
```

The script registers both workers, creates a distributed `pings` table, copies
the baseline rows, switches the API over, and verifies the API can connect to
Citus. It records a migration marker so rerunning the script does not copy the
same baseline rows again, and checks the full ordered ping data in both
databases before reusing that marker. If the data differs, it refuses to
cut over; there is no automated merge or reverse migration. To provision and
migrate Citus while keeping the API on the original PostgreSQL database, use
`-SkipApiCutover`.

The migration script requires direct PostgreSQL ingestion and no Kafka writer deployment.
Stop any other clients writing to either database before migration or rollback,
and keep them stopped until the switch completes; the scripts cannot quiesce
external clients. The Phase 1 deployment script refuses to switch away from
Citus; use the guarded rollback first.

After Citus cutover, enable Kafka ingestion with:

```powershell
.\infra\kubernetes\phase4\kafka-mode.ps1 -Mode kafka
```

This builds the API/writer image, starts a writer targeting Citus with the
existing `geopulse-ping-writer` group, and switches the API to Kafka. Its
consumer resumes at the group's committed offsets; retained pending messages
will be written to Citus. Ensure there are no other writers using this group.
The Phase 1 Kafka command instead deploys a writer for the baseline database
and cannot be used while the API points at Citus.

To return to direct Citus writes, stop all other producers of `pings` and all
other members of the writer group, then run:

```powershell
.\infra\kubernetes\phase4\kafka-mode.ps1 -Mode postgres
```

The script pauses the API, waits until the writer's committed offsets reach the
ends of all partitions, stops the writer, and restores direct ingestion. It
refuses missing or out-of-range offsets when earlier data may have expired.
If draining fails, it restarts the previous API mode; after writer shutdown
begins, failures require manual inspection. The check cannot stop external
producers or consumers and cannot recover messages already lost to retention.
Do not roll back to the baseline until the Kafka writer has been drained and
stopped. Rollback itself refuses Kafka API mode.

For isolated Kafka tests, the API and writer also accept `KAFKA_TOPIC`; both
default to `pings` and must use the same topic. The writer still sends invalid
messages to the shared `pings-dlq`, so use valid test messages when isolation
from the shared dead-letter topic is required. Set the Spark topic separately
if it should consume that test stream.

The API route
`/api/v1/vehicles/{vehicle_id}/pings?limit=100` demonstrates a query that can
be routed to one shard. `/api/v1/pings/count` is a cross-shard query.

To switch the API back to the original database:

```powershell
.\infra\kubernetes\phase4\rollback.ps1
```

Rollback pauses the API and compares the full ping data in both databases. It
preserves both databases and refuses to switch when they differ, because changes
are not copied back to the original PostgreSQL database. Only use
`-AllowDataLoss` when intentionally accepting that the original database will
not contain Citus-only changes. Reconcile or back up divergent data separately
before switching; there is no automated reverse migration. The Citus and original
PostgreSQL PVCs are separate; deleting either cluster's PVCs permanently
deletes that cluster's data.

### Local validation

The live migration copied 242,274 pings; ordered binary exports of all ping
columns matched by SHA-256. The 32 shards had 16 placements on each worker,
and an `EXPLAIN` of a vehicle-keyed query showed one task. An isolated API
canary verified health, the route endpoint, a new ping and a duplicate retry
returning the same ID. A rollback with an extra Citus ping was refused and the
API recovered on Citus; after removing that isolated ping, rollback succeeded.
An extra baseline ping also caused the migration-marker check to refuse reuse.
After cleaning up that test ping, cutover to Citus succeeded again. These checks
do not establish performance or availability under worker failure.

An isolated Kafka topic and consumer group then exercised API -> Kafka ->
Citus: two acknowledged retries produced one stored row, and the writer's
committed offset reached the end. The temporary topic, pods, row and group were
removed. A separate pending-message test confirmed that the drain check times
out rather than reporting success. The Kafka/Citus mode switch and return to
direct Citus mode were also exercised with the normal group already drained.

The load-test runner counts rows in the database selected by the API and sums
coordinator and worker CPU for Citus. A 5-second smoke run at a target of
5 pings/s accepted and stored 26 requests with no failed or dropped requests;
its uniquely identified rows were removed afterward. This validates the
runner's Citus path, not Citus capacity or Kafka delivery at higher rates.

### Citus load and query measurements

On November 25, 2026, three single 30-second k6 runs targeted the direct-write
Citus API. Spark was paused, while Kafka, Citus, Redis and the original
PostgreSQL database remained running. The generator and system under test
shared one laptop. "Achieved" is k6's request rate over the run including the
completion tail; "stored" is the row-count change measured just after the run.

| Target pings/s | Requests | Accepted | Achieved/s | HTTP failed | Dropped iterations | p95 ms | Stored |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 250 | 7,501 | 7,501 | 250 | 0% | 0 | 12.9 | 7,501 |
| 500 | 14,985 | 14,985 | 497.1 | 0% | 16 | 109.6 | 14,985 |
| 600 | 15,708 | 14,488 | 396 | 7.77% | 2,293 | 9,684.4 | 15,237 |

At 600/s, the stored count exceeded acknowledged requests: a client timeout or
failure does not prove a write failed. The 500/s run dropped iterations, so it
was not a clean 500/s run even though the submitted requests succeeded. Each
run used a unique vehicle prefix; those test rows were removed afterward.

Separately, an isolated six-partition topic, API and writer used the same
30-second k6 workload with Citus at a 500/s target. k6 reported 15,001
requests, 15,001 acknowledgments, no failed requests or dropped iterations,
and 7.3 ms p95 HTTP latency. The writer initially had 7,902 offsets remaining
when checked after the run, then reached zero; Citus held 15,001 rows for that
test prefix after draining. Matching counts do not by themselves prove
per-ping delivery. The isolated topic, group, pods and rows were removed.

For query comparison, a Python client in the API pod used one database
connection, interleaved 20 timed samples per query after three warm-ups, and
measured elapsed time through fetching results. `EXPLAIN` showed one task for
the route query for a vehicle with 121 pings, returning the latest 100, versus
32 tasks for a count over all 242,274 pings.

| Query | Tasks | Median | p95 |
|---|---:|---:|---:|
| Vehicle route, limit 100 | 1 | 0.981 ms | 1.490 ms |
| Count all pings | 32 | 6.752 ms | 8.301 ms |

These are different queries returning different amounts of data, not an
isolated measurement of sharding overhead or HTTP endpoint latency. The
single local runs are not production capacity claims; the direct and Kafka
runs also used separate API pods and topics, so they are not controlled
like-for-like comparisons. Higher rates, repetitions, sustained backlog and
worker-failure behavior remain untested.

## Set up on Windows

This phase uses Python 3.11+ and a local PostgreSQL server. Docker is not
required.

1. In pgAdmin, connect to your local PostgreSQL server and open the Query Tool.
   Create a project-specific login and database. Replace the sample password
   with one you choose locally, and do not share it. Run the statements
   separately: PostgreSQL does not allow `CREATE DATABASE` inside a transaction.

   ```sql
   CREATE ROLE geopulse WITH LOGIN PASSWORD 'choose-a-local-password';
   ```

   After that succeeds, run:

   ```sql
   CREATE DATABASE geopulse OWNER geopulse;
   ```

2. In PowerShell, from the project folder, make a virtual environment and
   install the packages:

   ```powershell
   py -3.11 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install -r requirements.txt
   ```

3. Copy `.env.example` to `.env`. Edit `.env` and replace the example password
   in `DATABASE_URL` with the password you chose. Keep `.env` private; Git
   ignores it.

4. Start the API:

   ```powershell
   python -m uvicorn app.main:app --reload
   ```

   The first start creates the `pings` table and its vehicle/time index. Open
   <http://127.0.0.1:8000/docs> to try the API, or
   <http://127.0.0.1:8000/health> to check that the database is reachable.

5. In a second PowerShell window, activate the same virtual environment and run
   a small load test:

   ```powershell
   .\.venv\Scripts\Activate.ps1
   python -m simulator.vehicle_simulator --vehicles 100 --duration 10
   ```

   The simulator defaults to 64 concurrent request workers. You can change
   that limit for controlled comparisons, for example:

   ```powershell
   python -m simulator.vehicle_simulator --vehicles 750 --duration 10 --workers 96
   python -m simulator.vehicle_simulator --vehicles 750 --duration 10 --workers 128
   ```

   The actual worker count is the smaller of `--vehicles` and `--workers`.

   The simulator prints expected and accepted ping counts, throughput, and
   median and 95th-percentile timings for successful requests. In PostgreSQL
   mode, accepted means saved; in Kafka mode, it means acknowledged by Kafka.
   It measures:

   - **Client latency:** the HTTP request and response, excluding time waiting
     for a simulator worker.
   - **Simulator worker queue:** time waiting for a worker to start the request.
   - **API time:** time spent handling the request inside FastAPI.
   - **Kafka publish:** time waiting for Kafka to acknowledge the ping (Kafka
     mode).
   - **DB connection-pool wait:** time waiting to acquire a PostgreSQL
     connection.
   - **DB execute:** time for the insert query and returned row.
   - **DB transaction:** time from acquiring the connection through finishing
     the transaction and returning the connection to the pool.

   The API reports its timings using the standard `Server-Timing` response
   header, which the simulator reads. The 95th percentile is the nearest-rank
   value: 95% of successful requests took that long or less. The simulator
   reuses HTTP connections between pings. Check the total stored count at
   <http://127.0.0.1:8000/api/v1/pings/count>.

   Increase the load gradually, for example to 250 and then 500 vehicles. Stop
   if your computer becomes unresponsive. Compare runs using the same duration;
   this is a learning benchmark, not a claim about production capacity.

6. Run the tests:

   ```powershell
   python -m pytest
   ```

### Baseline results (November 11, 2026)

These are observed results from one local Windows computer with Python 3.11 and
PostgreSQL 17. Each run completed with zero failed pings.

| Vehicles | Duration setting | Pings saved | Elapsed | Measured throughput |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 3 s | 30 | 3.00 s | 10.0 pings/s |
| 100 | 10 s | 1,000 | 10.01 s | 99.9 pings/s |
| 250 | 10 s | 2,500 | 10.01 s | 249.8 pings/s |
| 500 | 10 s | 5,000 | 11.50 s | 434.6 pings/s |
| 500 (repeat) | 10 s | 5,000 | 12.10 s | 413.1 pings/s |
| 750 | 10 s | 7,500 | 16.66 s | 450.3 pings/s |

These earlier runs were made before the simulator recorded request latency, so
their median and p95 latency are not available.

### Latency-enabled repeat runs

The simulator was updated to record successful HTTP request latency. These
single local runs used the same Windows computer and PostgreSQL setup:

| Vehicles | Pings saved | Elapsed | Throughput | Median latency | p95 latency |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 500 | 5,000 | 12.47 s | 400.8 pings/s | 140.5 ms | 250.2 ms |
| 750 | 7,500 | 16.73 s | 448.2 pings/s | 138.4 ms | 163.9 ms |

Both runs had zero failed requests, and the database count increased by exactly
12,500 across the two runs. Latency starts when a worker begins the HTTP request
and ends after it reads the response body. It does not include time waiting in
the simulator's thread-pool queue before a worker starts the request. The
simulator now reuses HTTP connections; earlier latency results above were
collected before connection reuse was added and are not directly comparable.
Those initial latency measurements were single runs; their lower 750-vehicle
latency did not establish a trend. Updated repeat tests follow.

### Connection-reusing repeat tests (November 12, 2026)

The simulator now reuses HTTP connections. Across three 10-second runs at each
load:

| Vehicles | Run 1 saved | Run 2 saved | Run 3 saved | Failed requests |
| ---: | ---: | ---: | ---: | ---: |
| 500 | 5,000 | 5,000 | 5,000 | 0 total |
| 750 | 7,499 | 7,500 | 7,500 | 1 total |

The 750-vehicle run with one failure reported a connection reset. The database
count matched the successful-ping totals across these runs.

One additional run at each load gave these latency measurements:

| Vehicles | Pings saved | Elapsed | Throughput | Median latency | p95 latency |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 500 | 5,000 | 10.37 s | 482.1 pings/s | 107.8 ms | 212.0 ms |
| 750 | 7,493 | 60.54 s | 123.8 pings/s | 373.6 ms | 1,209.7 ms |

The additional 750-vehicle run had 7 failed requests; the database count
increased by exactly the 12,493 successful requests. These results vary
substantially between runs. They show that the current setup can experience
slow responses and connection failures at this load, but do not by themselves
identify whether the simulator, API, or database is the cause.

### Component timing diagnosis (November 13, 2026)

The API now reports `Server-Timing` measurements, and the simulator reports
time spent waiting for one of its request workers. These fresh 10-second runs
had zero failed requests:

| Vehicles | Saved | Throughput | Client median / p95 | Worker queue median / p95 | API median / p95 | DB pool wait median / p95 | DB execute median / p95 | DB transaction median / p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 500 | 5,000 | 477.3/s | 91.8 / 215.4 ms | 383.0 / 883.7 ms | 2.0 / 56.8 ms | 0.0 / 0.0 ms | 0.3 / 2.0 ms | 0.6 / 2.8 ms |
| 750 | 7,500 | 512.4/s | 98.8 / 229.2 ms | 595.9 / 1,424.5 ms | 2.2 / 68.9 ms | 0.0 / 0.0 ms | 0.4 / 2.4 ms | 0.7 / 3.4 ms |

Pool-wait values are rounded to one decimal place. The database timings are
small in these runs, while the simulator worker queue is much larger and grows
at 750 vehicles. This points to the simulator's 64-worker load-generation limit
as a major factor in these measurements; it does not support blaming PostgreSQL
for the earlier slow runs. The API remained healthy, and the database count
increased from 12,485 to 24,985, exactly matching the 12,500 successful pings.
This is one fresh run at each load, so intermittent connection resets from
earlier tests are not explained or ruled out.

### Simulator worker-count comparison (November 13, 2026)

The same vehicle loads were tested with 96 and 128 simulator request workers.
The earlier 64-worker measurements are included as a comparison:

| Workers | Vehicles | Saved | Failed | Elapsed | Throughput | Worker queue p95 | API p95 | DB pool wait p95 | DB transaction p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 500 | 5,000 | 0 | ~10.5 s | 477.3/s | 883.7 ms | 56.8 ms | 0.0 ms | 2.8 ms |
| 64 | 750 | 7,500 | 0 | ~14.6 s | 512.4/s | 1,424.5 ms | 68.9 ms | 0.0 ms | 3.4 ms |
| 96 | 500 | 4,994 | 6 | 41.74 s | 119.6/s | 4,786.6 ms | 330.3 ms | 0.1 ms | 8.6 ms |
| 96 | 750 | 7,474 | 26 | 67.86 s | 110.1/s | 6,422.2 ms | 472.5 ms | 0.1 ms | 15.2 ms |
| 128 | 500 | 4,983 | 17 | 59.28 s | 84.1/s | 5,069.4 ms | 386.2 ms | 0.1 ms | 11.8 ms |
| 128 | 750 | 7,492 | 8 | 73.40 s | 102.1/s | 6,225.6 ms | 539.1 ms | 0.1 ms | 16.2 ms |

Increasing simulator workers made throughput worse and added request failures.
Meanwhile, database pool wait stayed at or below 0.1 ms, and the 95th-percentile
database transaction stayed at or below 16.2 ms. API time and simulator queue
time rose sharply. This points to API or local-machine overload rather than a
database bottleneck in these tests. The API stayed healthy and logged no
server-side errors; the client observed failed requests. The database row count
increased from 29,974 to 54,917, matching the 24,943 successful responses.

### Connection-reuse investigation (November 15, 2026)

A temporary tracer assigned each ping a unique ID and recorded when the API
received it. In a 96-worker, 500-vehicle, 10-round run, 28 requests failed with
Windows connection errors. None of those 28 IDs appeared at the application
entry point or in PostgreSQL. This narrows the observed failures to before the
application received them, but does not identify which component closed the
connections. Tracing adds overhead and may change timings.

An additional comparison alternated two connection settings. Each run used 96
workers, 500 vehicles, and five rounds (2,500 pings):

| Mode | Saved | Failed | Elapsed | Throughput | Distinct client address/port pairs seen by API |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reuse | 2,493 | 7 | 8.47 s | 294.4/s | 161 |
| New connection per ping | 2,500 | 0 | 5.81 s | 430.4/s | 2,499 |
| Reuse | 2,500 | 0 | 8.56 s | 292.1/s | 167 |
| New connection per ping | 2,500 | 0 | 6.87 s | 364.0/s | 2,500 |

The seven failed IDs were not seen by the application or found in PostgreSQL;
the database count increase matched successful responses in each run. These
results make connection reuse a lead worth investigating, not proof of a root
cause: the second reuse run had no failures, and these are only two runs per
mode. Address/port pairs are not a precise count of TCP connections because
ports can be reused. Opening a new connection per ping can exhaust local
ports, so it is not established as a safe production fix. The comparison used
temporary tracing scripts rather than changing the project's simulator.

#### Client idle-expiry comparison

The same traced setup was run six times, alternating HTTPX's default 5-second
idle-connection expiry with a 1-second expiry. Uvicorn's idle timeout remained
5 seconds; each run used 96 workers, 500 vehicles, and five rounds.

| Client expiry | Saved | Failed | Elapsed | Throughput | Distinct client address/port pairs seen by API |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 5 s | 2,500 | 0 | 8.55 s | 292.6/s | 166 |
| 1 s | 2,500 | 0 | 7.07 s | 353.8/s | 345 |
| 5 s | 2,500 | 0 | 8.55 s | 292.4/s | 184 |
| 1 s | 2,500 | 0 | 7.06 s | 354.2/s | 354 |
| 5 s | 2,494 | 6 | 8.45 s | 295.2/s | 177 |
| 1 s | 2,500 | 0 | 7.03 s | 355.6/s | 339 |

The six failed requests were connection read errors; their IDs were not seen
at the application entry point or in PostgreSQL. Database count increases
matched the successful-response counts. The shorter expiry had no failures in
these three runs, but it used more observed address/port pairs; the sample is
too small to establish that it fixes the intermittent resets. Pair counts are
not exact connection counts because ports may be reused. Server-observed
response-to-next-request gaps are only a proxy for connection idleness and
cannot measure the idle age of the failed requests. The experiment used
temporary tracing scripts and did not change the simulator's default expiry.

The simulator calculates throughput as successful pings divided by the entire
run time. Taken together, these measurements do not indicate that PostgreSQL
is the bottleneck: its connection wait and transaction times remain low. Higher
simulator concurrency instead coincides with longer simulator queues, slower
API handling, and request failures. We still have not isolated the exact API
or local-machine resource involved, nor explained the earlier intermittent
connection resets. These local results are not a production capacity claim.

## Phase 5: backlog autoscaling

### Scope and prerequisites

Terraform manages two Phase 5 additions: the KEDA Helm release and a local
Helm chart containing the Kafka `ScaledObject`. The existing kind cluster,
Kafka, API, and writer remain managed by their Phase 0-4 scripts and
manifests; Terraform does not yet rebuild the full system from scratch.

The guarded entry point is `infra/kubernetes/phase5/deploy.ps1`. It requires:

- The local `kind-geopulse` context and a Kubernetes server from 1.34 through
  1.36, the tested range for the pinned KEDA 2.21.1 release. Kubernetes 1.37
  requires the explicit `-AllowUntestedKubernetesVersion` opt-in and is an
  experimental compatibility test.
- Kafka and the six-partition `pings` topic to be ready.
- The Citus API to be in Kafka ingestion mode, with one or more ready
  `geopulse-kafka-writer` replicas targeting the Citus secret and the default
  `geopulse-ping-writer` consumer group.
- Terraform 1.10 or later, Helm 3 or later, and at least 3 GiB of free Windows
  host memory. The entry point refreshes Helm repository indexes before
  applying.

The default 3 GiB memory guard can be lowered only for a resource-constrained
local experiment after optional workloads are paused. This 1.37 trial uses a
2.0 GiB Phase 4 check and a 1.25 GiB Phase 5 check; these are not general
recommendations.

From the repository root, first use
`infra/kubernetes/phase4/kafka-mode.ps1 -Mode kafka`, then run
`infra/kubernetes/phase5/deploy.ps1`. The entry point runs Terraform init and
an interactive apply; it does not auto-approve infrastructure changes.
Terraform's first init creates `.terraform.lock.hcl`; retain that lock file
with future changes so provider checksums are recorded.

### Scaling behavior

KEDA reads lag for topic `pings` and consumer group
`geopulse-ping-writer`. The trigger's initial target is 1,000 pending messages
per writer, with an activation threshold of 100. It uses `earliest` to match
the writer's `auto_offset_reset` behavior, keeps a minimum of one replica, and
caps at six because `pings` has six partitions. There is no scale-to-zero:
the writer remains available, and offsets without a committed position do
not cause the autoscaler to treat retained messages as irrelevant.

The HPA scale-down stabilization window is ten minutes to reduce replica
churn while Kafka consumers rebalance. These thresholds and delays are
starting configuration only; they need to be tuned from sustained-backlog
measurements. More replicas do not guarantee more throughput if the database,
Kafka partitions, or laptop resources are the bottleneck.

Observe the `ScaledObject`, HPA, and Deployment while sending load, and
compare the writer group's committed offsets with the topic end offsets. Verify
that replica count rises under sustained lag, settles after the backlog drains,
and that each test ping is stored once.

On December 4, 2026, a bounded local test temporarily capped the ScaledObject
at two replicas and sent a 500-pings/s target for 20 seconds. KEDA scaled the
writer from one to two when lag exceeded the 1,000-message target, then the
backlog drained. The completed run contained 8,313 distinct test rows, which
were removed afterward. The k6 result was not a capacity pass: it achieved
285.4 requests/s, with 8,341 requests, 7,971 accepted responses, 4.44% failed
responses, 1,659 dropped iterations, and 9,385 ms p95 latency. API health probes
timed out under load, and one writer exited on `CommitFailedError` during the
consumer-group rebalance before Kubernetes restarted it.

The writer now catches that specific rebalance commit error; its focused
regression test passes. Image `geopulse-api:0.4.2` has been built and deployed;
the writer Deployment is Ready at one replica with no restart. The rollout
logged group-rebalance heartbeat warnings, but the new pod did not exit. No
messages were in flight during that rollout, so a controlled live-message
rebalance check remains useful. The HPA reported zero lag, retained two replicas
through the configured 600-second scale-down stabilization window, then
returned to one. These results are local and do not establish production
capacity.

Follow-up validation used lower API rates and direct Kafka bursts to separate
API capacity from writer scaling. Runs at 25, 50, and 100 requests/s for 15
seconds, and 100 requests/s for 60 seconds, had no failed responses or dropped
iterations; the 60-second run stored 6,001 pings with 30.5 ms p95 and 131.3 ms
p99 latency. A 50 requests/s, 45-second live stream during a forced
two-writer rebalance stored 2,251 unique pings with no failures or drops, and
neither writer restarted. Direct Kafka bursts of 9,000 and 12,000 records
scaled to three and six writers respectively; lag drained to zero, all rows
were unique, and the test rows were removed. The six-writer run nevertheless
exposed one restart from a PostgreSQL deadlock while replicas concurrently ran
schema DDL.

Schema initialization is now shared by the API and writer and takes a
transaction-scoped PostgreSQL advisory lock before running DDL. The focused
database, API, and writer tests passed (38 total). Image
`geopulse-api:0.4.3` was deployed and the 12,000-record run scaled to six
Ready writers and drained to zero lag. All 12,000 rows were unique and then
removed, and no database deadlock occurred. One writer did restart because
`consumer.commit()` raised `IllegalStateError` after its partition had been
reassigned. The writer now handles that specific assignment-state error while
letting unrelated illegal-state errors surface; the expanded focused suite
passes (38 tests). A final refinement accounts for aiokafka's class-prefixed
`IllegalStateError` text; it was built and deployed as
`geopulse-api:0.4.5`. The final 12,000-record burst scaled from one to six
Ready writers and drained lag to zero; all 12,000 keys were unique, no writer
restarted, and no database or commit errors appeared in the writer logs. Test
rows were removed and verified absent. The writer returned to one replica; the
ScaledObject is Ready at min one/max six with its 600-second scale-down policy
restored. The local cluster remains Kubernetes 1.37, outside KEDA 2.21.1's
tested range, and the metrics API is unavailable.

Before switching to direct Citus mode, run
`terraform -chdir=infra/terraform/phase5 destroy` so KEDA stops managing the
writer. The existing Phase 4 mode switch then pauses the API, drains the
writer, and stops its Deployment. The mode switch refuses to proceed while
this Phase 5 `ScaledObject` still exists.

## Phase 6: observability and controlled failure testing

### Implemented instrumentation

The API exports `geopulse_http_requests_total` and
`geopulse_http_request_duration_seconds` at `/metrics`. Labels use the HTTP
method, route template, and status code; raw paths and vehicle IDs are not
metric labels. Scrapes of `/metrics` are excluded from these request metrics.
The existing API timing response header is preserved.

The API creates an HTTP span and a Kafka producer span. W3C trace context is
carried in Kafka message headers. The writer extracts that context and creates
a processing span covering message parsing, database insertion, and offset
commit. When `OTEL_EXPORTER_OTLP_ENDPOINT` is set, OpenTelemetry exports
OTLP/gRPC to a local Jaeger all-in-one service. Jaeger uses in-memory storage,
so a pod restart loses traces; no persistence or external telemetry service is
configured. The standard phase manifests reference this endpoint through an
optional ConfigMap, so earlier phases do not emit retrying exports when Jaeger
is not installed.

Strimzi's Kafka exporter is configured to expose consumer lag for `pings` and
`geopulse-ping-writer`. A `PodMonitor` scrapes exporter lag metrics, while
the API `ServiceMonitor` scrapes request metrics.
The Grafana dashboard displays request rate, server-error percentage, p95
latency, and Kafka backlog. Alert rules are configured for:

- API 5xx responses above 5% for two minutes.
- Writer backlog above 1,000 messages for two minutes. This is an initial
  local threshold, not a measured SLO or production recommendation.
- No available Kafka writer replicas for two minutes.

Alertmanager posts firing and resolved events to the cluster-internal
`/internal/alerts` endpoint; the API logs only the alert name and state. No
external notification destination is configured.

### Deployment and evidence status

Configuration is in `infra/monitoring/phase6-jaeger.yaml`,
`infra/monitoring/phase6-rules.yaml`, and
`infra/monitoring/phase6-dashboard.yaml`; Alertmanager settings are in
`infra/monitoring/values.yaml`, and Kafka exporter settings are in
`infra/kafka/cluster.yaml`. Applying `phase6-jaeger.yaml` creates Jaeger and
the optional `geopulse-otel` ConfigMap. API and writer manifests reference
that ConfigMap optionally, so deployments continue to work when Jaeger has
not been installed. Build and load `geopulse-api:0.4.7` before updating the
API and writer deployments. If the ConfigMap is created after the workloads
start, restart them to pick up the endpoint. Deploy the monitoring values
using the Phase 0 Helm instructions, and apply the Phase 6 rules and dashboard
manifests. The `kafkaExporter` section in the Kafka custom resource enables
the exporter.

On December 4, 2026 (December 5 UTC), the low-footprint rollout built and loaded
`geopulse-api:0.4.6`, deployed Jaeger with a 512 MiB memory limit, and updated
the running Citus/Kafka API and writer. The API `/metrics` endpoint responded.
A synthetic W3C trace reached Jaeger from `/livez`; a single uniquely named
ping then produced `POST /api/v1/pings`, `kafka.produce`, and
`kafka.process_ping` spans. The exact test row was deleted and its absence
verified. The API and writer remained Ready, and the Kafka brokers remained
Ready.

The subsequent staged rollout used the `0.4.7` API/writer image, Prometheus,
Alertmanager, Kafka exporter, kube-state-metrics, and Grafana. Prometheus
reported healthy API and exporter scrape targets, all six writer lag samples
were zero, and the writer availability metric reported one replica. A
temporary Prometheus rule fired and resolved through Alertmanager to the API;
both messages appeared in API logs, and the rule was removed. Grafana's API
returned the provisioned four-panel dashboard and its Prometheus datasource.
During a later visual inspection all four panels rendered; the error-rate
query was corrected so it displays zero rather than "No data" when there are
requests but no 5xx series. Synthetic Prometheus query tests confirmed zero,
10 percent, and missing-traffic behavior. Grafana was stopped again after the
inspection at the user's request.

The deployed `GeoPulseKafkaBacklog` rule was also tested with synthetic
samples using `promtool` in a short-lived pod. At a 15-second evaluation
interval it did not fire at a backlog of 1,000 or before the two-minute
holding period; it fired after 1,001 persisted for two minutes and cleared
when the backlog returned to 1,000. This validates rule evaluation, not
delivery of a real backlog alert.

The staged rollout kept Grafana and kube-state-metrics off until their turn,
and set memory limits for the Grafana sidecars and kube-state-metrics.
Sampled host free memory was about 1.48–2.36 GiB while bringing up the
monitoring components; it varied with other activity. This is a light-load
observation, not a measured minimum or a guarantee against OOM. The earlier
3 GiB recommendation was conservative rather than a hard requirement.
Before any failure injection, independently assess current memory, broker
quorum and ISR, workload impact, and cleanup plans. Do not delete the cluster
or PVCs.

### Controlled writer-outage test

On December 4, 2026, we checked that the six `pings` partitions each had
three in-sync replicas, the writer lag was zero, and no ping traffic appeared
in the preceding five minutes. We paused the KEDA ScaledObject at zero
replicas, confirmed the writer pod stopped, and submitted 12 sequential pings
with a unique vehicle ID through the API. All 12 received HTTP 202 and no
test rows existed in Citus while the writer was stopped.

After approximately 137 seconds without a writer, the actual
`GeoPulseKafkaWriterUnavailable` alert fired and reached the API log. We
removed the pause annotation; the replacement writer pod was Ready about
three seconds later. All 12 distinct sequences were subsequently found
exactly once in Citus, writer lag returned to zero, and the alert resolved.
The test rows were deleted by their exact vehicle ID and sequence range, and
their absence was verified again after confirming that committed Kafka offsets
had drained. KEDA returned to its original one-to-six replica range. This was
a deliberate scale-to-zero outage, not a process crash,
broker failure, network impairment, or Chaos Mesh experiment; it does not
establish high-load or cluster-loss reliability.

The Strimzi cluster operator exited at 01:22:52 UTC after losing leader
election and restarted, shortly before the writer outage was confirmed at
01:23:28 UTC. Its reported termination reason was `Error`, not `OOMKilled`.
It recovered, the Kafka custom resource and all broker pods were Ready, and
broker restart counts did not change during the outage. The cause of the
leader-election loss was not established. Memory-pressure alerts were also
observed around this period, so further disruptive tests should wait for an
assessment of available headroom and cluster stability.

On a subsequent check, the operator had restarted again at 01:31:22 UTC.
Its previous log showed a Kubernetes API timeout while renewing its leadership
lease, followed by loss of leadership and exit code 1. The underlying cause
of the timeout remains unknown. Although the nodes and Kafka resource reported
Ready, `NodeMemoryMajorPagesFaults` was firing for all three node exporters;
their five-minute rates were approximately 1,294-1,329 major page faults per
second. These kind nodes share a host, so the rates are not independent
physical-machine measurements. Windows available physical memory was about
1.71 GiB. We did not proceed with a broker or network fault under these
conditions.

After the user explicitly requested stopping Grafana despite its temporary
storage, its deployment was scaled to zero. Prometheus and Alertmanager
remained running. At a later check the page-fault alerts had cleared, all
Kafka topic replicas were in sync, and the five-minute major-page-fault rates
were approximately 20-22 per second, but Windows available physical memory
had fallen to about 1.36 GiB. We did not establish the cause of the paging
change or the operator restarts, and deferred fault injection at that check.
Grafana remained stopped; its provisioned dashboard can be recreated, but
other local Grafana data in its `emptyDir` may have been lost.

### Controlled Kafka broker-replacement test

On December 4, 2026 (December 5 UTC), after the major-page-fault alerts
cleared, a bounded local test checked that all partitions of `pings`,
`pings-dlq`, and `__consumer_offsets` had all three replicas in sync. The
writer lag was zero, no POST traffic appeared in the preceding five minutes,
and available Windows physical memory was about 2.01 GiB. The Strimzi operator
and all brokers were Ready.

The test sent three pings, deleted the pod hosting their partition leader, and
sent 12 more sequential pings. All 15 received HTTP 202; before each of the
12 post-deletion requests the replacement pod had not yet been observed Ready.
The replacement broker was observed Ready 26.5 seconds after deletion. The
partition leader changed, all topic replicas returned to the in-sync set, and
the other brokers and operator did not restart during the test. The writer
group's committed offsets drained to zero, and each of the 15 accepted
sequences was present once in Citus. The exact test rows were deleted and
their absence was independently verified.

This was one small broker-pod replacement test, not a Chaos Mesh experiment
or a high-load or cluster-loss test. A single stored row per sequence does
not prove messages were delivered only once internally. The prior operator
leader-election failures remain unexplained.

### Client-side delay test

A temporary loopback TCP proxy in the API pod delayed each forwarded data chunk
by 200 ms in each direction between a test client and the API. Three direct
requests had a median round-trip time of 7 ms; three proxied requests had a
median of 408 ms. All six pings received HTTP 202 and their sequences appeared
once in Citus after committed writer offsets drained. The six test rows were
deleted and their absence independently verified. The proxy exited after the
test.

This tests only an artificially delayed client-to-API path; it does not
impair the internal API-to-Kafka or writer-to-database network, simulate packet
loss, or establish performance under load. Chaos Mesh has not been installed,
and internal network-impairment and unbounded-load tests remain unverified.

A subsequent read-only quorum check attempted to run Kafka's JVM-based
`kafka-metadata-quorum.sh` inside broker 0. The command exited 137 and
Kubernetes confirmed the broker container was `OOMKilled`; broker 0 restarted
and returned to Ready. At the time, the Kafka custom resource and `pings`
topic also reported Ready, but ISR state and absence of data loss were not
verified. Do not run Kafka JVM diagnostics inside the broker under memory
pressure; use exporter metrics or a separately budgeted client when headroom
is available.

## Phase 7: data lake and batch analytics

The project plan calls for archiving raw Kafka pings to Iceberg in MinIO,
generating bounded historical data, and running Spark batch analytics under
Airflow. The first implementation slices add the Spark archiver's event
projection and Iceberg sink, a bounded deterministic backfill generator, and
tested batch transformations for busiest H3 cells and hourly traffic counts.
The MinIO and archiver manifests plus a guarded deployment script are also in
place, as are a bounded-backfill SparkApplication and a standalone Airflow
deployment with a nightly DAG. They have not been run on kind. The analytics and
generated backfill are tested against local Spark data, not against an Iceberg
table.

**Update for the AWS migration (Stage 6).** The lake code now picks its catalog by
configuration: `LAKE_CATALOG=hadoop` (kind: MinIO through `LAKE_S3_ENDPOINT`) or
`glue` (EKS: the AWS Glue Data Catalog and S3 through Pod Identity, with no keys). The
Iceberg runtime and the full AWS SDK bundle are now in the Spark image, pinned and
checksummed, so the kind manifests no longer download them. The archiver, backfill and
batch jobs and snapshot expiry ran end to end first in the Spark image against local
Kafka and an S3/Glue emulator, then on EKS on December 16, 2026: every ping reached the
lake once across an archiver restart, the batch matched Citus in every cell-minute, and
Airflow ran the batch and the expiry through the Spark Operator. Details are in
[aws-results.md](aws-results.md#stage-6-data-lake-phase-7). Not updated on kind: the
standalone Airflow deployment (`infra/kubernetes/phase7/airflow.yaml`,
`deploy-airflow.ps1`) still uses the old executor setup, while the DAG now reads its
SparkApplication files from a ConfigMap, so it would need that ConfigMap before it
can run there. None of the Phase 7 kind manifests have been run.

The archiver retains the Kafka topic, partition, offset, timestamp, key, and
original binary message value. Parsed ping fields are additional columns, not
a replacement for the original payload, so malformed and null-valued records
are still represented in the output. `event_day` uses the ping's
`recorded_at` date when parseable, falling back to Kafka's record timestamp.
The table is `geopulse.analytics.raw_pings`, partitioned by `event_day`.

The streaming sink uses Iceberg's Spark sink and a persistent Spark checkpoint.
Restart safety depends on keeping that checkpoint with the same query; deleting
it can replay Kafka records and is not covered by an exactly-once claim. The
archiver is configured for Iceberg's Hadoop catalog and S3FileIO, with MinIO
endpoint-style addressing. The AWS SDK credential chain reads credentials from
the process environment; credentials must be provided through a Kubernetes
Secret, never committed to the repository.

The batch job reads the raw Iceberg table for an inclusive UTC date range,
excludes invalid ping fields from aggregates without deleting those raw events,
and derives H3 cells at the project's existing resolution. It writes the
busiest-cell counts and hourly counts/average speeds to
`geopulse.analytics.batch_reports`. The output is partitioned by report end
date; rerunning the same end date replaces that report partition. These are
implemented job steps, not yet scheduled runs or measured lake-query results.
The busiest-cell report is not a literal road-segment ranking. The project
plan's example comparing a live Phase 3 count with the complete batch count to
identify late pings is also not implemented.

The backfill defaults to 10,000 deterministic records over seven days and
refuses more than 100,000 records or 30 days in one run. It produces two
synthetic traffic peaks (08:00 and 18:00 UTC), allowing the heatmap to be
checked with a small sample. Each run uses a stable source-topic/run ID and
Kafka-style offsets. The Iceberg `MERGE` keys on topic, partition, and offset;
it inserts new offsets and updates mutable fields for existing offsets. Reusing
a run ID therefore updates matching synthetic rows rather than duplicating
them; because the default date window advances, a later rerun can move those
rows to different event dates. If the record count is reduced, offsets beyond
the new count are not deleted. Use a different run ID for an independent
synthetic dataset. Local generation and merge-SQL construction are tested; the
Iceberg merge itself still needs live validation.

The checked-in MinIO setup is a single-node StatefulSet on a 2-GiB PVC, not a
high-availability store. `infra/kubernetes/phase7/deploy.ps1` creates random
credentials in a Kubernetes Secret, initializes the private bucket, installs
the Spark Operator, and can start the archiver with `-StartArchiver`. By
default it prepares the lake without starting a writer, allowing the bounded
backfill to run first. `run-backfill.ps1` refuses to write while the archiver
is active. The MinIO/archiver scripts require at least 4 GiB of free host
memory and reject a lower threshold; that guard is conservative and has not
been capacity-tested.

The Airflow deployment is a single-pod learning setup using `airflow
standalone`, SQLite, and `SequentialExecutor`; it is not highly available or
production-ready. Its DAG runs the Spark batch job daily at 02:00 UTC over the
previous 30 complete days and writes the report table. The separate
`deploy-airflow.ps1` guard requires 6 GiB free on the host. None of the Phase 7
deployment scripts were run because the observed host had only 1.77 GiB free
and Kafka brokers had recent restarts.

After host memory and cluster health checks pass, the order is:

```powershell
.\infra\kubernetes\phase7\deploy.ps1
.\infra\kubernetes\phase7\run-backfill.ps1
.\infra\kubernetes\phase7\deploy.ps1 -StartArchiver
.\infra\kubernetes\phase7\deploy-airflow.ps1
```

The backfill runs before the streaming archiver because both write the same
raw Iceberg table; each script refuses to run while the other writer is
active. Use the Airflow web UI through
`kubectl -n airflow port-forward service/geopulse-airflow 8080:8080`.

The code and its local Spark parser tests were checked without starting new
cluster workloads. At that check, host free memory was 1.77 GiB and Kafka
brokers had recent restarts, so MinIO, Iceberg, Spark, and Airflow deployment
and data-loss/restart behavior remain unverified. Keep the next validation
bounded and check host and cluster health again before starting any services.

At the December 4, 2026 Phase 7 preflight, host free memory was 2.08 GiB,
below the 4-GiB Spark/MinIO and 6-GiB Airflow guards. Kafka and its topics
reported Ready, but two brokers had restarted within the prior 4.5 and 7
hours, the Strimzi operator had restarted within 90 minutes, and the Kubernetes
Metrics API was unavailable. No Phase 7 workloads were started.

## The eight phases

0. **Setup:** create the Kubernetes playground and basic monitoring.
1. **Baseline:** send pings directly to the database and measure performance.
2. **Kafka:** buffer pings durably and save them using separate workers.
3. **Live statistics:** use Spark Streaming for area-level numbers.
4. **Sharding:** distribute historical pings by vehicle across database servers.
5. **Autoscaling:** scale workers based on Kafka backlog with KEDA and manage
   the Phase 5 resources with Terraform.
6. **Reliability:** add alerts, tracing, and controlled failure tests.
7. **Batch analytics:** archive pings and analyze their full history with Spark.

Each phase will build on measured results from the previous one; we will not
start every infrastructure tool at once.

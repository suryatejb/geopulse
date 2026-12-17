# GeoPulse on AWS: Terraform and session runbook

This folder creates the AWS base for GeoPulse: a network (VPC), an EKS Kubernetes
cluster, worker nodes, disk support, the AWS Load Balancer Controller, the Strimzi
Kafka operator, KEDA, the monitoring stack (Prometheus, Alertmanager, Grafana), the Spark
Operator with S3 access for the Spark checkpoint, the data lake's Glue database and
permissions, and the database, Grafana and Airflow credentials. GeoPulse itself (Citus,
Kafka, the Kafka writer and its autoscaling, the monitoring objects, Redis, the Spark
live-statistics job, the lake archiver, Airflow, and the API behind an ALB) is then
deployed with [`infra/kubernetes/eks/deploy.ps1`](../../kubernetes/eks/deploy.ps1).

There are two Terraform "stacks" (folders Terraform runs in):

| Stack | Folder | Lifetime | Contains |
|---|---|---|---|
| bootstrap | `bootstrap/` | Created **once**, never destroyed | S3 bucket for Terraform state; $20 and $50 monthly budget alerts; ECR image repositories; S3 data bucket (Spark checkpoints and the data lake's files) |
| main | this folder | Created at the **start** of each session, destroyed at the **end** | VPC, NAT gateway, EKS 1.36, node groups (4 core nodes), add-ons, gp3 StorageClass, AWS Load Balancer Controller, Strimzi operator 1.3.1, KEDA 2.21.1, kube-prometheus-stack 93.3.0, Spark Operator 2.6.0 and the Spark checkpoint permissions (Pod Identity), the lake's Glue database `geopulse_analytics` and its permissions (Pod Identity, service account `geopulse-lake`), `geopulse`, `kafka`, `keda`, `monitoring`, `spark-operator` and `airflow` namespaces, Citus, Grafana and Airflow passwords, this session's checkpoint and lake prefixes |

Kubernetes manifests and scripts for the app live in
[`infra/kubernetes/eks/`](../../kubernetes/eks/). They reuse the kind manifests
(`phase4` for Citus and the API, `phase2` for the writer, `infra/kafka` for Kafka,
`infra/monitoring` for the alert rules and Alertmanager settings, `phase3` for Redis,
the Spark job and the Spark Operator settings) and change only what EKS needs (gp3
volumes, sizes, resources, the ECR images, the ALB, the S3 checkpoint).

**Rules for yourself:** never commit `terraform.tfvars`, `backend.hcl`, `*.tfstate`
or kubeconfig files (`.gitignore` already blocks them). Never put access keys in
any file; Terraform uses your `aws login` session.

All commands are for PowerShell, run from the repository root unless stated.

---

## a) One-time setup

**1. Sign in and check who you are.** The `Arn` must end in `:user/geopulse-admin`,
not `:root`.

```powershell
aws login
aws sts get-caller-identity
```

**2. Create the state bucket, budgets and image repositories (bootstrap stack).**

```powershell
cd infra\terraform\aws\bootstrap
Copy-Item terraform.tfvars.example terraform.tfvars
notepad terraform.tfvars          # set budget_email to your address
terraform init
terraform plan -out=tfplan        # read it: expect "15 to add"
terraform apply tfplan
```

If you created the bootstrap stack before the ECR repositories moved into it, run
the same `plan` and `apply` once more: expect "6 to add" (3 repositories and their
cleanup rules). Likewise before Stage 5: expect "6 to add" (the data bucket and its
settings: owner-only access, public access blocked, encryption, the lifecycle rule
that deletes `checkpoints/` files after 3 days, and an HTTPS-only policy). Its name is
`geopulse-data-<account ID>`; the main stack builds the same name, so it is never
written in a file. Before Stage 6: expect "1 to change" (a second lifecycle rule that
deletes anything left under `lake/session-` after 3 days).

**3. Tell the main stack where its state lives.** This writes `backend.hcl`
(git-ignored) in the main folder. It uses ASCII encoding because Terraform cannot
read the UTF-16 files that PowerShell writes by default.

```powershell
terraform output -raw backend_hcl | Set-Content -Encoding ascii ..\backend.hcl
cd ..
terraform init -backend-config=backend.hcl
```

**4. Create your main-stack variables file.**

```powershell
Copy-Item terraform.tfvars.example terraform.tfvars
```

**Keep `bootstrap\terraform.tfstate` safe.** It is the bootstrap stack's only
record (git-ignored, so back it up yourself). If it is lost, the bucket still
works; you would only need `terraform import` to manage the bucket again. The
bucket is protected by `prevent_destroy`, so Terraform refuses to delete it.

---

## b) Start of a session (about 40–45 minutes)

**Always run `deploy.ps1` and `remove.ps1` with output redirected outside PowerShell, as in Stage 5**, e.g. `cmd /c "powershell -NoProfile -ExecutionPolicy Bypass -File ..\..\kubernetes\eks\deploy.ps1 > %TEMP%\geopulse-deploy.txt 2>&1"` (the same for `remove.ps1`), so that a kubectl warning on stderr cannot stop them (lessons learned, entry 37); the file stays outside the repository because it contains the account ID.

```powershell
cd infra\terraform\aws
aws sts get-caller-identity       # if this fails, run: aws login

# 1. Your public IP changes between networks. Put the current one in terraform.tfvars.
#    It controls who can reach both the EKS API and the GeoPulse ALB.
(Invoke-RestMethod https://checkip.amazonaws.com).Trim()
notepad terraform.tfvars          # api_allowed_cidrs = ["<that IP>/32"]

# 2. Preview, then create. Read the plan: 101 resources to add, 0 to destroy.
terraform plan -out=tfplan
terraform apply tfplan

# 3. Point kubectl at the cluster (writes ~/.kube/config, outside the repo).
Invoke-Expression (terraform output -raw configure_kubectl)

# 4. Nodes: expect 4 core nodes, STATUS Ready, all in us-east-1a.
kubectl get nodes -L topology.kubernetes.io/zone,geopulse.io/pool
kubectl top nodes                 # works once metrics-server is up (may take a minute)

# 5. Storage: expect "gp3 (default)".
kubectl get storageclass
```

**6. Prove that disks work.** The claim (PVC) stays `Pending` until the pod
using it is scheduled; that is normal with `WaitForFirstConsumer`. Then it becomes
`Bound`, and a real gp3 EBS volume exists in us-east-1a.

```powershell
@'
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: gp3-test
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: gp3-test
spec:
  containers:
    - name: test
      image: public.ecr.aws/docker/library/busybox:1.37
      command: ["sh", "-c", "echo ok > /data/ok && cat /data/ok && sleep 3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: gp3-test
'@ | kubectl apply -f -

kubectl get pvc gp3-test -w       # wait for STATUS Bound, then Ctrl+C
kubectl logs gp3-test             # prints "ok"
kubectl delete pod gp3-test; kubectl delete pvc gp3-test   # deletes the EBS volume too
```

**7. Deploy GeoPulse.** Three images: the API image (the writer uses the same one) is
tagged with the last commit that changed `app/`, `Dockerfile`, `requirements.txt` or
`.dockerignore`; the Spark image with the last commit that changed `app/`,
`streaming/`, `Dockerfile.streaming` or `.dockerignore`; the Airflow image with the last
commit that changed `infra/airflow/` or `.dockerignore`. The script builds and pushes
each only if that tag is not in ECR yet, so commits that touch only docs or
infrastructure need no rebuild. Commit code changes first: it refuses to build from
uncommitted image inputs. It also checks that the data bucket exists. Then, in
order: the lake permission check (Stage 6: the `geopulse-lake-query` pod runs
`streaming/lake_check.py` with the lake's service account; it must be allowed in this
session's Glue database, lake prefix and archiver checkpoint, must find 0 files left
after dropping its test table, and must be refused everywhere else; the deploy stops
unless it prints `RESULT: PASS`), Citus (waits, registers the workers), Kafka (3 brokers and Kafka Exporter, waits
until Ready, then the `pings` and `pings-dlq` topics), the Kafka writer, the writer's
KEDA ScaledObject (waits until Ready), the monitoring objects (scrape targets, the Phase 6
alert rules, the dashboard), Redis (5 GiB gp3 volume), the Pod Identity check
(`spark-s3-check.ps1`: a pod with the Spark image and service account writes, reads and
deletes a file under this session's checkpoint prefix, and must be refused one level
up), the Spark live-statistics job (waits until the driver runs and the executor is
ready), the lake archiver (Stage 6: Kafka to the `raw_pings` Iceberg table once a minute;
waits until the driver runs and the executor is ready), the API in Kafka mode with its
ALB, and Airflow (Stage 6: one pod, waits for the rollout). It prints the ALB address
and the Airflow port-forward command. Kafka takes about 3–5 minutes of this; the first
Spark pod on a node pulls the Spark image (about 3 GB unpacked).

Tip: Docker Desktop must be running if an image needs building. To save cluster time, push both images *before*
`terraform apply` (the ECR repositories are in the bootstrap stack):
`..\..\kubernetes\eks\push-image.ps1`, `..\..\kubernetes\eks\push-image.ps1 -Image spark` and
`..\..\kubernetes\eks\push-image.ps1 -Image airflow` (the Spark and Airflow images are
each about 3 GB unpacked, so a first push takes several minutes). It logs
in to ECR with a temporary Docker config, because Windows Credential Manager cannot
store ECR tokens; see lesson 15 in `docs/aws-lessons-learned.md`.

```powershell
kubectl -n kube-system get deployment aws-load-balancer-controller   # expect READY 2/2
kubectl -n kafka get deployment strimzi-cluster-operator              # expect READY 1/1
kubectl -n keda get deployments                                       # expect 3, each READY 1/1
kubectl -n monitoring get pods                                        # Prometheus, Alertmanager, Grafana, operator, kube-state-metrics, 3 node-exporters
kubectl -n spark-operator get deployments                             # controller and webhook, each READY 1/1
..\..\kubernetes\eks\deploy.ps1
```

**8. Check the app.** A new ALB can take a few minutes before its address resolves.

```powershell
kubectl -n geopulse get pods,pvc,ingress          # 3 Citus, 2 API, 1 writer, Redis, 2 Spark drivers and 2 executors, geopulse-lake-query; 4 Bound PVCs
kubectl -n geopulse get sparkapplication          # geopulse-live-statistics and geopulse-lake-archiver RUNNING
kubectl -n airflow get pods,pvc                   # geopulse-airflow-... 3/3 Running; 1 Bound 2Gi PVC
kubectl -n kafka get kafka,kafkanodepool,kafkatopic,pods,pvc   # Ready; 3 brokers, exporter; 3 Bound 20Gi PVCs
kubectl -n geopulse get scaledobject,hpa         # READY True; keda-hpa-geopulse-kafka-writer 1/6
kubectl get pvc -n monitoring                     # none: Prometheus keeps its data on the node's disk
kubectl -n geopulse exec statefulset/geopulse-citus-coordinator -- `
  psql -U geopulse -d geopulse -c "SELECT nodename, isactive FROM pg_dist_node;"   # 2 workers

$alb = kubectl -n geopulse get ingress geopulse-api -o 'jsonpath={.status.loadBalancer.ingress[0].hostname}'
Invoke-RestMethod "http://$alb/health"
Invoke-RestMethod -Method Post "http://$alb/api/v1/pings" -ContentType 'application/json' `
  -Body '{"vehicle_id":"test-1","sequence_number":1,"latitude":40.7,"longitude":-74.0,"speed_kmh":30}'
Invoke-RestMethod "http://$alb/api/v1/pings/count"
Start-Process "http://$alb/dashboard"            # live statistics for the last full minute (after some traffic)

# Internal routes are not exposed through the ALB: expect 404.
try { Invoke-WebRequest "http://$alb/metrics" -UseBasicParsing } catch { $_.Exception.Response.StatusCode }
```

In Kafka mode every ping needs a `sequence_number` (the API answers 422 without
one): the writer uses (vehicle_id, sequence_number) to drop repeats.

**9. Kafka tests (optional, about 15 minutes).** Run from the repository root, in
this order; each prints `RESULT: PASS` or `RESULT: FAIL`. They use the simulator in
`.venv`, Kafka's own tools inside a broker pod, and `psql` inside the Citus
coordinator; nothing prints a password.

```powershell
.\infra\kubernetes\eks\kafka-tests.ps1 -Test EndToEnd       # a. 12 vehicles x 120 s (all 6 partitions); Citus gets every ping
.\infra\kubernetes\eks\kafka-tests.ps1 -Test WriterOutage   # b. writer at 0 (KEDA paused): lag grows, count flat; un-paused: lag drains
.\infra\kubernetes\eks\kafka-tests.ps1 -Test BrokerLoss     # c. deletes one broker pod during light traffic
.\infra\kubernetes\eks\kafka-tests.ps1 -Test DeadLetter     # d. three broken messages go to pings-dlq
```

To look at the writer's backlog yourself (it is the `LAG` column):

```powershell
kubectl -n kafka exec geopulse-brokers-0 -c kafka -- env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' `
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server geopulse-kafka-bootstrap:9092 `
  --describe --group geopulse-ping-writer
```

The tool runs inside the broker's container and shares its 2 GiB memory limit, so
always give it the small heap shown. Without it, the tool can start with the
broker's own 1 GiB heap settings and push the container over its limit.

**10. Autoscaling and monitoring tests (Stage 4, about 35 minutes).** Run in this
order, after `EndToEnd` (which gives every partition a committed offset). Each
prints `RESULT: PASS` or `RESULT: FAIL`. Autoscale and Alert pause KEDA at 0 writers
and always un-pause it, even after an error; if a run is interrupted, the next one
refuses to start and prints the command that removes the pause.

```powershell
.\infra\kubernetes\eks\kafka-tests.ps1 -Test Webhooks    # control plane reaches KEDA and the Prometheus Operator (dry runs; creates nothing)
.\infra\kubernetes\eks\kafka-tests.ps1 -Test Autoscale   # 150 vehicles x 80 s while paused, then un-pause: 1 -> up to 6 writers -> lag 0 -> back to 1 after 5 min (took 8 min on EKS, and reached 5)
.\infra\kubernetes\eks\kafka-tests.ps1 -Test Autoscale -Vehicles 150 -Duration 240   # 36,000 pings: reaches the cap of 6 (took 11 min on EKS)
.\infra\kubernetes\eks\kafka-tests.ps1 -Test Alert       # 20 vehicles x 300 s while paused: WriterUnavailable fires, reaches the API log, then resolves (took 7 min on EKS)
```

Each prints a "Dashboard time range (UTC)" line for the Grafana captures. The
Autoscale test needs one writer at the start, so wait for the scale-down after the
Alert test, or run Autoscale first.

**11. Streaming tests (Stage 5, about 35 minutes).** Run after `deploy.ps1`; each
prints `RESULT: PASS` or `RESULT: FAIL` lines and ends with `PASS:` or an error.
Spark's numbers are read through the ALB (`/api/v1/stats/area`, like the dashboard)
and recomputed from Citus with Spark's own rule (`streaming_check.py`). Run them
separately, so their minutes do not overlap.

```powershell
.\infra\kubernetes\eks\streaming-tests.ps1 -Test S3Access       # the Pod Identity check again, for the record (1 min)
.\infra\kubernetes\eks\streaming-tests.ps1 -Test LiveStats      # a + d. 50 vehicles x 300 s; every cell and full minute vs Citus; HTTP 502 count (7 min)
.\infra\kubernetes\eks\streaming-tests.ps1 -Test DriverRestart  # b. deletes the driver pod during traffic; waits for a batch from the new driver; vs Citus (8 min)
.\infra\kubernetes\eks\streaming-tests.ps1 -Test LateData       # c. a 20-second-old ping is counted, a 3-minute-old one dropped (5 min)
```

To look at the job and its checkpoint yourself:

```powershell
kubectl -n geopulse get sparkapplication,pods -l 'sparkoperator.k8s.io/app-name=geopulse-live-statistics'
kubectl -n geopulse logs geopulse-live-statistics-driver --tail=50
$bucket = terraform -chdir=infra\terraform\aws output -raw data_bucket_name
$prefix = terraform -chdir=infra\terraform\aws output -raw spark_checkpoint_prefix
aws s3 ls "s3://$bucket/$prefix/" --recursive --summarize | Select-String 'Total Objects'   # grows, then levels off: Spark keeps the last 100 batches
kubectl -n geopulse exec geopulse-phase3-redis-0 -- redis-cli dbsize               # cells x minutes with statistics
```

**12. Data lake tests (Stage 6, about 35 minutes).** Run after `deploy.ps1`, one at a time, in this
order; each ends with `PASS:` or an error. The lake is read inside the cluster
(`streaming/lake_query.py` in the `geopulse-lake-query` pod), Citus through `psql` in
the coordinator and Redis through `redis-cli`; nothing prints a password, the bucket
name or the ALB address. a to c (and e) are the core of the stage; d (Airflow) can
follow if time allows.

```powershell
.\infra\kubernetes\eks\lake-tests.ps1 -Test Permissions   # the lake permission check again, for the record
.\infra\kubernetes\eks\lake-tests.ps1 -Test Archive       # a. traffic; the archiver's driver is deleted mid-way; every Citus ping in the lake once (0 lost, 0 duplicates)
.\infra\kubernetes\eks\lake-tests.ps1 -Test Backfill      # b. 10,000 synthetic pings over the 7 days before today, run twice: 10,000 rows both times
.\infra\kubernetes\eks\lake-tests.ps1 -Test LiveVsBatch   # c. traffic plus late pings; batch vs live (Redis) vs Citus per H3 cell and minute
.\infra\kubernetes\eks\lake-tests.ps1 -Test Expiry        # e. snapshot expiry: snapshots per table before and after, rows unchanged
.\infra\kubernetes\eks\lake-tests.ps1 -Test Airflow       # d. triggers the DAG by hand; the batch and expiry SparkApplications must succeed
```

**The lake is reset every session.** Its files live under `lake/session-<id>/` in the
data bucket and its tables in the Glue database `geopulse_analytics`, which Terraform
creates with the cluster. `remove.ps1` deletes the files, and `terraform destroy`
deletes the database with its tables, so the next session starts empty. The 30-day
history the batch is built for is not kept between sessions on purpose: a few
sessions' worth would not show anything the backfill (test b) does not.

On EKS the DAG has no schedule (`GEOPULSE_BATCH_SCHEDULE=none`): it runs only when
triggered. The cluster lives about two hours a session, so 02:00 UTC would never come,
and switching a scheduled DAG on would start one unplanned run for the most recent
02:00 at deploy time (Airflow 3 does that even with `catchup=False`).

**Airflow.** It has no public address either; reach it through `kubectl
port-forward` (127.0.0.1 only). The admin password exists only in the
`geopulse-airflow` Secret and the Terraform state; do not read it out. For a
documentation image, use the capture tool's Airflow mode: it gets a 5-minute token for
the read-only `capture-viewer` user from inside the pod (never printed or saved) and
shows times in UTC.

```powershell
Invoke-Expression (terraform -chdir=infra\terraform\aws output -raw airflow_port_forward_command)   # then http://127.0.0.1:8080
tools\docs-capture\.venv\Scripts\python tools\docs-capture\capture_web.py `
  --airflow-path /dags/geopulse_nightly_batch/runs/<run id> --expect geopulse_nightly_batch `
  --expect run_spark_batch --name <name> --out-dir docs\img\aws\stage6 --title "<title>"
```

**Grafana and Prometheus.** Neither has a public address. Reach them through
`kubectl port-forward`, which listens on 127.0.0.1 only. Grafana lets visitors
view dashboards without signing in (read-only Viewer), so no password is needed or
printed. The admin password exists only in the `geopulse-grafana-admin` Secret and the
Terraform state; do not read it out.

```powershell
kubectl -n monitoring port-forward svc/geopulse-monitoring-grafana 3000:80        # then http://127.0.0.1:3000/d/geopulse-eks
kubectl -n monitoring port-forward svc/geopulse-monitoring-kube-p-prometheus 9090  # then http://127.0.0.1:9090/targets
```

The dashboard "GeoPulse on EKS: autoscaling and health" shows consumer lag, writer
pods (wanted by KEDA and running), pings per second, API latency, and CPU and memory
per node. For a documentation image, keep the Grafana port-forward running in
another window and use the capture tool's Grafana mode (fixed time range, kiosk
mode, retried until every panel has rendered). `--to` must already have passed: the
tool refuses a time in the future, because a rate over a window that has not finished
yet is extrapolated and can draw values that never happened (see lessons learned):

```powershell
tools\docs-capture\.venv\Scripts\python tools\docs-capture\capture_web.py --grafana-uid geopulse-eks `
  --from <start>Z --to <end>Z --height 1000 --expect "Kafka writer pods" --expect "Kafka consumer lag (pings waiting for the writer)" `
  --expect "Pings per second" --expect "CPU used per node" --name <name> --out-dir docs\img\aws\stage4 --title "<title>"
```

**Why the control plane can reach KEDA and the operator's webhook.** The EKS
control plane calls KEDA's metrics API server (port 6443 on the pod), KEDA's admission
webhook (9443) and the Prometheus Operator's webhook (10250). The EKS module's node
security group already allows traffic from the cluster security group on 443 and 10250
(its base rules) and on 4443, 6443, 8443, 9443 and 10251 (its "recommended" webhook
rules, on unless `node_security_group_enable_recommended_rules = false`, which `eks.tf`
does not set), so no rule is added. Pods use IP addresses on the node's own network
interfaces, so these node rules cover them. Both webhooks let objects through unchecked if they cannot be reached,
so the `Webhooks` test proves the path by having each one refuse an invalid object.
The Spark Operator's webhook (Stage 5) also listens on 9443. It is set to refuse
objects when it cannot be reached, but it only handles SparkApplications and pods that
the operator starts (label `sparkoperator.k8s.io/launched-by-spark-operator`), so the
API, writer and databases never depend on it. A running Spark job proves the path:
every driver and executor pod passes through this webhook when it is created, and
with that failure policy it could not be created if the webhook were unreachable.

**Scaling during a session.** `core_desired_size` in `terraform.tfvars` only
applies when the cluster is created; the node group ignores later changes. To
change a running cluster:

```powershell
aws eks list-nodegroups --cluster-name geopulse            # names start with core- / loadgen-
aws eks update-nodegroup-config --cluster-name geopulse --nodegroup-name <core-name> `
  --scaling-config minSize=1,maxSize=4,desiredSize=3
aws eks update-nodegroup-config --cluster-name geopulse --nodegroup-name <loadgen-name> `
  --scaling-config minSize=0,maxSize=1,desiredSize=1      # set back to 0 when the load test ends
```

**Load test (Stage 7).** k6 runs as a Kubernetes Job on the loadgen Spot node (its own
taint and label, so nothing else lands there) and sends pings to the API's in-cluster
Service, not the ALB: the result measures GeoPulse, not the laptop's upload or the ALB.
Deploy without Airflow (it is not part of the ingest path and its CPU is better left to
the writers), run the steps in this order, and scale the node back to 0 before
`remove.ps1`. Each step's k6 log and one JSON line per step go to
`%LOCALAPPDATA%\geopulse-load\ladder-<date>\`, outside the repository.

```powershell
cmd /c "powershell -NoProfile -ExecutionPolicy Bypass -File infra\kubernetes\eks\deploy.ps1 -SkipAirflow > %TEMP%\geopulse-deploy.txt 2>&1"
.\infra\kubernetes\eks\load-tests.ps1 -Test Loadgen -Nodes 1   # Spot node Ready (3–5 min)
.\infra\kubernetes\eks\load-tests.ps1 -Test Ladder             # 250 → 3,000 pings/s, 3 min each, stops at the first failing step (≤ 60 min)
.\infra\kubernetes\eks\load-tests.ps1 -Test FollowUp -Change ApiReplicas   # or -Change WriterBatch: a second ladder from the stop rate, one change
.\infra\kubernetes\eks\load-tests.ps1 -Test ZeroLoss           # every accepted ping stored exactly once
.\infra\kubernetes\eks\load-tests.ps1 -Test Loadgen -Nodes 0   # before remove.ps1
```

The ladder prints a table at the end and the Grafana time range covering every step
(`--from ... --to ...`), for the capture tool's Grafana mode. A step fails when more
than 1 % of pings fail or are not sent, k6's p95 is above 250 ms, or the Kafka lag is
still growing at the end of the step (at least 2,000 waiting and 1,000 more than 60 s
earlier). Pick the follow-up's one change from the evidence: in Stage 7 the API failed
first, so the follow-up used 4 API pods (`-Change ApiReplicas -ApiReplicas 4`); the
writers' batch mode is `-Change WriterBatch`. The script undoes the change afterwards.
It reads Prometheus with `promtool` inside the Prometheus pod: the API server's
service proxy cannot reach port 9090 on EKS (lessons learned, entry 51). `remove.ps1`
also deletes the k6 Job and its script, and lists any loadgen node that is still
running.

---

## c) End of a session

Kubernetes can create AWS resources that **Terraform does not know about**: EBS
volumes (from PVCs) and load balancers (from `LoadBalancer` services or ingresses).
Delete them **while the cluster is still running**, so the controllers inside it
clean them up. Otherwise `terraform destroy` can hang, fail, or leave them billing.

```powershell
# 0. If a load test ran: scale the loadgen node back to 0 (load-tests.ps1 -Test Loadgen -Nodes 0).
# 1. Remove the app. In order: the k6 load-test Job, Airflow (waits until its pod is gone, so it cannot start
#    another job), the writer's ScaledObject (while KEDA can still release it), the
#    GeoPulse monitoring objects, the Ingress (the controller then deletes the ALB), the
#    API and writer, every SparkApplication (the live-statistics job, the lake archiver
#    and any lake job; while the Spark Operator runs; waits until their pods are gone),
#    the lake-query pod and Redis, this session's files on S3 (the two checkpoint
#    prefixes and the lake prefix, only those; checks that 0 remain), the Kafka topics (while the Strimzi operator can
#    still release them), the Kafka cluster, a wait until every Kafka pod is gone,
#    Citus, then the volume claims in the geopulse, kafka, monitoring and airflow
#    namespaces (Strimzi keeps broker claims on purpose; monitoring has none), and waits
#    until every EBS volume is gone. It ends by listing ingresses, LoadBalancer services,
#    ScaledObjects, the GeoPulse monitoring objects, SparkApplications, Spark pods and
#    the lake-query pod, the k6 Job and loadgen nodes, Airflow, Redis, the object counts of the three S3 prefixes,
#    Kafka resources, PVCs and PVs: all must be empty (count 0). It also prints how many
#    tables the Glue database still has; they go with the database at destroy.
..\..\kubernetes\eks\remove.ps1

# 2. Anything else you created by hand (other namespaces, LoadBalancer services):
kubectl get pvc,svc,ingress -A

# 3. Destroy the cluster (10–15 minutes). Read the plan: 101 to destroy. Terraform
#    removes KEDA, then the monitoring stack, the Strimzi operator, the Spark Operator
#    and their namespaces, the Spark checkpoint and lake roles, the Glue database (with
#    its tables) and the Airflow namespace and Secret, before the cluster.
cd infra\terraform\aws
terraform plan -destroy -out=tfplan-destroy
terraform apply tfplan-destroy
```

If your IP changed since the start of the session, update `api_allowed_cidrs`
and run `terraform apply` before destroying; otherwise Terraform cannot reach the
cluster to delete the StorageClass.

---

## d) After destroy: check for leftovers that still cost money

Run these (all read-only). Each should print nothing, or an empty list.

```powershell
aws eks list-clusters
aws ec2 describe-instances --filters Name=instance-state-name,Values=pending,running `
  --query "Reservations[].Instances[].InstanceId"
aws ec2 describe-volumes --filters Name=status,Values=available `
  --query "Volumes[].[VolumeId,Size,Tags]"                     # unattached EBS volumes
aws ec2 describe-volumes --filters Name=tag:project,Values=geopulse --query "Volumes[].VolumeId"
aws elbv2 describe-load-balancers --query "LoadBalancers[].LoadBalancerName"
aws elbv2 describe-target-groups --query "TargetGroups[].TargetGroupName"
aws elb describe-load-balancers --query "LoadBalancerDescriptions[].LoadBalancerName"
aws ec2 describe-nat-gateways --filter Name=state,Values=pending,available `
  --query "NatGateways[].NatGatewayId"
aws ec2 describe-addresses --query "Addresses[].[PublicIp,AllocationId]"   # Elastic IPs
aws logs describe-log-groups --log-group-name-prefix /aws/eks --query "logGroups[].logGroupName"
aws ec2 describe-vpcs --filters Name=tag:project,Values=geopulse --query "Vpcs[].VpcId"
aws iam list-roles --query "Roles[?starts_with(RoleName, 'geopulse')].RoleName"   # Pod Identity roles (Spark checkpoint, lake)
# Spark checkpoint and lake files (expect 0; remove.ps1 deletes each session's prefixes,
# and the bucket's lifecycle rules delete anything left under checkpoints/ or
# lake/session- after 3 days):
$bucket = terraform -chdir=bootstrap output -raw data_bucket_name
aws s3 ls "s3://$bucket/checkpoints/" --recursive --summarize | Select-String 'Total Objects'   # expect 0
aws s3 ls "s3://$bucket/lake/" --recursive --summarize | Select-String 'Total Objects'          # expect 0
aws glue get-databases --query "DatabaseList[?starts_with(Name, 'geopulse')].Name"              # the lake's database: expect []
```

`aws elbv2 describe-target-groups` and the tag-filtered `describe-volumes` matter
most after a Kafka session: the ALB's target groups and the six 20 GiB database and
Kafka volumes are created by Kubernetes, not Terraform.

These are meant to stay, so they are not in the list above: the state bucket and
the data bucket (S3), the budgets, and the three ECR repositories (`aws ecr
describe-repositories` lists geopulse-api, geopulse-spark and geopulse-airflow).

In the AWS Console, the next day: **Billing and Cost Management → Bills** (or
Cost Explorer, grouped by service) should show charges only for the hours the
cluster ran. Charges appear with a delay of up to 24 hours.

Delete anything you find from the console or the matching `aws ... delete-*`
command. If the VPC is still there, `terraform destroy` probably failed; run it
again and read the error.

---

## e) Cost estimate (us-east-1, on-demand list prices; check current AWS pricing)

| Item | Per hour |
|---|---|
| EKS control plane | $0.100 |
| 3 × m5.xlarge core nodes ($0.192 each) | $0.576 |
| NAT gateway (plus $0.045 per GB of internet traffic it carries) | $0.045 |
| Public IPv4 address for the NAT gateway | $0.005 |
| 3 × 40 GiB gp3 node disks ($0.08 per GiB-month) | ~$0.013 |
| **Running cluster, 3 core nodes** | **~$0.74/h** (4 nodes, Stage 6: ~$0.93/h) |
| Application Load Balancer (plus about $0.008 per LCU-hour; light test traffic uses under 1 LCU) | ~$0.023 |
| The ALB's 2 public IPv4 addresses ($0.005 each) | $0.010 |
| 3 × 20 GiB gp3 Citus volumes | ~$0.007 |
| 3 × 20 GiB gp3 Kafka broker volumes | ~$0.007 |
| **Cluster with GeoPulse (Citus, Kafka, writer, API)** | **~$0.79/h** |
| KEDA and monitoring (Stage 4): pods on the same nodes, no new AWS resources (Prometheus has no volume) | $0.000 |
| Redis 5 GiB gp3 volume (Stage 5) | ~$0.001 |
| Spark checkpoint on S3: a few small writes per batch while traffic flows ($0.005 per 1,000 writes); storage is a few MB | up to ~$0.05 |
| **Cluster with GeoPulse and live statistics (Stage 5)** | **~$0.80–0.85/h** |
| Fourth core node (Stage 6: the archiver, Airflow, the lake-query pod and one lake job at a time do not fit on 3) | $0.192 |
| Airflow 2 GiB gp3 volume; Glue database (free tier: first million objects and requests a month); lake writes on S3 (a few per archiver commit, once a minute) | under ~$0.01 |
| **Cluster with GeoPulse, live statistics and the data lake (Stage 6)** | **~$1.00–1.05/h** |
| Each extra core node | +$0.19/h |
| With 2 core nodes and no Kafka (Stage 2 setup) | ~$0.58/h |
| loadgen Spot node, only while scaled to 1 (Spot prices vary) | ~$0.05–0.10/h |
| **Stage 7 load test (Stage 6's 4 nodes without Airflow, plus the loadgen node)** | **~$1.10/h**; the 91-minute session about $1.65 |

- **Per session:** 2 hours ≈ $1.60, 4 hours ≈ $3.20 with 3 nodes; with Stage 6's 4
  nodes 2 hours ≈ $2.05 (plus a few cents of NAT traffic for image pulls).
- **If left running by mistake:** ~$19 per day, ~$575 per month (4 nodes: ~$25 per
  day, ~$750 per month). The budget alerts exist for this case.
- **Per month at your pace:** the $20 alert fires after about 25 cluster-hours
  (about 20 with 4 nodes); $50 after about 63 (about 50).
- **While destroyed:** close to $0. The state bucket holds a few KB (fractions of a
  cent), budgets are free, and ECR storage is $0.10 per GB-month (a few cents for a
  handful of images; old images beyond the newest 10 per repository are deleted; the
  Stage 5 Spark image was about 1 GB compressed, so about $0.10 per month per version
  kept; the Stage 6 Spark and Airflow images are each about 3 GB unpacked). The data bucket is empty between sessions (checkpoints and lake files are
  deleted).

---

## f) Common errors

| Message | Meaning and fix |
|---|---|
| `NoCredentials` / `ExpiredToken` / `The security token included in the request is expired` | Your `aws login` session ended. Run `aws login` and retry. |
| `Backend initialization required` | Run `terraform init -backend-config=backend.hcl` in this folder. |
| `Error acquiring the state lock` | Another Terraform run is using the state, or a run crashed. Wait and retry. Only if you are sure nothing is running: `terraform force-unlock <LOCK_ID>`. |
| kubectl `dial tcp ...: i/o timeout`, or Terraform `context deadline exceeded` on `kubernetes_storage_class_v1` | Your public IP changed and is no longer allowed to reach the API. Update `api_allowed_cidrs`, then `terraform apply`. |
| kubectl `You must be logged in to the server (Unauthorized)` | Expired AWS session (`aws login`), or kubectl points at an old cluster: rerun the `configure_kubectl` command. |
| PVC `Pending` with `waiting for first consumer` | Normal until a pod uses it. If the pod is also Pending, run `kubectl describe pod <name>`. |
| Node group creation fails with `InsufficientInstanceCapacity` / `UnfulfillableCapacity` (Spot) | AWS has no spare capacity of that type in us-east-1a right now. Try later, or add another type to `loadgen_instance_types` (e.g. `c5.xlarge`). |
| Destroy fails with `DependencyViolation` on a subnet, security group or VPC | Something Kubernetes created (load balancer, network interface, volume) still exists. Find and delete it (section d), then rerun destroy. |
| `Instance cannot be destroyed` ... `prevent_destroy` | You tried to destroy the bootstrap bucket. That is blocked on purpose. |
| `docker push` says `tag invalid` / `already exists` | ECR tags are immutable. Push with a new tag (e.g. the git commit SHA). |
| `docker login`: `400 Bad Request` or `The stub received bad data` | Do not pipe the ECR token through Windows PowerShell or store it in Windows Credential Manager. Use `infra/kubernetes/eks/push-image.ps1` (temporary Docker config). |
| `deploy.ps1`: `Commit your changes under app/ ...` | The image tag is the last commit that changed the image inputs. Commit (or stash) changes to `app/`, `Dockerfile`, `requirements.txt` or `.dockerignore` first. |
| `deploy.ps1`: `No ALB address after 5 minutes` | Read the Ingress events it prints and `kubectl -n kube-system logs deployment/aws-load-balancer-controller`. Common causes: controller not ready, or public subnets missing the `kubernetes.io/role/elb` tag. |
| ALB returns `404` for `/metrics` or `/internal/alerts` | Expected: only `/api/v1/*`, `/dashboard` and `/health` are routed. |
| ALB request times out from your laptop | Your IP changed. Update `api_allowed_cidrs`, `terraform apply`, then rerun `deploy.ps1` (it rewrites the ALB's allowed CIDRs). |
| Terraform `Error locating chart` / `no cached repo found` | Old Helm cache. This stack uses its own Helm settings under `.terraform/helm/`; run `terraform init` again if that folder was deleted. |
| `deploy.ps1`: `The data bucket for the Spark checkpoint does not exist` | Apply the bootstrap stack (section a, step 2). The main stack does not create it. |
| `spark-s3-check.ps1` fails with `AccessDenied` on the write | The Pod Identity association or role is missing or not yet active: `aws eks list-pod-identity-associations --cluster-name geopulse` should list `geopulse/geopulse-spark`. If it is there, wait a minute and rerun `deploy.ps1`. |
| `spark-s3-check.ps1`: `Pod Identity credentials endpoint: not set` | The pod did not get Pod Identity: check that the `eks-pod-identity-agent` add-on is running (`kubectl -n kube-system get ds eks-pod-identity-agent`) and the pod used the `geopulse-spark` service account. |
| `deploy.ps1`: `The Spark job is not running` | `kubectl -n geopulse describe sparkapplication geopulse-live-statistics` (events), then the driver log: `kubectl -n geopulse logs geopulse-live-statistics-driver`. |
| Spark driver or executor `Pending` with `Insufficient cpu` | The nodes are full (see the capacity table in `docs/aws-results.md`, Stage 5). Scale the core node group to 4 ("Scaling during a session", above); the pod starts when the node is ready. |
| `remove.ps1`: `Spark pods still exist after 180 seconds` | The Spark Operator must be running to stop them: `kubectl -n spark-operator get pods`. Then rerun `remove.ps1`. |
| `deploy.ps1`: `The lake permission check failed` | Read the `ALLOWED`/`REFUSED` lines it printed. `ALLOWED ... FAILED` with access denied: the lake's Pod Identity association is missing or not yet active (`aws eks list-pod-identity-associations --cluster-name geopulse` should list `geopulse/geopulse-lake`); wait a minute and rerun `deploy.ps1`. `... left N of M files in S3`: Iceberg's deletes were refused, so snapshot expiry would keep every old file; check the lake policy's `s3:DeleteObject` statement. `REFUSED ... it was allowed`: the policy is wider than intended; do not continue. |
| `deploy.ps1`: `The lake permission check did not finish` | The check stopped before printing its `RESULT:` line, so nothing is known about the permissions yet. Read the exit code it prints (137 means the container was killed, for example by a change to the pod), then rerun `deploy.ps1`: it recreates the lake-query pod first. |
| `deploy.ps1`: `The archiver is not running` | `kubectl -n geopulse describe sparkapplication geopulse-lake-archiver`, then `kubectl -n geopulse logs geopulse-lake-archiver-driver`. |
| `deploy.ps1`: `Airflow did not become ready` | `kubectl -n airflow describe pods`, then the init container's log: `kubectl -n airflow logs deployment/geopulse-airflow -c init` (it migrates the database and creates the two users; it never prints a password). |
| `lake-tests.ps1`: `A value in lake/jobs/<file> was not filled in` | A placeholder or a double-brace value in that file has no value in the script. A comment in those files must not contain either: Airflow and the script process the whole file. |
| `lake-tests.ps1` (test c): `No busy cells found for the late pings.` | After 4 tries, Redis returned no live statistics for that minute. Check the live job is running (`kubectl -n geopulse get sparkapplication geopulse-live-statistics`) and the simulator sent pings; then run the test again. |
| Airflow DAG run `failed` (test d) | In the Airflow UI (port-forward), open the failed task's log; then `kubectl -n geopulse get sparkapplication` and the driver log. `403 Forbidden` on SparkApplications means the `geopulse-airflow-spark` Role or its binding is missing. |
| Airflow pod `Pending` with `Insufficient cpu` or `memory` | The cluster has 3 core nodes instead of 4. Scale the core node group to 4 (see "Scaling during a session"). |
| `Error: Invalid value for variable` on `api_allowed_cidrs` | It needs a list like `["203.0.113.10/32"]`; `0.0.0.0/0` is refused. |
| `deploy.ps1`: `Kafka did not become ready` | Run `kubectl -n kafka get pods,pvc` and `kubectl -n kafka logs deployment/strimzi-cluster-operator`. A broker `Pending` with an unbound PVC usually means a node or the EBS CSI driver is not ready yet; wait and rerun `deploy.ps1` (it is safe to repeat). |
| API pods restart (`CrashLoopBackOff`) with a Kafka error in `kubectl -n geopulse logs deployment/geopulse-api` | The API connects to Kafka when it starts. Kafka was not ready, or the topics are missing: `kubectl -n kafka get kafka,kafkatopic`. |
| `remove.ps1`: `The Kafka topics were not deleted` | Each KafkaTopic has a finalizer that the Strimzi entity operator removes. Check it is running (`kubectl -n kafka get pods`) and rerun. Only if the operator is gone for good: `kubectl -n kafka patch kafkatopic <name> --type=merge -p '{"metadata":{"finalizers":[]}}'`. |
| `terraform destroy` waits a long time on `kubernetes_namespace_v1.kafka` | Kafka resources or volume claims are still in the namespace; `remove.ps1` was skipped or failed. Run it, then destroy again. |
| `kafka-tests.ps1`: `KEDA is paused at 0 writers` | An Autoscale, Alert or WriterOutage run was interrupted before it could un-pause. Run the command it prints (`kubectl -n geopulse annotate scaledobject geopulse-kafka-writer autoscaling.keda.sh/paused-replicas-`). |
| `kubectl scale` on the writer seems to be ignored | KEDA's autoscaler owns the replica count. Pause KEDA instead (annotation `autoscaling.keda.sh/paused-replicas`), as the tests do. |
| `deploy.ps1`: `The ScaledObject did not become ready` | `kubectl -n geopulse describe scaledobject geopulse-kafka-writer` and `kubectl -n keda logs deployment/keda-operator`. Usually Kafka or the pings topic is not ready yet; rerun `deploy.ps1`. |
| Grafana capture refused: `dashboard not ready (page shows "No data")` | A query returned nothing in the chosen time range (for example no traffic yet). Pick a range that covers a test, or check the targets at http://127.0.0.1:9090/targets. |
| `terraform destroy` waits on `kubernetes_namespace_v1.keda` | The ScaledObject still exists and KEDA is gone, so its finalizer is never removed. Run `remove.ps1` before destroying. |
| A broker pod restarts with `OOMKilled` during a lag check | A Kafka tool was started without the small heap. Always pass `env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m'` (see b-9). |

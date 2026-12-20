# GeoPulse on AWS: results

This page records what has actually been deployed and measured on AWS. Results come
from real sessions; times are UTC. Costs are estimates from on-demand list prices,
not billed amounts, unless a row says otherwise.

**What runs where:**

- Amazon EKS, Kubernetes 1.36, in us-east-1.
- The VPC has subnets in two Availability Zones (EKS requires two), but all
  nodes and EBS volumes are in one zone, us-east-1a, to keep costs down.
- The cluster is created at the start of each working session and destroyed at
  the end. Only a small bootstrap stack stays: an S3 bucket for Terraform state,
  two monthly budget alerts, the ECR image repositories and (since Stage 5) an S3
  data bucket for Spark's checkpoints and (since Stage 6) the data lake.
- Infrastructure is Terraform in [infra/terraform/aws/](../infra/terraform/aws/).
  Its [README](../infra/terraform/aws/README.md) is the step-by-step runbook.

Account IDs, IP addresses and resource IDs are replaced with placeholders such as
`<account-id>`.

**About the images:** none are hand-taken screenshots. Each one is either
rendered from real terminal output or a headless browser capture, made by
[tools/docs-capture/](../tools/docs-capture/) after private values were replaced.
The caption says which, and the image header shows when. Where only part of an
output is shown, the image says so in an amber note.

**Image tags:** API image tags such as `36781abee502` and `25d529ca0b89` are Git
commit IDs from before the repository's history was rewritten; those commit IDs
no longer exist here, but the images kept those names in ECR until all images were
deleted on December 20.

Problems hit along the way, and how they were handled, are in
[aws-lessons-learned.md](aws-lessons-learned.md).

## Results at a glance

| Stage | What was shown | Key numbers | Details |
|---|---|---|---|
| 1. Foundation | Terraform builds an EKS 1.36 cluster with gp3 storage and destroys it completely | Build 15m13s, teardown 11m38s; about $0.75 for two sessions (one failed apply); nothing left after destroy | [Stage 1](#stage-1-foundation-eks-network-storage-registries) |
| 2. Core app | API and Citus on EKS behind an ALB open only to one IP | 1,200 of 1,200 pings accepted and stored through the ALB; 42-minute session, about $0.40 | [Stage 2](#stage-2-core-app-citus-api-alb) |
| 3. Kafka | 3-broker Kafka, API in Kafka mode; a writer outage and a broker loss lose no pings | Writer outage: 600 of 600 stored, backlog 600 drained in 21 s, 0 lost, 0 duplicates. Broker loss: back in 28.8 s on the same disk, 900 of 900 stored, no failed request. 58-minute session, about $0.75 | [Stage 3](#stage-3-kafka) |
| 4. Autoscaling and monitoring | KEDA scales the Kafka writer on backlog; Prometheus, Grafana and alerts on EKS | 36,000 waiting pings: 1 → 5 → 6 writers in 39 s, all stored in 67 s, back to 1 writer after 5 min, 0 lost, 0 duplicates. Both Kafka alerts fired, reached the API and resolved. 81-minute session, about $1.05 | [Stage 4](#stage-4-scaling-and-observability) |
| 5. Streaming | Redis and the Spark live-statistics job, with its checkpoint on S3 through Pod Identity; the dashboard shows live data through the ALB | Spark vs Citus: 14 of 14 minutes, 2,437 cells, 0 differences. Driver deleted: new driver continued at the next batch (205 → 206), first new batch 76 s after the deletion, nothing counted twice. 3-minute-old ping dropped, 20-second-old ping counted. 63,836 requests through the ALB, 0 HTTP 502s. 88-minute session, about $1.20 | [Stage 5](#stage-5-streaming) |
| 6. Data lake | Iceberg tables on S3 with the Glue catalog, the lake archiver, backfill, batch and snapshot-expiry jobs, Airflow; Pod Identity with no access keys | Archive: 18,000 of 18,000 pings in the lake, 0 lost, 0 extra, 0 duplicates, across a driver restart. Batch vs Citus: 867 of 867 cell-minutes equal; live vs batch differ only in the 3 cells given late pings on purpose. Backfill twice: still 10,000 rows. Expiry: 39 → 5 snapshots, rows unchanged. Airflow DAG run: success in 202 s. 133-minute session with 4 nodes, about $2.30 | [Stage 6](#stage-6-data-lake-phase-7) |
| 7. Load testing | k6 on its own Spot node inside the cluster, sending straight to the API's Service; a rate ladder to find where the system breaks, then one change | 750 pings/s with 2 API pods (0 errors, p95 59 ms); at 1,000/s the API ran out of CPU (23.7 % errors). With 4 API pods: 1,000/s accepted with 0 errors (p95 52 ms), and the 6 writers stored about 980/s, the next limit. About 10 % of the 10,000-vehicle target. Zero loss: 135,001 and 180,001 of 180,001 stored once. 91-minute session, about $1.65 | [Stage 7](#stage-7-load-testing) |

**Contents:** [Stage 1](#stage-1-foundation-eks-network-storage-registries) ·
[Stage 2](#stage-2-core-app-citus-api-alb) ·
[Stage 3](#stage-3-kafka) ([how "zero lost" is measured](#how-zero-lost-is-measured),
[test a](#test-a-end-to-end), [test b](#test-b-writer-outage),
[test c](#test-c-broker-loss), [test d](#test-d-dead-letter-topic)) ·
[Stage 4](#stage-4-scaling-and-observability) ([KEDA and monitoring](#keda-and-monitoring),
[test a](#test-a-end-to-end-1), [webhook check](#webhook-check-readiness-review-item-17),
[test b](#test-b-autoscaling), [Grafana](#grafana), [test c](#test-c-alert-delivery)) ·
[Stage 5](#stage-5-streaming) ([Spark job and checkpoint](#spark-job-and-checkpoint),
[test a](#test-a-live-statistics-vs-citus), [test b](#test-b-driver-restart),
[test c](#test-c-late-data)) ·
[Stage 6](#stage-6-data-lake-phase-7) ([lake permissions](#lake-permissions),
[test a](#test-a-archive), [test b](#test-b-backfill),
[test c](#test-c-live-vs-batch-vs-citus), [test e](#test-e-snapshot-expiry),
[test d](#test-d-airflow)) · [Stage 7](#stage-7-load-testing) ([rate ladder](#rate-ladder),
[where it broke](#where-it-broke-the-api), [follow-up](#follow-up-4-api-pods),
[zero loss](#zero-loss)) ·
[Billed cost](#billed-cost)

---

## Stage 1: Foundation (EKS, network, storage, registries)

**Status:** done (December 14–15, 2026).

**Scope:** VPC, single NAT gateway, S3 gateway endpoint, EKS control plane,
managed node groups (`core` on-demand m5.xlarge, `loadgen` Spot c6i.xlarge
scaled to 0), EKS add-ons, a default `gp3` StorageClass, three ECR
repositories, Pod Identity for the EBS CSI driver. No application workloads
yet.

**Tools:** Terraform 1.17.3, AWS CLI 2.36.33, kubectl 1.36.1. Terraform module
and provider constraints: `terraform-aws-modules/vpc` ~> 6.9,
`terraform-aws-modules/eks` ~> 21.30, AWS provider ~> 6.75, Kubernetes provider
~> 3.6.

### Bootstrap stack (one-time, kept between sessions)

| Item | Result |
|---|---|
| Resources created | 9 |
| State bucket | `geopulse-tfstate-<account-id>`: versioned, encrypted, public access blocked, HTTPS only, `prevent_destroy` |
| Budget alerts | $20 and $50 per month (actual and forecast, by email) |
| Main-stack backend | S3 with native lock file (`use_lockfile = true`); `terraform init` succeeded |

### Session 1: first apply failed (December 14, 2026)

| Item | Result |
|---|---|
| Plan | 72 to add, 0 to change, 0 to destroy |
| Apply | 21:34:47 to 22:24:44 (exit 1) |
| NAT gateway | created in 1m54s |
| EKS control plane | created in 15m44s |
| Core node group | `CREATE_FAILED`: the account was on the AWS Free plan, which blocks m5.xlarge |
| Not created | coredns, kube-proxy, EBS CSI driver and metrics-server add-ons; gp3 StorageClass |
| Destroy plan | 67 to destroy |
| Destroy | 01:16:30 to 01:20:30 on December 15 (4m), 67 destroyed, 0 errors |
| Time resources existed | about 3h46m, of which about 2h51m was waiting between the destroy plan and its approval |
| Estimated cost | about $0.56 (control plane, NAT gateway and its public IPv4, about $0.15/h; no nodes ran) |

![terraform apply error: the core node group failed because the instance type was not eligible for the Free plan](img/aws/stage1/stage1-failed-apply.png)

*Rendered from real terminal output (Git Bash), recorded December 14, 22:24 UTC. Only the error line of the 464-line log is shown.*

### Session 2: successful test session (December 15, 2026)

**Pre-apply checks:**

| Check | Result |
|---|---|
| Account plan | Paid, active (after upgrade from the Free plan) |
| `run-instances --dry-run`, m5.xlarge on-demand, us-east-1a | `DryRunOperation` (would have succeeded) |
| `run-instances --dry-run`, c6i.xlarge on-demand, us-east-1a | `DryRunOperation` (would have succeeded) |
| `run-instances --dry-run`, c6i.xlarge Spot, us-east-1a | `DryRunOperation` (would have succeeded) |
| On-demand standard vCPU quota | 5 (two m5.xlarge need 8) |
| Spot standard vCPU quota | 5 |
| Decision | Ran the test with 1 core node (4 vCPUs); quota increases filed in parallel |

**Apply and cluster health:**

| Item | Result |
|---|---|
| Plan | 72 to add; only change from session 1 was core `desired_size` 2 → 1 |
| Apply | 02:05:06 to 02:20:19 (15m13s), 72 added, 0 errors |
| EKS control plane | 11m46s |
| Core node group / loadgen node group | 1m47s / 47s |
| Add-ons | pod identity agent 8s, vpc-cni 14s, coredns 15s, kube-proxy 25s, EBS CSI 36s, metrics-server 45s |
| gp3 StorageClass | 2s |
| Nodes | 1 Ready, Kubernetes v1.36.7, Amazon Linux 2023, containerd 2.3.7, zone us-east-1a, label `pool=core` |
| StorageClasses | `gp3 (default)` from Terraform; `gp2` (built-in, not default, unused) |
| kube-system pods | 10 of 10 Running: aws-node, coredns ×2, ebs-csi-controller ×2, ebs-csi-node, eks-pod-identity-agent, kube-proxy, metrics-server ×2 |

![terraform apply: 72 added, 0 changed, 0 destroyed](img/aws/stage1/stage1-apply-summary.png)

*Rendered from real terminal output (Git Bash), recorded 02:20 UTC. Only the summary line is shown.*

![One Ready node in us-east-1a with pool core, gp3 as the default StorageClass, and 10 system pods Running](img/aws/stage1/stage1-cluster-check.png)

*Rendered from real terminal output (Git Bash), recorded 02:20 UTC. Re-rendered from the saved output with shorter lines, so the text is larger.*

**gp3 disk test** (1 GiB PVC plus a busybox pod that writes and reads a file):

| Step | Result |
|---|---|
| PVC | `Bound`, 1Gi, StorageClass gp3 |
| Pod output | `ok` |
| EBS volume | gp3, 1 GiB, us-east-1a, encrypted, in-use, tagged `project=geopulse` |
| After deleting pod and PVC | 0 PVs; AWS returned `InvalidVolume.NotFound` for the volume (it was deleted) |

![gp3 test: claim Bound, pod log ok, EBS volume gp3 1 GiB in us-east-1a, encrypted, in-use](img/aws/stage1/stage1-gp3-test.png)

*Rendered from real terminal output (PowerShell), recorded 02:20 UTC. The EBS details come from the AWS CLI instead of a console screenshot.*

![The test volume had the project tag; after deleting the claim, AWS reports the volume does not exist](img/aws/stage1/stage1-gp3-cleanup.png)

*Rendered from real terminal output (Git Bash), recorded 02:21 UTC. The "not found" error is the expected result. Re-rendered from the saved output with shorter lines, so the text is larger.*

**Teardown:**

| Item | Result |
|---|---|
| Kubernetes checks before destroy | no PVCs, no PVs, no LoadBalancer Services, no Ingresses |
| Destroy plan | 72 to destroy |
| Destroy | 02:26:38 to 02:38:16 (11m38s), 72 destroyed, 0 errors |
| Terraform state after destroy | empty |
| Time resources existed | about 33 minutes (02:05 to 02:38) |
| Estimated cost | about $0.19 (about $0.35/h with 1 core node) |

![terraform apply of the destroy plan: 72 destroyed](img/aws/stage1/stage1-destroy-summary.png)

*Rendered from real terminal output (Git Bash), recorded 02:38 UTC. Only the summary line is shown.*

### Leftover checks after destroy (us-east-1)

Run after both destroys; all came back empty both times.

| Check | Session 1 | Session 2 |
|---|---|---|
| EKS clusters | none | none |
| Running or pending EC2 instances | none | none |
| Unattached EBS volumes | none | none |
| EBS volumes tagged `project=geopulse` | none | none |
| ALB / NLB | none | none |
| Classic load balancers | none | none |
| NAT gateways (pending, available) | none | none |
| Elastic IPs | none | none |
| CloudWatch log groups `/aws/eks*` | none | none |
| VPCs tagged `project=geopulse` | none | none |
| ECR repositories | none | none |

A later sweep (December 15, 02:53 UTC) of all 17 enabled regions found no EC2
instances, volumes, snapshots, elastic IPs, NAT gateways, interface endpoints,
load balancers, EKS clusters, RDS instances or ECR repositories. In us-east-1
there were no customer-managed KMS keys, Secrets Manager secrets or log groups.
The only remaining resources were the state bucket (1 object, about 1 KB) and
the two budgets.

<details>
<summary>Sweep command and full output (Git Bash; account ID redacted)</summary>

The loop prints a region only if one of its checks returns something (including
an error), so no region lines means every check in every region came back empty.

```bash
export MSYS_NO_PATHCONV=1
REGIONS=$(aws ec2 describe-regions --query "Regions[].RegionName" --output text)
echo "regions checked: $(echo $REGIONS | wc -w)"
for R in $REGIONS; do
  out=""
  v=$(aws ec2 describe-instances --region $R --filters Name=instance-state-name,Values=running,pending,stopping,stopped --query "Reservations[].Instances[].[InstanceId,InstanceType,State.Name]" --output text 2>&1); [ -n "$v" ] && out+="  instances: $v\n"
  v=$(aws ec2 describe-volumes --region $R --query "Volumes[].[VolumeId,Size,State]" --output text 2>&1); [ -n "$v" ] && out+="  volumes: $v\n"
  v=$(aws ec2 describe-snapshots --region $R --owner-ids self --query "Snapshots[].SnapshotId" --output text 2>&1); [ -n "$v" ] && out+="  snapshots: $v\n"
  v=$(aws ec2 describe-addresses --region $R --query "Addresses[].PublicIp" --output text 2>&1); [ -n "$v" ] && out+="  elastic IPs: $v\n"
  v=$(aws ec2 describe-nat-gateways --region $R --filter Name=state,Values=pending,available --query "NatGateways[].NatGatewayId" --output text 2>&1); [ -n "$v" ] && out+="  NAT: $v\n"
  v=$(aws ec2 describe-vpc-endpoints --region $R --filters Name=vpc-endpoint-type,Values=Interface --query "VpcEndpoints[].VpcEndpointId" --output text 2>&1); [ -n "$v" ] && out+="  interface endpoints: $v\n"
  v=$(aws elbv2 describe-load-balancers --region $R --query "LoadBalancers[].LoadBalancerName" --output text 2>&1); [ -n "$v" ] && out+="  ALB/NLB: $v\n"
  v=$(aws elb describe-load-balancers --region $R --query "LoadBalancerDescriptions[].LoadBalancerName" --output text 2>&1); [ -n "$v" ] && out+="  classic ELB: $v\n"
  v=$(aws eks list-clusters --region $R --query "clusters" --output text 2>&1); [ -n "$v" ] && out+="  EKS: $v\n"
  v=$(aws rds describe-db-instances --region $R --query "DBInstances[].DBInstanceIdentifier" --output text 2>&1); [ -n "$v" ] && out+="  RDS: $v\n"
  v=$(aws ecr describe-repositories --region $R --query "repositories[].repositoryName" --output text 2>&1); [ -n "$v" ] && out+="  ECR: $v\n"
  [ -n "$out" ] && printf "== $R\n$out"
done
echo "--- global: S3 buckets"; aws s3api list-buckets --query "Buckets[].Name" --output text
echo "--- state bucket size"; aws s3 ls s3://geopulse-tfstate-<account-id> --recursive --summarize | tail -2
echo "--- budgets"; aws budgets describe-budgets --account-id <account-id> --query "Budgets[].BudgetName" --output text
echo "--- customer KMS keys us-east-1"; for k in $(aws kms list-keys --region us-east-1 --query "Keys[].KeyId" --output text); do aws kms describe-key --region us-east-1 --key-id $k --query "KeyMetadata.[KeyId,KeyManager,KeyState]" --output text; done | grep CUSTOMER || echo "none"
echo "--- secrets us-east-1"; aws secretsmanager list-secrets --region us-east-1 --query "SecretList[].Name" --output text
echo "--- log groups us-east-1"; aws logs describe-log-groups --region us-east-1 --query "logGroups[].[logGroupName,storedBytes]" --output text
```

```text
regions checked: 17
--- global: S3 buckets
geopulse-tfstate-<account-id>
--- state bucket size
Total Objects: 1
   Total Size: 1028
--- budgets
geopulse-monthly-20-usd	geopulse-monthly-50-usd
--- customer KMS keys us-east-1
none
--- secrets us-east-1
--- log groups us-east-1
```

</details>

![Leftover checks after the session 2 destroy: every section is empty](img/aws/stage1/stage1-leftover-check.png)

*Rendered from real terminal output (Git Bash), recorded 02:38 UTC. The command first prints the saved destroy log (identity, start and end time, result). An empty section means nothing was found. Re-rendered from the saved output with shorter lines, so the text is larger.*

### vCPU quota increases

| Quota | Before | Requested | Applied value | Request status shown |
|---|---|---|---|---|
| Running On-Demand Standard instances | 5 | 20 | 20 | `CASE_CLOSED` |
| All Standard Spot Instance Requests | 5 | 8 | 32 | `CASE_CLOSED` |

The requests were filed at 02:02:35 UTC on December 15 (before the session 2
apply). The applied values were read at 02:38:42 UTC, after the session 2
destroy, about 36 minutes later. Exactly when within that window they took
effect is not known. `CASE_CLOSED` is the support case status; the applied
value is what counts.

<details>
<summary>Commands and output (request IDs omitted)</summary>

```text
# 01:46:55 UTC - before the requests
aws service-quotas get-service-quota --region us-east-1 --service-code ec2 --quota-code L-1216C47A --query "Quota.[QuotaName,Value]" --output text
aws service-quotas get-service-quota --region us-east-1 --service-code ec2 --quota-code L-34B43A08 --query "Quota.[QuotaName,Value]" --output text
Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances	5.0
All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests	5.0

# 02:02:35 UTC - requests filed
aws service-quotas request-service-quota-increase --region us-east-1 --service-code ec2 --quota-code L-1216C47A --desired-value 20 --query "RequestedQuota.[Id,QuotaName,DesiredValue,Status]" --output text
aws service-quotas request-service-quota-increase --region us-east-1 --service-code ec2 --quota-code L-34B43A08 --desired-value 8 --query "RequestedQuota.[Id,QuotaName,DesiredValue,Status]" --output text
<request-id>	Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances	20.0	PENDING
<request-id>	All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests	8.0	PENDING

# 02:38:37 UTC - request status
aws service-quotas get-requested-service-quota-change --region us-east-1 --request-id <request-id> --query "RequestedQuota.[QuotaName,DesiredValue,Status]" --output text
Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances	20.0	CASE_CLOSED
All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests	8.0	CASE_CLOSED

# 02:38:42 UTC - applied values (same get-service-quota commands as above)
Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances	20.0
All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests	32.0
```

</details>

![Applied vCPU quotas: 20 on-demand, 32 Spot](img/aws/stage2/stage2-vcpu-quotas.png)

*Rendered from real terminal output (PowerShell), captured during the Stage 2 session on December 15, 12:13 UTC. The values are unchanged since 02:38 UTC.*

### Stage 1 totals

| Item | Value |
|---|---|
| Sessions | 2 (1 failed, 1 successful) |
| Estimated cost of both sessions | about $0.75 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Successful build time | 15m13s |
| Successful teardown time | 11m38s |
| Resources left running after teardown | none, apart from the bootstrap stack |

The billed cost per day comes from Cost Explorer once AWS has published the data
(about a day later). See [Billed cost](#billed-cost).

---

The stages below follow the migration order from the readiness review. Their scope
may change; fill in each section as it happens.

## Stage 2: Core app (Citus, API, ALB)

**Status:** done (December 15, 2026).

**Scope:** the GeoPulse API and its Citus database on EKS, reachable through an
Application Load Balancer (ALB):

- AWS Load Balancer Controller: Helm chart 3.8.0, installed by Terraform, with
  Pod Identity and the controller's official v3.8.0 IAM policy.
- `geopulse` namespace and the Citus database Secret, created by Terraform. The
  password is generated by Terraform and never printed.
- Citus: one coordinator and two workers, each on a 20 GiB gp3 volume, plus the
  bootstrap job that registers the workers and creates the distributed table.
- API: 2 replicas, image from ECR.
- Ingress: an internet-facing ALB on port 80, open only to my IP address (one
  /32 range). Only `/api/v1`, `/dashboard` and `/health` are routed.
- ECR repositories moved to the bootstrap stack, so pushed images survive
  between sessions.

Redis was moved to Stage 5, where it is needed for streaming. Without it, the
dashboard's live statistics are unavailable (see below).

**How to run it:** [infra/terraform/aws/README.md](../infra/terraform/aws/README.md)
(apply, then `infra/kubernetes/eks/deploy.ps1`; before destroy,
`infra/kubernetes/eks/remove.ps1`).

### Bootstrap change and API image

| Item | Result |
|---|---|
| Bootstrap plan | 6 to add: 3 ECR repositories, 3 lifecycle rules (keep the 10 newest images) |
| Bootstrap apply | 11:52:17 to 11:52:20, 6 added |
| ECR settings | tags immutable, scan on push, AES-256 encryption |
| API image | `geopulse-api:36781abee502` (tag = git commit), 80 MB compressed |
| Push | 25 s, done while the cluster was being created |

![Bootstrap apply: 6 added](img/aws/stage2/stage2-bootstrap-ecr-apply.png)

*Rendered from real terminal output (Git Bash), recorded December 15, 11:52 UTC. Only the summary line is shown.*

![Three ECR repositories: immutable tags, scan on push, AES256](img/aws/stage2/stage2-ecr-repositories.png)

*Rendered from real terminal output (PowerShell), captured December 15, 11:52 UTC.*

### Session (December 15, 2026)

| Step | Result |
|---|---|
| Preflight | AWS sign-in OK; IP matches the ALB allow-list; vCPU quotas 20 on-demand / 32 Spot; Docker running |
| Plan | 74 to add, 0 to change, 0 to destroy |
| Apply | 11:58:03 to 12:12:56 (14m53s), 74 added, 0 errors |
| `deploy.ps1` | 12:13:30 to 12:14:36 (66 s): Citus ready, bootstrap job complete, API rolled out, Ingress created |
| ALB answering `/health` | 12:16:46 (about 2 minutes after the deploy) |
| Simulator run | 12:18 to 12:20 |
| `remove.ps1` | 12:23:05 to 12:24:02 (57 s) |
| Destroy plan | 74 to destroy |
| Destroy | 12:28:31 to 12:40:09 (11m38s), 74 destroyed, 0 errors |
| Time the cluster existed | 42 minutes (11:58 to 12:40) |
| Estimated cost | about $0.40 (about $0.57/h: control plane, 2 × m5.xlarge, NAT gateway, ALB, 60 GiB gp3) |

![terraform apply: 74 added](img/aws/stage2/stage2-apply-summary.png)

*Rendered from real terminal output (Git Bash), recorded December 15, 12:12 UTC. Only the summary line is shown.*

### Cluster

| Check | Result |
|---|---|
| Nodes | 2 Ready, Kubernetes v1.36.7, both in us-east-1a, label `pool=core` |
| StorageClasses | `gp3 (default)` from Terraform; built-in `gp2` unused |
| kube-system pods | 16 of 16 Running, including 2 AWS Load Balancer Controller pods |
| vCPU quotas | 20 on-demand, 32 Spot (2 × m5.xlarge use 8) |

![Two Ready nodes in us-east-1a, pool core](img/aws/stage2/stage2-nodes.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:22 UTC.*

![gp3 is the default StorageClass](img/aws/stage2/stage2-storageclass.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:13 UTC.*

![16 system pods Running, including two AWS Load Balancer Controller pods](img/aws/stage2/stage2-kube-system-pods.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:13 UTC.*

### App

| Check | Result |
|---|---|
| Pods | API ×2 on different nodes; Citus coordinator and workers spread over both nodes; bootstrap job Succeeded; 0 restarts |
| Volume claims | 3 Bound, 20Gi each, StorageClass gp3 |
| EBS volumes | 3 × gp3, 20 GiB, us-east-1a, encrypted, tagged `project=geopulse` |
| Citus workers (`pg_dist_node`) | 2 registered, both active |
| Ingress | class `alb`, internet-facing ALB, port 80 |

![GeoPulse pods spread over both nodes and three Bound gp3 claims](img/aws/stage2/stage2-geopulse-pods-pvc.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:21 UTC.*

![Three gp3 20 GiB EBS volumes in us-east-1a, encrypted, tagged project=geopulse](img/aws/stage2/stage2-ebs-volumes.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:17 UTC.*

![pg_dist_node lists two active Citus workers](img/aws/stage2/stage2-citus-workers.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:17 UTC. psql inside the coordinator pod uses the pod's own credentials; no password appears.*

![Ingress geopulse-api with class alb and the ALB address](img/aws/stage2/stage2-ingress.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:22 UTC.*

### Through the ALB

| Request | Result |
|---|---|
| `GET /health` | `{"status":"ok","database":"ok"}`, HTTP 200 |
| `POST /api/v1/pings` (one test ping) | stored, returned with `id` 1 |
| `GET /api/v1/pings/count` | `{"count":1}`, HTTP 200 |
| `GET /metrics` | HTTP 404 (not routed by the ALB) |
| `POST /internal/alerts` | HTTP 404 (not routed by the ALB) |

![Health OK, one ping stored, count 1, all through the ALB](img/aws/stage2/stage2-api-through-alb.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:17 UTC. The ALB address is replaced with <alb-dns-name>.*

![GET /metrics and POST /internal/alerts return 404 at the ALB](img/aws/stage2/stage2-internal-not-exposed.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:17 UTC.*

### Simulator run through the ALB

The simulator ran on my laptop and sent one ping per vehicle per second to the
ALB over the internet: `--vehicles 10 --duration 120`.

| Measure | Result |
|---|---|
| Pings expected / accepted / failed | 1,200 / 1,200 / 0 |
| Elapsed, throughput | 120.43 s, 10.0 accepted pings per second |
| Client latency (laptop → ALB → API → Citus → back) | median 34.5 ms, p95 71.4 ms |
| API time (inside the API) | median 7.9 ms, p95 12.3 ms |
| Database transaction | median 4.8 ms, p95 7.4 ms |
| Ping count before → after | 1 → 1,201 |

This is a small functional test, not a load test (that is Stage 7). Client
latency includes the round trip from my laptop to us-east-1.

![Simulator: 1200 of 1200 pings accepted, count 1 before and 1201 after](img/aws/stage2/stage2-simulator-run.png)

*Rendered from real terminal output (PowerShell), captured December 15, 12:18 UTC; the run took 2 minutes.*

![Ping count 1201 after the simulator run](img/aws/stage2/stage2-web-ping-count.png)

*JSON fetched through the ALB and pretty-printed by the capture tool, December 15, 12:21 UTC.*

![Latest five pings for simulated vehicle-00000, sequence numbers 120 down to 116](img/aws/stage2/stage2-web-vehicle-pings.png)

*JSON fetched through the ALB and pretty-printed by the capture tool, December 15, 12:21 UTC. The data was written by the simulator and read back from Citus.*

`received_at` (set by the API) is about 0.9 s earlier than `recorded_at` (set by
the simulator on my laptop): the laptop clock was ahead of the server.

### Dashboard

The dashboard page loads through the ALB, but its live area statistics need
Redis, which is planned for Stage 5. Until then the statistics request returns
503 and the page shows "Request failed (503)." with empty fields.

![Dashboard through the ALB showing Request failed (503) because Redis is not deployed yet](img/aws/stage2/stage2-dashboard.png)

*Headless browser capture (Microsoft Edge), December 15, 12:18 UTC.*

### Teardown

| Item | Result |
|---|---|
| `remove.ps1` | Ingress (and with it the ALB), API, Citus and the 3 volume claims deleted; no Ingresses, LoadBalancer Services, claims or volumes left |
| AWS check before destroy | 0 ALBs, 0 target groups, 0 app EBS volumes |
| Destroy | 74 destroyed (12:28:31 to 12:40:09) |
| Leftover check (us-east-1) | 0 clusters, instances, volumes, load balancers, target groups, NAT gateways, Elastic IPs, EKS log groups and project VPCs |
| Kept on purpose | ECR repositories `geopulse-api`, `geopulse-airflow`, `geopulse-spark`; state bucket; budgets |

![remove.ps1 deletes the app and confirms no Ingresses, claims or volumes remain](img/aws/stage2/stage2-remove-app.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 12:24 UTC. PowerShell's serialized copy of the status lines is not shown, as the image notes.*

![terraform apply of the destroy plan: 74 destroyed](img/aws/stage2/stage2-destroy-summary.png)

*Rendered from real terminal output (Git Bash), recorded December 15, 12:40 UTC. Only the summary line is shown.*

![After the destroy every count is 0; only the three ECR repositories remain](img/aws/stage2/stage2-leftover-check.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 12:40 UTC. Re-rendered from the saved output with shorter lines, so the text is larger.*

### Stage 2 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful) |
| Cluster time | 42 minutes |
| Estimated cost | about $0.40 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Build time (apply + deploy + ALB ready) | about 19 minutes |
| Teardown time (remove + destroy) | about 13 minutes |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 15 to 22.

## Stage 3: Kafka

**Status:** done (December 15, 2026).

**Headline result:** the writer (the program that moves pings from Kafka into
Citus) was stopped while 10 vehicles sent pings for 60 seconds. All 600 pings
were accepted and waited in Kafka: the backlog grew to 600 while the Citus row
count stayed flat. 21 seconds after the writer was restarted the backlog was 0,
and Citus held exactly the 600 pings that were sent: **0 lost, 0 duplicates**.

**Scope:** Kafka on EKS, and the API switched from writing to Citus directly to
publishing to Kafka:

- Strimzi operator 1.3.1 (the same version as the kind setup), installed by
  Terraform with Helm. Its release notes list Kubernetes 1.32 and newer, and it
  is tested on 1.32 to 1.37, which includes this cluster's 1.36.
- Kafka 4.3.2 (pinned): 3 brokers that are also the KRaft controllers, one per
  node, each on a 20 GiB gp3 volume. Replication factor 3 and
  `min.insync.replicas` 2 as on kind: every message is stored on 3 brokers and a
  write counts once 2 have it, so losing one broker loses no acknowledged data
  and does not stop writes.
- Topics `pings` (6 partitions) and `pings-dlq` (dead-letter topic, 1 partition),
  both with 3 copies. New size limits so a load test cannot fill a disk:
  `pings` 1.5 GiB per partition, at most about 10.5 GiB of each 20 GiB disk.
- The writer (same image as the API), pointed at the Citus database Secret, and
  the API in Kafka mode. Both are now plain manifests; on kind this was done with
  `kubectl` patches by a script.
- 3 core nodes instead of 2, so each broker has its own node (see Capacity).
- A test script, `infra/kubernetes/eks/kafka-tests.ps1`, with four tests:
  end to end, writer outage, broker loss, dead-letter.

KEDA autoscaling and monitoring are the next stage. Redis, Spark and Phase 7 are
not part of this one.

**How to run it:** [infra/terraform/aws/README.md](../infra/terraform/aws/README.md)
(apply, then `infra/kubernetes/eks/deploy.ps1`, the tests in step b-9, and
`infra/kubernetes/eks/remove.ps1` before destroy).

### How "zero lost" is measured

The simulator keeps each vehicle's last sequence number in a small file on the
laptop. The test script reads that file before and after a run, which gives the
exact (vehicle, sequence number) pairs that run sent. It then asks Citus for
exactly those pairs:

- **lost** = pings the API accepted (HTTP 202) minus distinct pairs found in Citus;
- **duplicates** = rows found minus distinct pairs
  (`COUNT(DISTINCT (vehicle_id, sequence_number))`).

Backlog ("lag") is read with Kafka's own `kafka-consumer-groups.sh` inside a
broker pod. Citus is queried with `psql` inside its coordinator pod, which needs
no password; nothing in the tests prints a secret.

One limit, stated plainly: Citus has a unique index on
(vehicle_id, sequence_number), so the database itself refuses a second copy of a
ping. The duplicate count therefore shows that no duplicate was *stored*, not that
Kafka never delivered a message twice. The writer has no metric for repeats it
skipped, and logs them only at a level it does not print, so how often that
happened is not measured.

### Session (December 15, 2026)

| Step | Result |
|---|---|
| Preflight | AWS sign-in OK; IP matches the allow-list; vCPU quotas 20 on-demand / 32 Spot (3 × m5.xlarge use 12); Docker running |
| API image | `geopulse-api:25d529ca0b89`, pushed before the apply in 8 s (all layers already in ECR). The tag is now the last commit that changed the image's inputs |
| Plan | 76 to add (Stage 2's 74, plus the `kafka` namespace and the Strimzi operator) |
| Apply | 16:57:23 to 17:16:07 (18m44s), 76 added, 0 errors; the operator took 43 s |
| `deploy.ps1` | 17:16:43 to 17:19:23 (2m40s): Citus, bootstrap, Kafka Ready, both topics Ready, writer, API, Ingress |
| ALB answering `/health` | by 17:21:08 |
| Tests a to d | 17:21 to 17:37, all four passed (details below) |
| `remove.ps1` | 17:38:25 to 17:39:35 (70 s) |
| Destroy plan | 76 to destroy |
| Destroy | 17:43:42 to 17:55:23 (11m41s), 76 destroyed, 0 errors |
| Time the cluster existed | 58 minutes (16:57 to 17:55) |
| Estimated cost | about $0.75 (about $0.74/h for the cluster with 3 nodes, about $0.79/h with Kafka volumes and the ALB) |

![terraform apply: the Kafka namespace and the Strimzi operator, 76 added](img/aws/stage3/stage3-apply-summary.png)

*Rendered from real terminal output (Git Bash), recorded December 15, 17:16 UTC. Only the two Kafka lines and the summary line are shown.*

![deploy.ps1: Citus, then Kafka and both topics, then the writer, then the API](img/aws/stage3/stage3-deploy.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:19 UTC. Progress lines ("Waiting for ...") are left out, as the image notes.*

### Capacity

Each m5.xlarge node can hand out 3,920m CPU (3.92 cores) and 14.45 GiB of memory to
pods ("allocatable"). The table compares what the pods reserve ("requests") with
that. System pods were measured on the cluster; the rest are the values in the
manifests.

| Pods | CPU | Memory |
|---|---|---|
| 3 Kafka brokers (500m, 2 GiB each) | 1.50 | 6.0 GiB |
| Citus coordinator and 2 workers | 2.50 | 5.0 GiB |
| API ×2 and writer | 0.75 | 0.75 GiB |
| Strimzi operator and entity operator | 0.30 | 0.63 GiB |
| System pods (CoreDNS, EBS CSI driver, metrics-server, per-node agents) | 1.06 | 1.29 GiB |
| **Total requested (measured)** | **6.11** | **13.66 GiB** |
| On 2 nodes (7.84 CPU, 28.9 GiB) | about 76 % | about 47 % |
| **On 3 nodes (11.76 CPU, 43.4 GiB)** | **52 %** | **32 %** |

Two nodes would fit, but two of the three brokers would share a node. Losing that
node would leave one copy of each message, below `min.insync.replicas` 2, and
Kafka would stop accepting writes. With 3 nodes each broker has its own node and
the nodes are about half full (49 to 54 % CPU each).

![Three Ready core nodes in us-east-1a, each with 3920m CPU and about 14.4 GiB allocatable](img/aws/stage3/stage3-nodes.png)

*Rendered from real terminal output (PowerShell), captured December 15, 17:16 UTC.*

![Reserved CPU and memory per node: 49 to 54 percent CPU, 28 to 33 percent memory](img/aws/stage3/stage3-node-requests.png)

*Rendered from real terminal output (PowerShell), captured December 15, 17:20 UTC, with everything deployed. Only the "Allocated resources" lines are shown.*

### Kafka

| Check | Result |
|---|---|
| Brokers | 3 Running, one on each node, 0 restarts |
| Volume claims | 3 Bound, 20Gi each, StorageClass gp3 |
| Topics | `pings`: 6 partitions, 3 copies; `pings-dlq`: 1 partition, 3 copies; both Ready |
| `pings` settings in Kafka | `min.insync.replicas=2`, `retention.ms=86400000` (24 h), `retention.bytes=1610612736` (1.5 GiB), `segment.bytes=268435456` (256 MiB) |
| Versions | Kafka 4.3.2, metadata 4.3-IV0, Strimzi operator 1.3.1 |
| API | `PING_INGESTION_MODE=kafka`; database URL from the Secret (not shown) |
| Writer | 1 pod Running, same image as the API |

![Kafka pods (three brokers on three different nodes) and three Bound 20Gi gp3 volume claims](img/aws/stage3/stage3-kafka-pods-pvc.png)

*Rendered from real terminal output (PowerShell), captured December 15, 17:20 UTC.*

![Kafka topics, the Kafka and operator versions, and the pings partitions with their leaders and in-sync copies](img/aws/stage3/stage3-kafka-topics.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:20 UTC. The last command runs Kafka's own tool inside a broker pod. Re-rendered from the saved output with shorter lines, so the text is larger.*

![API environment in Kafka mode, with the database URL shown only as coming from a Secret, and all GeoPulse pods](img/aws/stage3/stage3-api-kafka-mode.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:20 UTC. The command prints each setting's name and where it comes from; Secret values are never read. Re-rendered from the saved output with shorter lines, so the text is larger.*

### Test a: end to end

10 simulated vehicles sent one ping per second for 120 s from my laptop, through
the ALB, to the API, into Kafka; the writer stored them in Citus.

| Measure | Result |
|---|---|
| Pings sent / accepted / failed | 1,200 / 1,200 / 0 |
| Stored in Citus (exactly those pings) | 1,200, all distinct: 0 lost, 0 duplicates |
| Writer caught up (lag 0) | 5 s after the last ping |
| Client latency (laptop → ALB → API → Kafka → back) | median 34.0 ms, p95 49.7 ms |
| API time | median 6.4 ms, p95 9.6 ms |
| Kafka publish (stored on at least 2 brokers) | median 4.0 ms, p95 5.9 ms |
| Citus rows before → after | 1,200 → 2,400 |

This is the second run of test a. The first run (17:21 to 17:23) also had 1,200
of 1,200 pings accepted and stored (Citus 0 → 1,200), but the script's final
check query failed on a Citus restriction, so it printed no verdict. The query
was fixed and the test run again (lessons learned, entry 23).

![Test a: 1200 of 1200 pings accepted and stored, 0 lost, 0 duplicates](img/aws/stage3/stage3-test-a-end-to-end.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:27 UTC. Re-rendered from the saved output of the run after a fix to how the capture tool wraps long titles.*

![Ping count 2400 through the ALB after the two runs of test a](img/aws/stage3/stage3-web-ping-count.png)

*JSON fetched through the ALB and pretty-printed by the capture tool, December 15, 17:27 UTC.*

### Test b: writer outage

The writer was scaled to 0 pods. 10 vehicles then sent pings for 60 s, and the
writer was scaled back to 1.

| Time (UTC) | Phase | Writer pods | Lag (pings waiting in Kafka) | Citus rows |
|---|---|---|---|---|
| 17:29:45 | before | 1 | 0 | 2,400 |
| 17:30:25 | writer stopped | 0 | 0 | 2,400 |
| 17:30:35 | simulator started | 0 | 30 | 2,400 |
| 17:30:52 | | 0 | 180 | 2,400 |
| 17:31:08 | | 0 | 340 | 2,400 |
| 17:31:23 | | 0 | 500 | 2,400 |
| 17:31:39 | | 0 | 600 | 2,400 |
| 17:31:50 | simulator finished | 0 | **600** | **2,400** |
| 17:31:53 | writer scaled back to 1 | 1 | 600 | 2,400 |
| 17:32:01 | | 1 | 568 | 3,000 |
| 17:32:11 | after | 1 | **0** | **3,000** |

| Measure | Result |
|---|---|
| Pings sent / accepted / failed while the writer was stopped | 600 / 600 / 0 |
| Citus rows while the writer was stopped | 2,400 → 2,400 (no change) |
| Peak lag | 600 |
| Lag back to 0 after the writer was scaled up | 21 s, timed from the scale command (about 17:31:50, just before the "scaled back" line was printed), including the pod start |
| Stored in Citus (exactly those pings) | 600, all distinct: **0 lost, 0 duplicates** |
| Whole table afterwards | 3,000 rows, 3,000 distinct (vehicle_id, sequence_number) |

Lag and the row count in one line are read a few seconds apart (each Kafka tool
call starts a small Java program, which takes a few seconds). That is why the 17:32:01 line shows lag 568 next
to 3,000 rows: the writer finished in between.

![Test b: lag grows to 600 while the Citus count stays at 2400, then drains to 0 in 21 s; 0 lost, 0 duplicates](img/aws/stage3/stage3-test-b-writer-outage.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:32 UTC. Re-rendered from the saved output of the run after a fix to how the capture tool wraps long titles. A first attempt at 17:27 stopped before sending any ping because of a bug in the lag check; the writer was restored automatically (lessons learned, entry 24).*

### Test c: broker loss

10 vehicles sent pings for 90 s (10 pings per second). After 15 s, the test
deleted the broker pod that led partition 0 of `pings`, which three of the
10 vehicles write to (calculated from Kafka's key hash, not recorded in the run).

| Measure | Result |
|---|---|
| Broker deleted | `geopulse-brokers-0`, leader of partition 0 |
| Replacement pod Ready | 28.8 s after deletion |
| Same volume | yes: same claim, same EBS volume; new pod |
| All partitions back to 3 in-sync copies | 34.3 s after deletion |
| Partition 0 leader | broker 0 before, broker 1 after |
| Pings sent / accepted / failed | 900 / 900 / 0 |
| Stored in Citus (exactly those pings) | 900, all distinct: 0 lost, 0 duplicates |
| Kafka publish | median 3.6 ms, p95 8.4 ms (test a: p95 5.9 ms) |

No request failed while the broker was gone: the other two brokers still held two
copies of every message, which is all `min.insync.replicas` 2 needs.

![Test c: broker 0 deleted, back in 28.8 s on the same volume, 900 of 900 pings stored](img/aws/stage3/stage3-test-c-broker-loss.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:34 UTC. Re-rendered from the saved output of the run after the title-wrapping fix. Pod UIDs and the volume name are replaced with numbered placeholders; the same placeholder means the same value.*

### Test d: dead-letter topic

Three broken messages were put directly on the `pings` topic with Kafka's own
producer tool: text that is not JSON, a ping without a sequence number, and a
ping with latitude 123.

| Measure | Result |
|---|---|
| Messages added to `pings-dlq` | 3, within 5 s |
| Each dead-letter message keeps | the reason, the original text, the exact bytes (base64), and the source topic, partition and offset |
| Writer lag afterwards | 0: it moved past the broken messages |
| Rows in Citus from them | 0 |

This is the second run of test d; the first (17:35) also passed and is why the
topic starts at 3 and the writer log shows 6 lines. The first run printed each
dead-letter message as one long JSON line, which was hard to read in an image, so
the script now shows the fields one per line.

![Test d: three broken messages go to pings-dlq with their reason, original text and source; the writer keeps going](img/aws/stage3/stage3-test-d-dead-letter.png)

*Rendered from real terminal output (PowerShell), captured December 15, 17:37 UTC. The validation reason is shortened by the script before its "[type=...]" details, as the script's comments say.*

### Teardown

| Item | Result |
|---|---|
| `remove.ps1` | in order: Ingress (and the ALB), API, writer, Kafka topics, Kafka, Citus, then the 6 volume claims in both namespaces; nothing left (70 s) |
| AWS check before destroy | 0 ALBs, 0 target groups, 0 volumes made for claims; only the 3 node root disks |
| Destroy | 76 destroyed (17:43:42 to 17:55:23) |
| Leftover check (us-east-1) | 0 clusters, instances, volumes, load balancers, target groups, NAT gateways, Elastic IPs, EKS log groups and project VPCs |
| Kept on purpose | ECR repositories (`geopulse-api` with images `36781abee502` and `25d529ca0b89`, `geopulse-airflow`, `geopulse-spark`); state bucket; budgets |

![remove.ps1 deletes the ALB, the app, Kafka and all six volume claims, then confirms nothing is left](img/aws/stage3/stage3-remove-app.png)

*Rendered from real terminal output (PowerShell), captured December 15, 17:38 UTC.*

![Before the destroy, AWS shows no ALB, no target group and no claim volume](img/aws/stage3/stage3-pre-destroy-check.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:39 UTC. Re-rendered from the saved output with shorter lines, so the text is larger.*

![terraform apply of the destroy plan: 76 destroyed](img/aws/stage3/stage3-destroy-summary.png)

*Rendered from real terminal output (Git Bash), recorded December 15, 17:55 UTC. Only the summary line is shown.*

![After the destroy every count is 0; only the ECR repositories and two API images remain](img/aws/stage3/stage3-leftover-check.png)

*Rendered from real terminal output (PowerShell), recorded December 15, 17:55 UTC. Re-rendered from the saved output with shorter lines, so the text is larger.*

### Stage 3 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful) |
| Cluster time | 58 minutes |
| Estimated cost | about $0.75 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Build time (apply + deploy + ALB ready) | about 24 minutes |
| Teardown time (remove + destroy) | about 13 minutes |
| Tests | 4 of 4 passed: 2,700 pings sent through the ALB in the passing runs of tests a to c, 0 lost, 0 duplicates stored |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 23 to 28.

## Stage 4: Scaling and observability

**Status:** done (December 16, 2026).

**Headline result:** 36,000 pings were sent while autoscaling was paused with no
writer running, so they all waited in Kafka. When autoscaling was switched back
on, the writer went from 1 pod to 5 and then to 6 (the maximum) within 39
seconds. The backlog was cleared 67 seconds after the switch, and the writer went
back to 1 pod about 5 minutes later. Citus held exactly the 36,000 pings that
were sent: **0 lost, 0 duplicates**. In a separate test, two Prometheus alerts
fired while no writer ran, reached the API, and resolved once the writers were
back.

**Scope:** the kind Phase 5 (KEDA) and Phase 6 (monitoring and alerts) work, on
EKS:

- KEDA 2.21.1 (the same version as kind), installed by Terraform with Helm. The
  writer's ScaledObject is the kind one: 1 to 6 writers, one writer per 1,000
  waiting pings. It removes writers after the backlog has stayed low for
  5 minutes (kind waited 10).
- kube-prometheus-stack 93.3.0 (the same version as kind): Prometheus,
  Alertmanager, Grafana, the Prometheus Operator, kube-state-metrics and
  node-exporter. Prometheus gets 2 GiB of memory and keeps 6 hours of data on
  the node's own disk, so there is no EBS volume to pay for or leave behind.
  Alertmanager sends alerts to the API's `/internal/alerts`, as on kind.
- The kind Phase 6 alert rules, unchanged, and a new dashboard, "GeoPulse on
  EKS: autoscaling and health" (lag, writer pods, pings per second, API
  latency, CPU and memory per node).
- Kafka metrics from two places: Kafka Exporter for the consumer lag (as on
  kind; left out in Stage 3), and the brokers' own metrics through Strimzi's
  metrics reporter.
- Grafana has no public address. It is reached through `kubectl port-forward`
  on 127.0.0.1 and shows dashboards read-only without a sign-in. Terraform
  generates its admin password and keeps it in a Secret; it was never printed.
- `deploy.ps1` and `remove.ps1` handle the new objects. `kafka-tests.ps1` has
  three new tests (Webhooks, Autoscale, Alert). The writer-outage test now pauses
  KEDA instead of scaling the writer by hand, because KEDA would scale it back.

It also closes three items from the readiness review:

| Item | What was wrong | Now |
|---|---|---|
| 11 | Helm chart versions were written only in docs | KEDA 2.21.1 and kube-prometheus-stack 93.3.0 are pinned in Terraform (Strimzi 1.3.1 since Stage 3) |
| 12 | Prometheus had a 768 MiB memory limit on kind | 2 GiB, requested in full; it used about 335 MiB in the session |
| 17 | The control plane must reach KEDA and the webhooks on the nodes | The node security group already allows it; shown by the webhook check below |

Redis, Spark, Phase 7 and load testing are not part of this stage.

**How to run it:** [infra/terraform/aws/README.md](../infra/terraform/aws/README.md)
(apply, `deploy.ps1`, the tests in step b-10, and `remove.ps1` before destroy).

### Session (December 16, 2026)

| Step | Result |
|---|---|
| Preflight | AWS sign-in OK; IP matches the allow-list; vCPU quota 20 (3 × m5.xlarge use 12); Docker running |
| API image | `geopulse-api:2885faef4f32`, built and pushed before the apply in 13 s. The app had not changed, but its last commit got a new ID when the history was rewritten, so the tag was new to ECR |
| Plan | 82 to add (Stage 3's 76, plus the `keda` and `monitoring` namespaces, the Grafana password and its Secret, and the two Helm releases) |
| Apply | 00:45:19 to 01:02:36 (17m17s), 82 added, 0 errors; the monitoring stack took 1m48s and KEDA 39 s |
| `deploy.ps1` | 01:03:11 to 01:06:28 (3m17s): as in Stage 3, plus the ScaledObject (Ready) and the GeoPulse monitoring objects |
| Tests | 01:08 to 01:44: end to end, webhooks, autoscaling with 12,000 and with 36,000 pings, alerts; all passed (details below) |
| `remove.ps1` | 01:47:44 to 01:49:37 (1m53s) |
| Destroy plan | 82 to destroy |
| Destroy | 01:53:57 to 02:06:34 (12m37s), 82 destroyed, 0 errors |
| Time the cluster existed | 81 minutes (00:45 to 02:07) |
| Estimated cost | about $1.05 (about $0.79/h with 3 nodes, the Kafka volumes and the ALB; KEDA and the monitoring stack run on the same nodes and add no AWS charge) |

![terraform apply: the cluster, Strimzi, KEDA and the monitoring stack, 82 added](img/aws/stage4/stage4-apply-summary.png)

*Rendered from real terminal output, recorded December 16, 01:02 UTC. Only the cluster, KEDA, monitoring and Strimzi lines and the summary line are shown.*

### KEDA and monitoring

| Check | Result |
|---|---|
| KEDA | operator, metrics API server and admission webhook all Running. The operator restarted once: on its first start it creates its certificates and exits so that it restarts with them, which is normal |
| Monitoring stack | Prometheus, Alertmanager, Grafana, the operator, kube-state-metrics and node-exporter on each of the 3 nodes, all Running; no volume claims |
| ScaledObject | Ready, not paused; 1 to 6 writers, target 1,000 waiting pings per writer. The autoscaler KEDA made showed lag 0 and 1 writer |
| Prometheus targets | all up, none down: the 3 brokers, Kafka Exporter, both API pods, the 3 KEDA pods, the kubelet and node-exporter on every node, and the stack's own parts |
| Size | 93,055 series in Prometheus, 23,943 of them from the brokers' own metrics; Prometheus used about 335 MiB of its 2 GiB |

![KEDA's three pods and the monitoring stack running, with node-exporter on each node](img/aws/stage4/stage4-keda-monitoring-pods.png)

*Rendered from real terminal output (PowerShell), captured December 16, 01:08 UTC.*

![The writer's ScaledObject is Ready and not paused; its autoscaler allows 1 to 6 writers at 1,000 waiting pings each](img/aws/stage4/stage4-scaledobject.png)

*Rendered from real terminal output (PowerShell), captured December 16, 01:08 UTC.*

![Prometheus scrape targets by job: every target up, none down](img/aws/stage4/stage4-prometheus-targets.png)

*Rendered from real terminal output (PowerShell), captured December 16, 01:08 UTC. Prometheus's own `promtool` runs inside its pod, because the image has no shell or web client.*

### Test a: end to end

12 vehicles sent one ping per second for 120 s through the ALB. 12 is the smallest
number of vehicles that reaches all 6 partitions (Stage 3 used 10, which reach 4),
so every partition has a committed position before the autoscaling tests.

| Measure | Result |
|---|---|
| Pings sent / accepted / failed | 1,440 / 1,440 / 0 |
| Stored in Citus (exactly those pings) | 1,440, all distinct: 0 lost, 0 duplicates |
| Writer caught up (lag 0) | 4 s after the last ping |
| Client latency (laptop → ALB → API → Kafka → back) | median 33.9 ms, p95 52.1 ms |
| API time / Kafka publish | median 8.5 / 5.5 ms, p95 13.0 / 9.1 ms |

![Test a: 1440 of 1440 pings accepted and stored, 0 lost, 0 duplicates](img/aws/stage4/stage4-test-a-end-to-end.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 01:10 UTC.*

### Webhook check (readiness review item 17)

The control plane has to call three things that run on the nodes: KEDA's metrics
API server (which tells Kubernetes the lag), KEDA's admission webhook, and the
Prometheus Operator's admission webhook. Both webhooks are set to let objects
through unchecked when they cannot be reached, so a quiet success would prove
nothing. The test therefore sends objects they must refuse, as dry runs that
create nothing:

| Check | Result |
|---|---|
| Metrics API (`external.metrics.k8s.io`) | Available; it returned the writer group's lag (0) |
| KEDA webhook: a second ScaledObject for the writer | refused: the writer "is already managed by the ScaledObject" |
| Prometheus Operator webhook: an alert rule with broken PromQL | refused: "could not parse expression ... unclosed left parenthesis" |

No new security group rule was needed. The EKS module's node security group
already allows the control plane to reach these ports (runbook, step b-10).

![Webhook check: the metrics API answers, and both webhooks refuse a bad object, so the control plane reaches them](img/aws/stage4/stage4-webhooks.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 01:11 UTC.*

### Test b: autoscaling

How the writer count is decided: every 15 seconds Kubernetes' autoscaler asks
KEDA for the lag (pings waiting in Kafka) and wants one writer per 1,000, at
least 1 and at most 6. It adds at most 4 pods per check, so the first step from 1
writer can reach 5, not 6. It removes writers only when the lag has been low for
the past 5 minutes.

The test pauses KEDA at 0 writers, sends 150 vehicles' pings (one per second
each) so they wait in Kafka, then switches KEDA back on. 150 vehicles put 21 to 28
vehicles on each of the 6 partitions, so all 6 writers have work. It ran twice.

**First run: 12,000 pings (150 vehicles × 80 s)**

| Time (UTC) | Phase | Writers wanted | Writers running | Lag | Citus rows |
|---|---|---|---|---|---|
| 01:12:36 | KEDA paused | - | 0 | 0 | 1,440 |
| 01:14:14 | simulator finished | - | 0 | **12,000** | **1,440** |
| 01:14:18 | KEDA switched back on | 0 | 1 | 12,000 | 1,440 |
| 01:14:28 | | 0 | 1 | 10,614 | 3,271 |
| 01:14:39 | first scaling step | 5 | 4 | 7,686 | 6,515 |
| 01:14:49 | | 5 | 5 | 1,050 | 13,327 |
| 01:14:58 | backlog stored | 5 | 5 | **0** | **13,440** |
| 01:19:43 | 5 minutes later | 2 | 2 | 0 | 13,440 |
| 01:19:54 | | 1 | 1 | 0 | 13,440 |

"Wanted" shows 0 right after the switch because KEDA removes its autoscaler while
paused and creates a new one when switched back on; the first value arrives at
the new autoscaler's first check.

| Measure | Result |
|---|---|
| Most writers wanted / running | 5 / 5 (maximum 6) |
| Switch-on → more than one writer running | 23 s |
| Switch-on → lag 0 | 43 s |
| Lag 0 → back to one writer | 293 s (the 5-minute window) |
| Citus rows while paused | 1,440 → 1,440 (no change) |
| Pings sent / accepted / failed | 12,000 / 12,000 / 0 |
| Stored in Citus (exactly those pings) | 12,000, all distinct: **0 lost, 0 duplicates** |

**Why it stopped at 5 writers.** At the first check after the switch, the lag
(about 8,000 to 10,000) asked for 6, the maximum, but the 4-pods-per-check limit
allowed only 1 → 5. By the next check, 15 s later, the five writers had stored
almost everything: the lag was about 1,000, which asks for 1 or 2 writers, so the
6th was never added.

That happened because the writers were about 3 times faster than estimated. One
writer stored about 180 to 190 pings per second, and six together about 930. The
estimate when the test was designed was about 57 per second per writer, from a
Stage 3 sample. At that rate the backlog would still have held thousands of pings
at the second check, and the 6th writer would have been added. (Lessons learned,
entry 30.)

![Test b, first run: 12,000 pings wait while KEDA is paused; switched on, 1 to 5 writers, lag 0 in 43 s, back to 1 after 5 minutes; 0 lost](img/aws/stage4/stage4-test-b-autoscale.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 01:19 UTC. The "PollingInterval" warning is printed by KEDA's admission webhook each time the test pauses or un-pauses; it is explained in lessons learned, entry 31.*

**Second run: 36,000 pings (150 vehicles × 240 s)**

The test was run again with three times the pings, to show the cap of 6. The
expectation written down before the run: at the first check, lag about 32,000
(wants 32, capped at 6), but only 1 → 5; at the second check, lag about 20,000,
so 5 → 6; 6 until lag 0, about 1 minute after the switch; back to 1 about 5
minutes later. That is what happened:

| Time (UTC) | Phase | Writers wanted | Writers running | Lag | Citus rows |
|---|---|---|---|---|---|
| 01:34:28 | KEDA paused | - | 0 | 0 | 19,439 |
| 01:38:38 | simulator finished | - | 0 | **36,000** | **19,439** |
| 01:38:41 | KEDA switched back on | 0 | 1 | 36,000 | 19,439 |
| 01:38:59 | | 0 | 1 | 32,611 | 23,700 |
| 01:39:09 | first scaling step | 5 | 5 | 24,290 | 32,917 |
| 01:39:18 | second step: the cap | **6** | **6** | 15,523 | 41,617 |
| 01:39:28 | | 6 | 6 | 6,651 | 50,184 |
| 01:39:37 | | 6 | 6 | 1,929 | 53,956 |
| 01:39:47 | backlog stored | 6 | 6 | **0** | **55,439** |
| 01:44:32 | 5 minutes later | 1 | 1 | 0 | 55,439 |

| Measure | Result |
|---|---|
| Most writers wanted / running | **6 / 6 (the maximum)** |
| Switch-on → more than one writer / six writers running | 30 s / 39 s |
| Switch-on → lag 0 | 67 s |
| Lag 0 → back to one writer | 281 s |
| Citus rows while paused | 19,439 → 19,439 (no change) |
| Pings sent / accepted / failed | 36,000 / 36,000 / 0 |
| Stored in Citus (exactly those pings) | 36,000, all distinct: **0 lost, 0 duplicates** |
| Whole table afterwards | 55,439 rows, 55,439 distinct (vehicle_id, sequence_number) |

The writer and lag columns are read a few seconds apart, so per-second rates
taken from neighbouring rows are rough.

In both runs the client latency was higher than in test a (median 155 ms and
136 ms against 34 ms), while the API's own time stayed low (median 3.6 ms and
3.4 ms). The extra time was spent outside the API, probably in the laptop running
150 simulated vehicles at once; that was not measured further.

![Test b, second run: 36,000 pings wait while KEDA is paused; switched on, 1 to 5 to 6 writers, lag 0 in 67 s, back to 1 after 5 minutes; 0 lost](img/aws/stage4/stage4-test-b2-autoscale-36k.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 01:44 UTC.*

### Grafana

The same runs on the dashboard. Two things to know when reading the "Kafka writer
pods" panel: when "wanted by KEDA" and "running" are equal, the yellow "running"
line hides the green one; while KEDA is paused there is no "wanted" line at all,
because the autoscaler does not exist then. "Pings per second" uses one-minute
averages, so short peaks look lower than in the tables (about 600 per second at
the peak of the second run).

![Grafana after the 36,000-ping run: lag up to 36,000 while paused, writers 1 to 5 to 6, lag cleared, back to 1 writer after the 5-minute window](img/aws/stage4/stage4-grafana-after-36k.png)

*Headless browser capture (Edge) of Grafana through `kubectl port-forward` on 127.0.0.1, December 16, 01:45 UTC, range 01:33 to 01:45 UTC. Node names in the CPU and memory panels are the nodes' private VPC addresses. At 01:33 the panel still shows the 4 writers left from the alert test, going back to 1.*

![Grafana after the 12,000-ping run: writers 1 to 5, lag cleared, back to 1 writer after the 5-minute window](img/aws/stage4/stage4-grafana-after.png)

*Headless browser capture (Edge), December 16, 01:21 UTC, range 01:11 to 01:21 UTC. Re-captured: the first capture's range ended 30 seconds in the future and showed a CPU jump on every node that never happened (lessons learned, entry 29).*

![Grafana during the 12,000-ping run, shortly after the writers scaled up](img/aws/stage4/stage4-grafana-during.png)

*Headless browser capture (Edge), December 16, 01:15 UTC, range 01:10 to 01:15 UTC, taken while the writers were still at 5.*

Grafana was checked to be read-only for a visitor who has not signed in: the
dashboard is visible, the page reports that it cannot be edited or saved, and both
the admin API and creating a dashboard answer HTTP 403. (Checked in the session,
not captured as an image.)

![Grafana and Prometheus have only cluster-internal addresses; the only Ingress (the ALB) routes only the API's paths](img/aws/stage4/stage4-grafana-not-public.png)

*Rendered from real terminal output (PowerShell), captured December 16, 01:27 UTC.*

### Test c: alert delivery

KEDA was paused at 0 writers while 20 vehicles sent pings for 300 s, then switched
back on. Two of the kind Phase 6 rules should fire: "writer unavailable" (no
writer pod for 2 minutes) and "backlog" (lag above 1,000 for 2 minutes).
Alertmanager sends alerts to the API, which logs them.

KEDA was paused at about 01:22:19 and switched back on at about 01:28:00. The
lag passed 1,000 between 01:23:33 and 01:23:51, and was 0 again by 01:28:41.

| Alert | Firing in Prometheus (seen by the test) | API log: firing | API log: resolved |
|---|---|---|---|
| GeoPulseKafkaWriterUnavailable | 01:25:06, 167 s after pausing | 01:25:09 | 01:29:09, about 70 s after switching back on |
| GeoPulseKafkaBacklog | 01:26:02, 222 s after pausing | 01:26:09 | 01:30:09, about 130 s after switching back on |

The test looks every 18 to 20 seconds, so its own "at the API" and "resolved"
figures (185 s, 242 s and 77 s in the image) are when it saw the log line; the
table uses the times the API logged. The test stopped watching once the "writer
unavailable" alert was resolved, so the backlog alert's "resolved" line comes from
the API log a minute later (second image). Each rule waits 2 minutes before
firing, which is most of the delay after pausing. Alertmanager sends news about an
alert at most every 2 minutes, and both "resolved" lines came exactly 4 minutes
after the alert's first message, which is why they arrived 1 to 2 minutes after
the lag was 0.

| Measure | Result |
|---|---|
| Pings sent / accepted / failed | 6,000 / 5,999 / 1 |
| Stored in Citus (exactly those pings) | 5,999, all distinct: 0 lost, 0 duplicates |
| Peak lag | 5,979 |

The one failed request was an HTTP 502 from the ALB; it was never accepted, so it
is not counted as lost. The likely cause is a known mismatch: the ALB keeps idle
connections open for 60 s, and the API server closes them after 5 s, so the ALB
can send a request on a connection the API is just closing. This is not proven.
**Follow-up:** raise uvicorn's `--timeout-keep-alive` above 60 s in the API's start
command (the `Dockerfile`'s `CMD`). That needs a new API image, so it is left for
the next stage that rebuilds the image (lessons learned, entry 32).

![Test c: with no writer, WriterUnavailable and then Backlog fire in Prometheus and reach the API; after switching back on, both clear; 0 lost](img/aws/stage4/stage4-test-c-alert.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 01:29 UTC, with lines up to 122 characters so the table stays whole.*

![API log: both alerts firing, then both resolved](img/aws/stage4/stage4-alert-api-log.png)

*Rendered from real terminal output (PowerShell), captured December 16, 01:30 UTC. Pod names include Kubernetes' random suffixes, which are not private.*

### Teardown

| Item | Result |
|---|---|
| `remove.ps1` | in order: the ScaledObject and the GeoPulse monitoring objects (while KEDA and the Prometheus Operator still run), then the Ingress (and the ALB), API, writer, Kafka topics, Kafka, Citus and the 6 volume claims (1m53s) |
| Check before destroy | nothing GeoPulse made left in the cluster; in AWS 0 ALBs, 0 target groups, 0 volumes made for claims; only the 3 node root disks |
| Destroy | 82 destroyed (01:53:57 to 02:06:34) |
| Leftover check (us-east-1) | 0 clusters, instances, volumes, load balancers, target groups, NAT gateways, Elastic IPs, EKS log groups and project VPCs; no customer-managed KMS key |
| Kept on purpose | ECR repositories; state bucket; budgets |

![remove.ps1 deletes the ScaledObject and monitoring objects first, then the ALB, the app, Kafka, Citus and all six volume claims](img/aws/stage4/stage4-remove-app.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 01:49 UTC. Only the "deleted" lines and the last line are shown. The script's own "expect none" checks are left out because Windows PowerShell 5.1 printed kubectl's "No resources found" lines out of order with their headings; the same checks were run again for the next image.*

![Before the destroy: nothing GeoPulse made is left in the cluster, and AWS shows no ALB, target group or claim volume](img/aws/stage4/stage4-pre-destroy-check.png)

*Rendered from real terminal output (PowerShell), captured December 16, 01:51 UTC.*

![terraform apply of the destroy plan: KEDA, the monitoring stack, the cluster and the network, 82 destroyed](img/aws/stage4/stage4-destroy-summary.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 02:06 UTC. Only the KEDA, monitoring, cluster and VPC lines and the summary line are shown.*

![After the destroy every count is 0; only the ECR repositories and their three API images remain](img/aws/stage4/stage4-leftover-check.png)

*Rendered from real terminal output (PowerShell), captured December 16, 02:07 UTC. The KMS key check (no customer-managed key) was run separately and is not in the image.*

### Stage 4 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful) |
| Cluster time | 81 minutes |
| Estimated cost | about $1.05 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Build time (apply + deploy) | about 21 minutes |
| Teardown time (remove + destroy) | about 15 minutes |
| Tests | 5 of 5 passed (end to end, webhooks, autoscaling twice, alerts): 55,440 pings sent through the ALB, 55,439 accepted, 0 lost, 0 duplicates stored |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 29 to 34.

## Stage 5: Streaming

**Status:** done (December 16, 2026).

**Headline result:** the live-statistics job (Spark) ran on EKS with its
checkpoint on S3, and the dashboard showed live data through the ALB. For every
full minute of the comparison tests, each map cell's vehicle count and average
speed from Spark matched the same numbers recomputed from the pings in Citus:
14 minutes, 2,437 cells, **0 differences**. When the Spark driver was deleted during traffic,
the operator started a new one. The new driver carried on from the checkpoint
(batch 205, then 206), and its first batch was stored 76 seconds after the
deletion. Nothing was counted twice or missed. Through the ALB, 63,836 requests
got **0 HTTP 502s**.

![The GeoPulse dashboard through the ALB, updating while the simulator runs (sped up, frames 5 s apart)](img/aws/stage5/stage5-dashboard-live.gif)

*Headless browser capture through the ALB, December 16, 04:56 to 05:00 UTC: 36
frames taken 5 s apart, each shown for 0.5 s (sped up). The ALB's address is
replaced with a placeholder.*

**Scope:** the kind Phase 3 work (Redis, the Spark Operator, the live-statistics
job and its restart test), on EKS:

- **Redis:** the kind Redis, unchanged except for a 5 GiB gp3 volume and
  requests of 0.1 CPU and 128 MiB. The API has its `REDIS_URL` back, so
  `/api/v1/stats/area` and the dashboard work.
- **Spark Operator 2.6.0:** installed by Terraform with Helm. It is tested on
  Kubernetes 1.32 to 1.35; here it was used one version beyond, on 1.36, with
  no problem seen. Its pod webhook applies only to pods the operator starts, in
  the `geopulse` namespace.
- **The job:** the kind SparkApplication through a kustomize overlay. It
  aggregates per H3 cell and UTC minute, with a 1-minute watermark, and writes to
  Redis. It runs as one driver and one executor.
- **Checkpoint on S3:** Spark records which Kafka messages it has finished in a
  checkpoint. On kind that was a disk shared by the driver and the executor.
  Here it is an S3 prefix, one per session:
  `checkpoints/live-stats/session-<random id>/`. Spark reaches it with Pod
  Identity (no access keys). Its role may read, write and delete under that
  prefix only.
- **Data bucket for Stages 5 and 6:** `geopulse-data-<account-id>` is in the
  bootstrap stack, so it stays between sessions like the state bucket. It
  blocks public access, accepts only HTTPS, uses S3-managed encryption, and has
  no versioning. A lifecycle rule deletes anything under `checkpoints/` after 3
  days, as a safety net in case `remove.ps1` is skipped. Stage 6's lake can use
  `lake/` in the same bucket.
- **Spark image:** built from `Dockerfile.streaming` on a Java 21 runtime
  (`eclipse-temurin:21-jre-noble`). It runs as a non-root user (uid 185) and has
  the 7 Kafka and S3 jars inside it, each checked against a pinned SHA-256.
- **API image:** rebuilt with uvicorn's `--timeout-keep-alive 75`, the follow-up
  from Stage 4's single 502 (see
  [lessons learned, entry 32](aws-lessons-learned.md#32-one-request-in-6000-got-an-http-502-from-the-alb)).
- **Scripts:** `deploy.ps1` and `remove.ps1` handle Redis, Spark and the
  checkpoint. `remove.ps1` deletes the session's S3 prefix and checks that 0
  objects are left. `push-image.ps1` builds either image, and
  `streaming-tests.ps1` has the four tests below.

It also closes three items from the readiness review:

| Item | What was wrong | Now |
|---|---|---|
| Must-fix 3 | The Spark driver and executor shared one ReadWriteOnce checkpoint volume. On EBS this fails ("Multi-Attach") when they are on different nodes | There is no checkpoint volume: the checkpoint is on S3. The restart test continued from it |
| Should-fix 4 | Each Spark pod reserved a full CPU | Each reserves 0.5 CPU (still 1 Spark core each). All requests add up to about 9.5 of the 11.8 CPUs on 3 nodes (an estimate from the manifests); no pod waited for room |
| Should-fix 6 | Spark downloaded its Kafka and S3 jars from Maven at every start | The jars are in the image, checked against pinned SHA-256 checksums; nothing is downloaded at start |

The data lake (Phase 7), Airflow and load testing are not part of this stage.

**How to run it:** [infra/terraform/aws/README.md](../infra/terraform/aws/README.md)
(bootstrap apply for the data bucket, then apply, `deploy.ps1`, the streaming
tests in step b-11, and `remove.ps1` before destroy).

### Session (December 16, 2026)

| Step | Result |
|---|---|
| Preflight | AWS sign-in OK; IP matches the allow-list; vCPU quota 20 (3 × m5.xlarge use 12); Docker running |
| Images | built and pushed before the apply: `geopulse-api:6b7ca4a7d67c` (the keep-alive change) and `geopulse-spark:6b7ca4a7d67c`, about 1.07 GB compressed, pushed in 102 s |
| Bootstrap | 6 added (the data bucket and its settings), finished 03:49:42; checked: public access blocked, encryption on, both lifecycle rules enabled |
| Plan | 89 to add (Stage 4's 82, plus the `spark-operator` namespace, the operator's Helm release, the session's random ID, and the Spark role with its policy, attachment and Pod Identity association) |
| Apply | 04:17:04 to 04:37:31 (20m27s), 89 added, 0 errors |
| `deploy.ps1` | the third run succeeded, 04:49:01 to 04:51:19 (2m18s). The first two stopped on bugs in our scripts, not in the cluster (entries 37 and 38). The script applies the same manifests again, so running it again is safe |
| Tests | 04:53 to 05:27: Pod Identity check, live statistics with the 502 count (tests a and d), driver restart (b), late data (c); all passed. The restart test needed two fixes to the test itself first (entries 35 and 36) |
| `remove.ps1` | 05:28:02 to 05:29:44 (1m42s), including the S3 checkpoint |
| Destroy plan | 89 to destroy |
| Destroy | 05:32:22 to 05:44:38 (12m16s), 89 destroyed, 0 errors |
| Time the cluster existed | 88 minutes (04:17 to 05:45) |
| Estimated cost | about $1.20 (about $0.80/h: Stage 4's cluster plus the Redis volume; S3 requests and storage for one session cost well under a cent) |

### Spark job and checkpoint

The Pod Identity check runs before the job starts. It uses a pod with the job's
own image and service account. That pod writes, lists, reads and deletes a file
under the session prefix, and must be refused when it lists the folder above it.
It ran in `deploy.ps1` and again as a recorded test at 04:53 UTC; both passed.

| Check (as the Spark service account) | Result |
|---|---|
| Credentials | from Pod Identity (credentials endpoint and token file set); no access keys in the pod |
| Write a file in its own folder, `checkpoints/live-stats/session-cb229cfc/` | allowed |
| List its own folder | allowed (1 object: the test file) |
| Read the file back | allowed, content matches |
| Delete the file | allowed; gone afterwards |
| List the parent folder, `checkpoints/` | **refused (access denied)**, as intended: the role can see only its own session's folder |

![Pod Identity check: write, list, read and delete work inside the session prefix; listing the parent folder is denied](img/aws/stage5/stage5-s3-access.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 04:53 UTC. The bucket name is replaced with a placeholder.*

The job started at 04:50:19 and wrote its first checkpoint files at 04:51:15.
It finished a batch about every 3 to 4 seconds. Spark keeps the files of only
the last 100 batches, so the checkpoint stays small.

![The SparkApplication RUNNING on its third attempt after the restart tests, its driver and executor in us-east-1a, and the operator's two deployments](img/aws/stage5/stage5-spark-status.png)

*Rendered from real terminal output (PowerShell), captured December 16, 05:22 UTC.*

![The session's checkpoint prefix on S3: commits, offsets, sources, state and the metadata file; 469 objects, about 1.6 MB](img/aws/stage5/stage5-s3-checkpoint.png)

*Rendered from real terminal output (PowerShell), captured December 16, 05:27 UTC, with `TZ=UTC` so that `aws s3 ls` prints UTC times. The bucket name comes from Terraform and is not printed.*

### Test a: live statistics vs Citus

50 vehicles sent one ping per second for 300 s through the ALB (15,000 pings,
all accepted). For each full minute, the test read Spark's numbers for every
cell through the ALB from `/api/v1/stats/area`, as the dashboard does. It then
recomputed the same numbers from the pings stored in Citus, using Spark's rule:
each vehicle's latest ping in the cell and minute.

| Minute (UTC) | Pings | Cells | Same vehicle count | Same average speed | Largest speed difference |
|---|---|---|---|---|---|
| 04:55 | 3,000 | 175 | 175 | 175 | 0.000000 |
| 04:56 | 3,000 | 176 | 176 | 176 | 0.000000 |
| 04:57 | 3,000 | 173 | 173 | 173 | 0.000000 |
| 04:58 | 3,000 | 174 | 174 | 174 | 0.000000 |

All 698 statistics requests answered HTTP 200.

**Test d, HTTP 502s:** 0 failed pings, 0 statistics requests answered with 502,
and 0 502s in the ALB's own CloudWatch count. That count was checked again
14 minutes later, because CloudWatch can lag, and was still 0. For the whole
session, CloudWatch counted 63,836 requests through the ALB, with 0 5xx
responses from the ALB and 0 from the API. One clean session does not prove the
cause of Stage 4's single 502 in 6,000 requests, but it did not come back.

![Test a: four full minutes, every cell's vehicle count and average speed identical in Spark and Citus; 0 HTTP 502s](img/aws/stage5/stage5-test-a-live-stats.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 05:00 UTC.*

### Test b: driver restart

50 vehicles sent pings for 360 s. After 90 s the test deleted the Spark driver
pod, then checked every few seconds until a batch had been finished by a new
driver.

| Measure | Result |
|---|---|
| Operator | the state went RUNNING → PENDING_RERUN → RUNNING; execution attempt 2 → 3 |
| New driver pod created | 31 s after the deletion |
| First batch stored on S3 by the new driver | 76 s after the deletion |
| Batches | the old driver's last was 205, the new driver's first was 206. A fresh start would have begun again at 0 |
| Checkpoint metadata | still written at 04:51:15, so it is the same query, continued, not a new one |
| Spark vs Citus, the 5 full minutes around the restart (05:15 to 05:19) | 15,000 pings, 871 cells, 0 differences, 0 missing; nothing counted twice |

The new driver needed about 45 seconds after its pod was created to start Spark,
get an executor and read the checkpoint. Meanwhile pings waited in Kafka, and the
first batch caught them up.

![Test b: the driver is deleted, the operator starts attempt 3, the new driver continues at batch 206, and every minute still matches Citus](img/aws/stage5/stage5-test-b-driver-restart.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 05:21 UTC. While the state is PENDING_RERUN, the rows are shifted because that word is wider than its column; the script's column is now wider.*

This is the third run. The first stopped before it deleted anything (entry 35).
The second deleted the driver, and the restart worked: attempt 1 → 2, a new
driver pod 32 s later, and 5 minutes with 0 differences. But the test reported
the wrong moment as the restart, so its timing is not used here (entry 36).

### Test c: late data

While 20 vehicles kept the stream moving, the test sent two pings for one test
vehicle far from the others: one recorded 20 seconds earlier and one recorded
3 minutes earlier. Spark's watermark (`streaming/aggregation.py`,
`withWatermark("recorded_at", "1 minute")`) lets Spark ignore pings more than
1 minute older than the newest it has seen.

| Ping | Minute | In Citus | Spark (through the API) |
|---|---|---|---|
| 20 s old, 42 km/h | 05:23 | yes | 1 vehicle, 42.0 km/h: counted |
| 3 min old, 77 km/h | 05:20 | yes | no statistics (HTTP 404): dropped |

![Test c: the 20-second-old ping is counted, the 3-minute-old ping is dropped by Spark and kept by Citus](img/aws/stage5/stage5-test-c-late-data.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 05:27 UTC.*

### Teardown

| Item | Result |
|---|---|
| `remove.ps1` | as in Stage 4, plus the SparkApplication (and its pods), the Pod Identity check's leftovers, Redis and its volume claim; then it deleted the session's checkpoint objects on S3 (469 at the last count, at 05:27) and counted 0 left (1m42s) |
| Check before destroy | in AWS: 0 ALBs, 0 target groups, 0 volumes made for claims, 0 unattached volumes, 0 objects under `checkpoints/` |
| Destroy | 89 destroyed (05:32:22 to 05:44:38) |
| Leftover check (us-east-1) | 0 clusters, instances, volumes, load balancers, target groups, NAT gateways, Elastic IPs, EKS log groups, project VPCs and `geopulse` IAM roles; 0 checkpoint objects |
| Kept on purpose | ECR repositories; state bucket; data bucket (empty under `checkpoints/`); budgets |

![remove.ps1's final checks: nothing left in the cluster and 0 objects in the session's checkpoint](img/aws/stage5/stage5-remove.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 05:29 UTC. Only the final checks are shown; the lines above them are the "deleted" lines.*

![Before the destroy, checked in AWS directly: 0 ALBs, target groups, claim volumes, unattached volumes and checkpoint objects](img/aws/stage5/stage5-aws-leftovers-before-destroy.png)

*Rendered from real terminal output (PowerShell), captured December 16, 05:30 UTC.*

![terraform apply of the destroy plan: 89 destroyed](img/aws/stage5/stage5-destroy.png)

*Rendered from real terminal output, recorded December 16, 05:44 UTC. Only the last lines are shown.*

![After the destroy, every leftover check is empty and the checkpoint folder holds 0 objects](img/aws/stage5/stage5-leftovers-after-destroy.png)

*Rendered from real terminal output (PowerShell), captured December 16, 05:45 UTC. `aws s3 ls` ends with exit code 1 when a folder is empty; that is expected here.*

### Stage 5 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful) |
| Cluster time | 88 minutes |
| Estimated cost | about $1.20 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Build time (apply + deploy) | about 34 minutes, including the two stopped deploy runs (apply 20m27s; the successful deploy 2m18s) |
| Teardown time (remove + destroy) | about 17 minutes |
| Tests | 5 of 5 passed (Pod Identity, live statistics and 502s, driver restart, late data). Spark matched Citus in 14 of 14 minutes, across 2,437 cells (test a and both restart runs that deleted the driver); Citus stored 61,252 pings; 63,836 requests through the ALB with 0 HTTP 5xx |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 35 to 41.

## Stage 6: Data lake (Phase 7)

**Status:** done (December 16, 2026).

**Headline result:** the data lake ran on EKS for the first time anywhere (Phase 7
had never been deployed, not even on kind). The archiver copied every ping Kafka
received into an Iceberg table on S3: **18,000 of 18,000, 0 lost, 0 extra, 0
duplicates**, across a deleted driver. The nightly batch job, run over the lake,
matched Citus in **867 of 867 cell-minutes**. The live statistics matched the batch
everywhere except 3 cells, and each of those 3 differences is exactly the 2 late pings
the test sent there on purpose (the live job drops late pings, the batch counts them).
Airflow started the batch and the snapshot expiry through the Spark Operator, and
the run succeeded. No access keys exist anywhere: the jobs reach S3 and Glue through
Pod Identity, and the permission check proved on AWS that they are refused outside
this session's lake.

![Test c: live statistics vs the nightly batch vs Citus, per H3 cell and minute; the only differences are the 3 cells that received late pings](img/aws/stage6/stage6-test-c-live-vs-batch.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 21:14 to
21:25 UTC.*

**Scope:** local Phase 7, on EKS:

- **Iceberg tables in S3, cataloged in AWS Glue.** One Glue database,
  `geopulse_analytics`, created by Terraform. Its tables keep their files under
  `lake/session-<random id>/` in the data bucket. Iceberg 1.12.0 and the AWS SDK
  bundle are in the Spark image, pinned and checksummed like the Kafka jars.
- **The archiver:** a Spark streaming job that copies every Kafka message into the
  `raw_pings` table once a minute, with the original bytes and the Kafka topic,
  partition and offset. Its checkpoint is on S3, under its own session prefix.
- **The backfill job:** writes 10,000 generated historical pings (100 vehicles,
  7 days) with a MERGE on the Kafka coordinates, so running it again changes
  nothing.
- **The batch job:** recomputes per H3 cell and minute statistics from the lake
  (`cell_minute_stats`) and a daily report (`batch_reports`).
- **Snapshot expiry:** a maintenance job that expires old Iceberg snapshots and
  deletes the files only they used.
- **Airflow 3.1.3:** one pod with LocalExecutor and SQLite on a 2 GiB gp3 volume. Its
  nightly DAG runs the batch, then the expiry, as SparkApplications through the
  Spark Operator. On EKS the DAG runs only when started by hand (the cluster never
  lives until 02:00 UTC).
- **Pod Identity for the lake:** a role for the lake's service account. It may use
  the one Glue database and its tables, read, write and delete only under this
  session's lake prefix and the archiver's checkpoint prefix, and nothing else.
- **The lake is reset every session.** `remove.ps1` deletes the session's lake and
  checkpoint files and counts 0 left; `terraform destroy` deletes the Glue
  database. A 3-day lifecycle rule on `lake/session-` is the safety net.
- **4 core nodes** instead of 3, for the Spark jobs and Airflow next to Stage 5's
  workload (on-demand vCPU quota 20; 4 × m5.xlarge use 16).
- **Scripts:** `deploy.ps1` runs the permission check before anything else of the
  lake is deployed and stops if it fails; `lake-tests.ps1` has the tests below.

It also closes seven items from the readiness review:

| Item | What was wrong | Now |
|---|---|---|
| Must-fix 4 | `lake_session.py` always set a MinIO endpoint, path-style access and static keys | The catalog is chosen by `LAKE_CATALOG`: `glue` on EKS (no endpoint, no keys), `hadoop` with a MinIO endpoint on kind. The check on AWS printed "Access keys in the environment: none" |
| Must-fix 5 | Iceberg's file-based (Hadoop) catalog on S3, which needs an atomic rename that S3 does not have | The AWS Glue Data Catalog, with Iceberg's S3 file client. Commits go through Glue |
| Must-fix 6 | Static MinIO credentials in the job manifests | Pod Identity, limited to the session's lake and checkpoint prefixes and one Glue database. 5 refusals were checked on AWS |
| Must-fix 7 | The bucket name `geopulse` was written into the manifests | The bucket and prefixes come from Terraform outputs, filled in by `deploy.ps1`, which stops if any placeholder is left |
| Must-fix 12 | Airflow used the SequentialExecutor, which Airflow 3 no longer has | LocalExecutor, with a parallelism of 2 because SQLite allows one writer at a time |
| Should-fix 7 | The archiver had no trigger (a commit, and new small files, as fast as it could), and nothing expired old snapshots | A 1-minute trigger, and a maintenance job that expires snapshots; the nightly DAG runs it after the batch |
| Should-fix 9 | The DAG read a SparkApplication file baked into the Airflow image | The job templates are a ConfigMap rendered by `deploy.ps1`, so the image only has the DAG; one replica with the Recreate strategy, so two schedulers never share the SQLite file |

Load testing is not part of this stage.

**How to run it:** [infra/terraform/aws/README.md](../infra/terraform/aws/README.md)
(bootstrap apply for the lifecycle rule, then apply, `deploy.ps1`, the lake tests in
section 12, and `remove.ps1` before destroy).

### Session (December 16, 2026)

| Step | Result |
|---|---|
| Preflight | AWS sign-in OK; IP matches the allow-list; no leftovers from earlier sessions (clusters, instances, NAT gateways, load balancers, volumes, Elastic IPs, Glue databases) |
| Images | built and pushed before the apply: `geopulse-spark:ffe82041f0b2` (now with Iceberg, about 1.25 GB compressed) and `geopulse-airflow:ffe82041f0b2` (about 0.62 GB); the API image `6b7ca4a7d67c` was reused. After a fix (entry 42), `geopulse-spark:a15e0bea8e47` was pushed at 20:37 |
| Bootstrap | 1 changed: the data bucket's lifecycle rules (`checkpoints/` and `lake/session-` after 3 days, incomplete uploads after 1 day), checked after the apply |
| Plan | 101 to add (Stage 5's 89, plus the Glue database, the lake's role with its policy, attachment, Pod Identity association, service account and role binding, the `airflow` namespace, its Secret and three generated values) |
| Apply | 19:48:11 to 20:09:15 (21m04s), 101 added, 0 errors; 4 nodes Ready in us-east-1a |
| `deploy.ps1` | first run 20:10:14 to 20:19:02 (8m48s), permission check passed. After the image fix, the second run stopped on a bug in our script (entry 43); the third, 20:39:28 to 20:43:10 (3m42s), succeeded |
| Tests | 20:19 to 21:36: permissions, archive (a), backfill (b), live vs batch (c), snapshot expiry (e), Airflow (d); all passed. Before passing, b failed once on the image bug (entry 42), c three times and d once on a test-script bug (entry 44). b and e were run again at 21:38 and 21:42 for cleaner images; both passed |
| `remove.ps1` | 21:45:12 to 21:47:22 (2m10s), including the lake and both checkpoints on S3 |
| Destroy plan | 101 to destroy |
| Destroy | 21:49:41 to 22:01:33 (11m52s), 101 destroyed, 0 errors |
| Time the cluster existed | 133 minutes (19:48 to 22:01) |
| Estimated cost | about $2.30 (about $1.00 to $1.05/h: Stage 5's cluster plus a fourth node; S3 and Glue requests for one session cost well under a cent) |

### Lake permissions

`deploy.ps1` runs this check in a pod with the lake's own image and service account
before the archiver starts. It ran there (20:19 UTC) and again as a recorded test.
The "refused" half could not be shown before the session: the local emulator
(moto) does not evaluate IAM conditions on S3 prefixes or Glue resources.

| Check (as the lake's service account) | Result |
|---|---|
| Credentials | from Pod Identity; no access keys in the pod |
| Read this session's Glue database | allowed |
| Create an Iceberg table there, write 1 row, read it back, drop it with its files | allowed; 5 files written, 0 left after the drop |
| Write, list and delete in the archiver's checkpoint prefix | allowed |
| List the tables of another Glue database (`default`) | **refused** |
| Create a Glue database | **refused** |
| List `lake/` (above this session's prefix) | **refused** |
| Write under `lake/` outside this session | **refused** |
| List the live-statistics job's checkpoints | **refused** |

![Lake permission check: allowed inside this session's lake, refused everywhere else](img/aws/stage6/stage6-permissions.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 20:19 UTC.
The bucket name is replaced with a placeholder. The line break inside "5 files -> 0"
is in the real output.*

### Test a: archive

50 vehicles sent one ping per second for 360 s through the ALB. After about 2
minutes the test deleted the archiver's driver pod, as if its node had failed.
It then looked up every ping in Citus (by vehicle and sequence number) in the lake,
and checked that no Kafka message (partition and offset) was stored twice.

| Measure | Result |
|---|---|
| Pings sent, accepted, in Citus | 18,000, 18,000, 18,000 |
| In the lake | 18,000 |
| Lost, extra, duplicates | 0, 0, 0 |
| New driver running | 37 s after the deletion |
| Archiver commits (Iceberg snapshots) | epochs 0 to 2 by the old driver, 3 to 7 by the new one; the same streaming query; 0 epochs committed twice |

![Test a: 18,000 pings in Citus and in the lake, 0 lost, 0 extra, 0 duplicates, across a driver restart](img/aws/stage6/stage6-test-a-archive.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 20:20 to
20:29 UTC. The streaming query's ID is replaced with a placeholder.*

### Test b: backfill

The backfill job ran twice with the same run ID. Both runs ended with 10,000 rows,
10,000 distinct offsets, 100 vehicles, December 9 to 15. The second run replaced the
first run's rows instead of adding to them. Each run took about 80 s.

![Test b: 10,000 rows after the first run and still 10,000 after the second](img/aws/stage6/stage6-test-b-backfill.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 21:38 UTC.
This is the second passing run. The first, at 20:43, also ended with 10,000 rows
after each run, but its snapshot list printed "System.Object[]" instead of the
values, a display bug in the test script that is now fixed.*

### Test c: live vs batch vs Citus

50 vehicles sent pings for 360 s. About 3 minutes in, the test sent 2 late pings into
each of the 3 busiest cells of minute 21:15, recorded 138 s before they were sent.
The live job's watermark is 1 minute, so it drops them. Citus and the lake keep
them. After the archiver had committed every ping, the batch job ran over the lake.
For every cell and minute from 21:15 to 21:19 the test then compared three sources:
Citus (every ping), the batch job, and the live statistics in Redis.

| Minute (UTC) | Cells | Pings | Batch = Citus | Live = batch | Late pings |
|---|---|---|---|---|---|
| 21:15 | 176 | 3,006 | 176 | 173 | 6 |
| 21:16 | 172 | 3,000 | 172 | 172 | 0 |
| 21:17 | 175 | 3,001 | 175 | 175 | 0 |
| 21:18 | 171 | 3,000 | 171 | 171 | 0 |
| 21:19 | 173 | 3,000 | 173 | 173 | 0 |

- **Batch vs Citus:** 0 of 867 cell-minutes differ.
- **Live vs batch, on-time pings only:** 0 differ.
- **Live vs batch, every ping:** 3 differ, the 3 cells with the late pings. In each,
  the batch has 2 more vehicles than the live job (for example 25 vehicles at
  41.0 km/h vs 23 at 36.0), and the batch's on-time-only numbers equal the live ones.
- Pings too close to the watermark to classify: 0.

The batch job took 103 s. The image is at the top of this section.

### Test e: snapshot expiry

Every archiver commit and every backfill run adds an Iceberg snapshot. The
maintenance job expires snapshots older than a cut-off, keeping at least the newest
5, and deletes the files no remaining snapshot uses.

| Run | `raw_pings` snapshots | Rows before and after |
|---|---|---|
| First, 21:25 to 21:28 | 39 → 5 | 100,007 (10,000 backfill + 90,007 from Kafka), unchanged |
| Second, 21:42 to 21:45 (image) | 7 → 5; 2 old files deleted | 100,007, unchanged |

Each run took 91 s. In the second run the other two tables had 3 snapshots each,
fewer than the 5 kept, so nothing was expired there.

![Test e, second run: raw_pings snapshots 7 → 5, rows unchanged at 100,007](img/aws/stage6/stage6-test-e-expiry.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 21:42 UTC.
The first run's image is not used: it missed the `raw_pings` line because the test
read only the last 400 lines of the job's log (now the whole log).*

### Test d: Airflow

The test started the nightly DAG by hand with a 1-day batch for December 16 and an
expiry of snapshots older than a day, then followed it.

| Measure | Result |
|---|---|
| DAG run | started 21:32:55, success after 202 s |
| `run_spark_batch` (SparkApplication) | 21:32:56 to 21:34:38, success |
| `expire_snapshots` (SparkApplication) | 21:34:38 to 21:36:03, success |

![Test d: the DAG run triggered by hand, both SparkApplications running in turn, success in 202 s](img/aws/stage6/stage6-test-d-airflow.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 21:32 UTC.*

![Airflow's page for the same run: both tasks succeeded, times in UTC](img/aws/stage6/stage6-airflow-dag-run.png)

*Headless browser capture through `kubectl port-forward` on 127.0.0.1, signed in as
a read-only user, December 16, 21:36 UTC. The grid on the left shows two runs: the
earlier one, at 21:29, was started by hand while finding the test-script bug
(entry 44), and also succeeded.*

### Teardown

| Item | Result |
|---|---|
| `remove.ps1` | as in Stage 5, plus Airflow and its volume claim, both lake SparkApplications and the lake-query pod; then it deleted the session's lake and checkpoint files on S3 and counted 0 left (2m10s). The Glue database still had its 3 tables, deleted with it by the destroy |
| Check before destroy | in AWS: 0 load balancers, 0 unattached volumes; the 4 volumes in use were the nodes' own disks (checked but not captured as an image) |
| Destroy | 101 destroyed (21:49:41 to 22:01:33) |
| Leftover check (us-east-1) | 0 clusters, instances, volumes, load balancers, target groups, NAT gateways, Elastic IPs, EKS log groups, project VPCs, `geopulse` IAM roles and `geopulse` Glue databases; 0 objects under `checkpoints/` and `lake/` |
| Kept on purpose | ECR repositories; state bucket; data bucket (empty under `checkpoints/` and `lake/`); budgets |

![remove.ps1's final checks: nothing left in the cluster, 0 objects in the lake and both checkpoints](img/aws/stage6/stage6-remove.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 21:47 UTC.
Only the final checks are shown; the lines above them are the "deleted" lines.*

![terraform apply of the destroy plan: 101 destroyed](img/aws/stage6/stage6-destroy.png)

*Rendered from real terminal output, recorded December 16, 22:01 UTC. Only the last
lines are shown.*

![After the destroy, every leftover check is empty, no Glue database is left and the lake holds 0 objects](img/aws/stage6/stage6-leftovers-after-destroy.png)

*Rendered from real terminal output (PowerShell), captured December 16, 22:01 UTC.*

### Stage 6 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful) |
| Cluster time | 133 minutes |
| Estimated cost | about $2.30 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Build time (apply + deploy) | about 34 minutes for the apply and the first deploy (21m04s and 8m48s); a fix and two more deploy runs came later |
| Teardown time (remove + destroy) | about 16 minutes |
| Tests | 6 of 6 passed (permissions, archive, backfill, live vs batch, snapshot expiry, Airflow). The lake matched Citus ping for ping (18,000 of 18,000) and cell for cell (867 of 867); the live statistics differed only where late pings were sent on purpose |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 42 to 50.

## Stage 7: Load testing

**Status:** done (December 16 to 17, 2026).

**Headline result:** with the Stage 6 system (2 API pods, 6 writers at most), GeoPulse
on EKS took **750 pings per second** with 0 errors (k6 p95 59 ms). At 1,000 per second
**the API broke first**: each of its 2 pods is one Python process, both ran out of
CPU (about 0.9 core each), the health check restarted them, and 23.7 % of the pings
failed. The follow-up changed only that part, **4 API pods instead of 2**: 1,000 pings
per second were then all accepted (0 errors, p95 52 ms), and the **writers became the
limit**, storing about **980 per second**, just under what came in. Every ping the
API accepted was stored exactly once: 135,001 of 135,001 at 750 per second and
180,001 of 180,001 at 1,000 per second. One ping per vehicle per second makes that
about 750 and about 980 vehicles, **about 10 % of the 10,000-vehicle target**.

![Ladder and follow-up results: 250, 500 and 750 pings/s pass; 1,000/s stops with 2 API pods (23.74 % errors) and, with 4 API pods, stops only on the backlog (983 stored/s)](img/aws/stage7/stage7-ladder-table.png)

*Rendered from real terminal output (PowerShell), recorded December 17, 00:17 UTC. Only
the results table and the verdict line are shown, as the note says. "API PODS" is "-"
for the four ladder steps because that column was added for the follow-up; those
steps ran with the usual 2 API pods (the follow-up output says "4 API pods instead
of 2").*

**Scope:** the Stage 6 system without Airflow, under load:

- **What ran:** Citus, 3 Kafka brokers, 2 API pods, the writer (1 to 6 pods by
  KEDA), Redis, the Spark live-statistics job and the lake archiver, monitoring.
  Airflow was left out with `deploy.ps1 -SkipAirflow`: it starts nightly jobs and is
  not in the path of a ping. The archiver stayed, because it reads every ping from
  Kafka too.
- **Where k6 ran:** as a Kubernetes Job on its own node, a c6i.xlarge Spot instance
  (4 vCPU, 8 GiB) in the `loadgen` node group. The node has a taint and a label, so
  nothing else is placed on it, and the group is scaled to 1 for the test and back to
  0 after. k6 sent to the API's Service inside the cluster, not through the ALB, so the
  result measures GeoPulse, not my laptop's upload or the ALB.
- **The ladder:** 250, 500, 750, 1,000, 1,500, 2,000 and 3,000 pings per second, 3
  minutes each, one ping per vehicle per second (so vehicles = rate). Climbing stops at
  the first step where:
  - more than 1 % of pings fail, time out after 5 s, or cannot be sent (k6 "dropped"
    them); or
  - k6's p95 is above 250 ms; or
  - the Kafka backlog is still growing at the end: at least 2,000 waiting, and 1,000
    more than 60 s earlier.
  Each step is stopped by a time limit too, and the whole ladder after 60 minutes.
- **The follow-up:** a second ladder from the failing rate up, with one change. The
  plan was writer batching (one database insert per batch of up to 500 pings); the
  evidence showed that the API, not the writers, failed first, so I chose more API
  pods instead (entry 54).
- **Zero loss:** every ping has a fixed vehicle ID and sequence number, and every
  failed request is logged by k6. After the writers catch up, every ping k6 sent is
  looked up in Citus: 0 lost, 0 unexpected, 0 duplicates.
- **Scripts:** `load-tests.ps1` (Loadgen, Ladder, FollowUp, ZeroLoss) and
  `load_check.py` (the stop rules, the table and the zero-loss check, with unit
  tests). Grafana has a new panel, CPU used per component.

It also closes two items from the readiness review:

| Item | What was wrong | Now |
|---|---|---|
| Should-fix 10 | The load generator ran on the same laptop as the system it measured | k6 runs on its own Spot node, inside the cluster, sending to the API's Service. It used at most 0.33 core (11 % of its node) at 1,000 pings per second |
| Disks (anticipated item) | Were 20 GiB Kafka and Citus volumes and the topic's size limit enough for a load test? | About 590,000 pings were accepted in the session. At an estimated 350 bytes per Kafka record that is about 0.2 GB per broker (each broker keeps a copy) on 20 GiB, and about 35 MB per partition against a 1.5 GiB limit, so nothing was deleted before the writers read it. These are estimates; the disks were not measured |

**How to run it:** [infra/terraform/aws/README.md](../infra/terraform/aws/README.md),
"Load test (Stage 7)": apply, `deploy.ps1 -SkipAirflow`, `load-tests.ps1` with
Loadgen 1, Ladder, FollowUp, ZeroLoss and Loadgen 0, then `remove.ps1` before destroy.

### Session (December 16 to 17, 2026)

| Step | Result |
|---|---|
| Preflight | AWS sign-in OK; IP matches the allow-list; quotas 20 on-demand and 32 Spot vCPUs; no instances or clusters running; Docker running |
| Images | built and pushed before the apply: `geopulse-api:a9f982261f7a` (the writer's batch mode) and `geopulse-spark:a9f982261f7a` (its image copies the same `app` folder, so its tag moved too) |
| Plan | 101 to add, as in Stage 6 (no Terraform change) |
| Apply | 23:09:05 to 23:26:49 (17m44s), 101 added, 0 errors; 4 nodes Ready in us-east-1a |
| Load generator up | 23:27:10 to 23:27:59: one c6i.xlarge, Spot, 4 vCPU, with its taint |
| `deploy.ps1 -SkipAirflow` | finished 23:33:43 (about 6 minutes); every pod Running, 0 restarts; only system agents on the Spot node |
| First ladder | 23:36: stopped in its checks before sending anything, because the script could not reach Prometheus (entry 51). I approved the fix, the session's one |
| Ladder | 23:43:31 to 23:58:21: 250, 500 and 750 per second passed; 1,000 stopped |
| Follow-up, 4 API pods | 00:13:31 to 00:17:28: 1,000 per second, 0 errors; stopped narrowly on the backlog |
| Zero-loss check | 00:17:46 to 00:17:51: both steps passed |
| Load generator down | 00:21:09 to 00:23:03 |
| `remove.ps1` | 00:23:13 to 00:25:10 (1m57s), now including the k6 Job and a check for load generator nodes |
| Destroy plan | 101 to destroy |
| Destroy | 00:27:15 to 00:39:51 (12m36s), 101 destroyed, 0 errors |
| Time the cluster existed | 91 minutes (23:09 to 00:40); the Spot node about 55 |
| Estimated cost | about $1.65 (about $1.05/h for the cluster, plus an estimated $0.05 to $0.10/h for the Spot node) |

![Load generator: the Spot node group scaled from 0 to 1, Ready in 49 s](img/aws/stage7/stage7-loadgen-up.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 23:27 UTC.*

### Rate ladder

| Rate (pings/s) | Sent/s | Accepted | Errors | k6 p50 / p95 / p99 (ms) | Backlog at end | Writers | Stored/s | API CPU (cores) | Result |
|---|---|---|---|---|---|---|---|---|---|
| 250 | 250 | 45,001 | 0 % | 3.2 / 6.5 / 14.4 | 4 | 2 | 250 | 0.48 | pass |
| 500 | 500 | 90,001 | 0 % | 4 / 10.9 / 46.5 | 3,740 | 4 | 493 | 0.98 | pass |
| 750 | 750 | 135,001 | 0 % | 8.7 / 58.8 / 96 | 23 | 6 | 800 | 1.58 | pass |
| 1,000 | 897 | 137,265 | 23.74 % | 789.8 / 4,999.9 / 5,000.6 | 11,103 | 6 | 711 | 1.78 | **stop** |

- "Stored/s" is the writers' rate over the last 2 minutes of each step. At 750 it is
  above the sending rate because the writers were still working off the backlog from
  the step's start, while KEDA added writers.
- At 500 the backlog ended at 3,740, but it had grown only 390 in the last minute
  (from 3,350), under the rule's 1,000, so the step passed: 4 writers kept up, with
  a delay.
- At 1,000, k6 could not even send 15,649 pings: all its virtual users were waiting
  on requests that took up to the 5 s timeout. Those count as errors.
- k6 itself used 0.10 to 0.33 core; its node never went above 11 % CPU.

![The ladder as it ran: backlog and writers every 15 to 18 s, then each step's numbers, CPU per component and per node](img/aws/stage7/stage7-ladder-run.png)

*Rendered from real terminal output (PowerShell), recorded December 16, 23:43 to
23:58 UTC.*

### Where it broke: the API

At 1,000 pings per second both API pods were at their limit. Each runs one Python
process, which can use about one CPU core, and both used about 0.9. Requests queued
inside them: the API's own median response time went from 8 ms at 750 per second to
1,287 ms. The health check (`/livez`, 3 s timeout, 3 tries) then failed, and Kubernetes
restarted both containers during the step, 3 and 4 times (the last at 23:57:00 and
23:57:40), each time cutting the requests in flight. The writers were not the limit: they used about 0.1 to 0.27 core each.

![CPU per API and writer pod at the end of three steps: API pods near 0.9 core at 1,000/s with 2 pods, about 0.6 with 4; writers about 0.2 each](img/aws/stage7/stage7-bottleneck-cpu.png)

*Rendered from real terminal output (PowerShell), recorded December 17, 00:21 UTC: the
same Prometheus queries the test script uses, read after the run for the last 2
minutes of each step.*

The backlog grew at the end of the 1,000 step for a different reason. The writers had
kept the backlog low (under 400) since about 23:53. Once KEDA's 5-minute scale-down
window had passed its last high reading, the autoscaler scaled them down from 6 to 4
to 2 (23:56:56 and 23:57:11). Pings piled up, and it scaled back to 6
at 23:57:26. Each change makes Kafka hand the partitions out again, which pauses the
writers for a moment (entry 53).

![Kubernetes events: the two API containers restarted by the liveness probe, and the writer autoscaler's changes during the ladder](img/aws/stage7/stage7-bottleneck-events.png)

*Rendered from real terminal output (PowerShell), captured December 17, 00:18 UTC.
Kubernetes merges repeated identical events and shows only the last time: each API
pod's 3 or 4 restarts appear as its last one, and the scale-ups to 6 at 23:51 and 23:57
only as the last, at 00:14:13.*

### Follow-up: 4 API pods

The follow-up ran the ladder again from 1,000 per second with 4 API pods instead of 2,
everything else unchanged, and put the API back to 2 pods afterwards.

| Measure | 2 API pods | 4 API pods |
|---|---|---|
| Sent, accepted | 897/s; 137,265 | 1,000/s; 180,001 |
| Errors | 23.74 % | 0 % |
| k6 p50 / p95 / p99 (ms) | 789.8 / 4,999.9 / 5,000.6 | 7.6 / 52 / 101.3 |
| API's own p95 | 2,462.7 ms | 45.5 ms |
| CPU per API pod | 0.88 and 0.90 | 0.52 to 0.66 |
| API restarts | 3 and 4 | 0 |
| Stored by the writers | 711/s | 983/s |
| Backlog | 11,103 at the end | 19,498 at the end, +1,029 in the last minute |
| Result | stop (errors, p95, backlog) | stop (backlog only) |

The API took the full 1,000 per second. The step still stopped, just over the line:
the backlog grew by 1,029 in its last minute, against a limit of 1,000. Most of the
19,498 had built up in the first 30 s, while KEDA brought the writers from 1 back up to
6 (they had scaled down between the runs). After that, the 6 writers stored 983 per
second against 1,000 coming in. **So the API was the first limit and the writers are
the next, at about 980 pings per second.** Six is their maximum, one per partition of
the `pings` topic, and each used only about 0.2 core: a writer waits for one database
insert and one Kafka commit per ping, so it is limited by round trips, not by CPU.
Writer batching (built and tested offline, and in the deployed image) targets exactly
that, but it was not run on EKS.

![Follow-up ladder with 4 API pods: 1,000 pings/s accepted with 0 errors, the backlog grows slowly with 6 writers storing 983/s](img/aws/stage7/stage7-followup-run.png)

*Rendered from real terminal output (PowerShell), recorded December 17, 00:13 to
00:17 UTC.*

### Zero loss

The check ran for the highest passing ladder step (750 per second) and the follow-up
step (1,000 per second with 4 API pods; no follow-up step passed, so its first step).
It waited until the writers had stored everything, then looked up every ping k6 sent.

| Step | Sent | Accepted | In Citus | Lost | Unexpected | Duplicates |
|---|---|---|---|---|---|---|
| Ladder, 750/s | 135,001 | 135,001 | 135,001 | 0 | 0 | 0 |
| Follow-up, 1,000/s | 180,001 | 180,001 | 180,001 | 0 | 0 | 0 |

![Zero loss: 135,001 and 180,001 pings sent, accepted and in Citus, 0 lost, 0 unexpected, 0 duplicates](img/aws/stage7/stage7-zeroloss.png)

*Rendered from real terminal output (PowerShell), recorded December 17, 00:17 UTC.*

### Grafana

![Grafana over the whole test: pings per second climbing 250, 500, 750, the API falling behind at 1,000, then a steady 1,000/s with 4 API pods; API latency up to about 5 s at 23:57; writers scaled down mid-step](img/aws/stage7/stage7-grafana-ladder.png)

*Headless browser capture through `kubectl port-forward` on 127.0.0.1, December 17,
00:20 UTC, for a time range that had already ended (23:42:30 to 00:20:00). API
latency has no line between the runs, when no pings were sent. The node legends are
private addresses inside the VPC: four core nodes and two for the load generator,
10.40.23.225 until about 00:05 and 10.40.9.153 after, so the Spot node was replaced
between the ladder and the follow-up (entry 56). In "CPU used per component", the API
(green) is the highest line during the follow-up.*

### Capacity

- **Nodes:** 4 × m5.xlarge (16 of the 20 on-demand vCPUs) plus the c6i.xlarge Spot
  node (4 of the 32 Spot vCPUs). At the busiest step the core nodes were at 47 to 74 %
  CPU and 12 to 37 % memory, so they had room for the 2 extra API pods.
- **CPU by part at 1,000/s with 4 API pods:** API 2.35 cores, Kafka 2.04, writers
  1.34, Citus 1.14, Spark 0.91, k6 0.32.

### Teardown

| Item | Result |
|---|---|
| Load generator | scaled back to 0 before anything was removed: no node left at 00:23:03 |
| `remove.ps1` | as in Stage 6, plus the k6 Job and its script, and a check that no load generator node is left; Airflow was not deployed (1m57s) |
| Check before destroy | in AWS: 0 load balancers, 0 target groups, 0 volumes from volume claims, 0 unattached volumes, 0 Spot instances; 4 instances (the core nodes). Captured this time |
| Destroy | 101 destroyed (00:27:15 to 00:39:51) |
| Leftover check (us-east-1) | 0 clusters, instances, volumes, load balancers, target groups, NAT gateways, Elastic IPs, EKS log groups, project VPCs, `geopulse` IAM roles and `geopulse` Glue databases; 0 objects under `checkpoints/` and `lake/` |
| Kept on purpose | ECR repositories; state bucket; data bucket; budgets |

![Load generator scaled back to 0 before teardown](img/aws/stage7/stage7-loadgen-down.png)

*Rendered from real terminal output (PowerShell), recorded December 17, 00:23 UTC.*

![remove.ps1's final checks: no k6 Job, no load generator node, nothing left in the cluster, 0 objects on S3](img/aws/stage7/stage7-remove-checks.png)

*Rendered from real terminal output (PowerShell), recorded December 17, 00:25 UTC. Only
the final checks are shown, as the note says.*

![AWS checked directly before the destroy: 0 load balancers, target groups, claim volumes, unattached volumes and Spot instances; 4 core nodes still running](img/aws/stage7/stage7-aws-before-destroy.png)

*Rendered from real terminal output, recorded December 17, 00:26 UTC.*

![terraform apply of the destroy plan: 101 destroyed](img/aws/stage7/stage7-destroy.png)

*Rendered from real terminal output, recorded December 17, 00:39 UTC. Only the final
summary line is shown.*

![After the destroy, every leftover check is empty](img/aws/stage7/stage7-leftovers.png)

*Rendered from real terminal output, recorded December 17, 00:40 UTC.*

### Stage 7 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful, with one approved in-session fix) |
| Cluster time | 91 minutes |
| Estimated cost | about $1.65 (list prices; billed per day in [Billed cost](#billed-cost)) |
| Build time (apply + deploy) | about 24 minutes |
| Teardown time (load generator down, remove, destroy) | about 17 minutes |
| Load results | 750 pings/s with 2 API pods; about 980 pings/s sustained with 4 API pods, the writers then the limit; about 10 % of the 10,000-vehicle target |
| Zero loss | 2 of 2 steps: 315,002 accepted pings, all in Citus once |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 51 to 56.

## Billed cost

The costs in each stage are estimates from list prices. Cost Explorer gives the
billed usage per day, about a day later. It was queried on December 16 at about
18:50 UTC for December 14 and 15, on December 18 at about 02:30 UTC for December 16,
and on December 20 for December 17 and 18, each time for days that were complete. AWS
still marked all five days as estimated. Usage is shown before credits; the credits row is what the account's
credits covered.

| Service | December 14 | December 15 | December 16 | December 17 | December 18 |
|---|---|---|---|---|---|
| EC2 instances (EC2-Compute) | none | $0.5351 | $3.1358 | $0.5381 | $0.2517 |
| EC2-Other (NAT gateway, EBS volumes, public IPv4) | $0.1350 | $0.2935 | $0.6730 | $0.0541 | $0.0111 |
| EKS (control plane) | $0.2155 | $0.2749 | $0.4862 | $0.0619 | none |
| Load balancers (ELB) | none | $0.0450 | $0.1138 | none | none |
| VPC | $0.0121 | $0.0196 | $0.0591 | $0.0087 | $0.0052 |
| S3 | $0.0001 | $0.0005 | $0.1355 | $0.0050 | $0.1074 |
| Athena | none | none | none | none | $0.0243 |
| Cost Explorer (the billing queries themselves) | none | none | $0.0200 | none | $0.0200 |
| ECR | none | $0.0001 | $0.0036 | $0.0091 | $0.0091 |
| Payment Cryptography | none | $0.0002 | $0.0004 | $0.0002 | none |
| **Usage before credits** | **$0.3627** | **$1.1691** | **$4.6274** | **$0.6771** | **$0.4289** |
| Credits | −$0.3627 | −$1.1691 | −$4.6274 | −$0.6771 | −$0.4289 |
| **Billed** | **$0.00** | **$0.00** | **$0.00** | **$0.00** | **$0.00** |

- **December 14** was the first, failed Stage 1 apply (from 21:34; no node ever
  ran, so there are no EC2 instance charges).
- **December 15** was the rest of that session, until its destroy at 01:20, then
  the successful Stage 1 session, Stage 2 and Stage 3.
- Together, those sessions were estimated at about $1.90 (Stage 1 about $0.75,
  Stage 2 about $0.40, Stage 3 about $0.75). Cost Explorer shows $1.53 of usage for
  the two days, so the estimates were on the high side.
- **December 16** was Stages 4, 5 and 6, and the first 51 minutes of Stage 7 (from
  23:09). Stages 4 to 6 were estimated at about $4.55 (about $1.05, $1.20 and $2.30),
  and Stage 7 at about $1.65 for its 91 minutes, so roughly $5.50 for the day.
  Cost Explorer shows $4.63, so the estimates were again on the high side. The
  $0.02 for Cost Explorer is the two queries made that day for December 14 and 15.
- **December 17** was the last 40 minutes of Stage 7 (to 00:40), then
  [upgrade 1](upgrade-results.md#sessions)'s first session and the start of its second.
  Cost Explorer shows $0.68, the same as the partial $0.67 seen on December 18, so that
  figure was already nearly complete.
- **December 18** was the end of upgrade 1's second session (no machine ran) and its
  third session. EC2 was $0.25, as estimated, but S3 ($0.11) and Athena ($0.02) added
  more than the "cents" the estimate assumed, so the day came to $0.43. The $0.02 for
  Cost Explorer is the two queries made that day for December 16 to 18.
- **All five days** (December 14 to 18: the seven stages and the three upgrade 1
  sessions) came to $7.27 of usage, against about $8.45 estimated (about $8.10 for the
  stages and about $0.35 for upgrade 1), all of it covered by credits.
- **After December 18** nothing runs. On December 20 the container images were
  deleted: the kept ECR repositories are empty, and nothing in the account is billed by
  the hour or by storage beyond fractions of a cent.

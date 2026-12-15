# GeoPulse on AWS: results

This page records what has actually been deployed and measured on AWS. Results come
from real sessions; times are UTC. Costs are estimates from on-demand list prices,
not billed amounts, unless a row says otherwise.

**What runs where:**

- Amazon EKS, Kubernetes 1.36, in us-east-1.
- The VPC has subnets in two Availability Zones (EKS requires two), but all
  nodes and EBS volumes are in one zone, us-east-1a, to keep costs down.
- The cluster is created at the start of each working session and destroyed at
  the end. Only a small bootstrap stack stays: an S3 bucket for Terraform state
  and two monthly budget alerts.
- Infrastructure is Terraform in [infra/terraform/aws/](../infra/terraform/aws/).
  Its [README](../infra/terraform/aws/README.md) is the step-by-step runbook.

Account IDs, IP addresses and resource IDs are replaced with placeholders such as
`<account-id>`.

**About the images:** none are hand-taken screenshots. Each one is either
rendered from real terminal output or a headless browser capture, made by
[tools/docs-capture/](../tools/docs-capture/) after private values were replaced.
The caption says which, and the image header shows when. Where only part of an
output is shown, the image says so in an amber note.

Problems hit along the way, and how they were handled, are in
[aws-lessons-learned.md](aws-lessons-learned.md).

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

*Rendered from real terminal output (Git Bash), recorded 02:20 UTC.*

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

*Rendered from real terminal output (Git Bash), recorded 02:21 UTC. The "not found" error is the expected result.*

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

*Rendered from real terminal output (Git Bash), recorded 02:38 UTC. The command first prints the saved destroy log (identity, start and end time, result). An empty section means nothing was found.*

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
| Estimated cost of both sessions | about $0.75 (list prices; actual bill not yet checked) |
| Successful build time | 15m13s |
| Successful teardown time | 11m38s |
| Resources left running after teardown | none, apart from the bootstrap stack |

The billed cost per day comes from Cost Explorer once AWS has published the data
(about a day later). It will be added here, with the Stage 2 session.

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

*Rendered from real terminal output (PowerShell), captured December 15, 12:40 UTC.*

### Stage 2 totals

| Item | Value |
|---|---|
| Sessions | 1 (successful) |
| Cluster time | 42 minutes |
| Estimated cost | about $0.40 (list prices; actual bill not yet checked) |
| Build time (apply + deploy + ALB ready) | about 19 minutes |
| Teardown time (remove + destroy) | about 13 minutes |

Problems found in this stage and their fixes are in
[aws-lessons-learned.md](aws-lessons-learned.md), entries 15 to 22.

## Stage 3: Kafka

Not started.

## Stage 4: Scaling and observability

Not started.

## Stage 5: Streaming

Not started.

## Stage 6: Data lake (Phase 7)

Not started. Phase 7 is currently out of scope.

## Stage 7: Load testing

Not started.

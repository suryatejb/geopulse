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

[screenshot: terraform apply summary "Apply complete! Resources: 72 added"]

[screenshot: kubectl get nodes -L topology.kubernetes.io/zone,geopulse.io/pool]

[screenshot: kubectl get storageclass and kubectl get pods -n kube-system]

**gp3 disk test** (1 GiB PVC plus a busybox pod that writes and reads a file):

| Step | Result |
|---|---|
| PVC | `Bound`, 1Gi, StorageClass gp3 |
| Pod output | `ok` |
| EBS volume | gp3, 1 GiB, us-east-1a, encrypted, in-use, tagged `project=geopulse` |
| After deleting pod and PVC | 0 PVs; AWS returned `InvalidVolume.NotFound` for the volume (it was deleted) |

[screenshot: PVC Bound and pod log "ok"]

[screenshot: EC2 console, the gp3 volume with type, size, zone, encryption and tags]

**Teardown:**

| Item | Result |
|---|---|
| Kubernetes checks before destroy | no PVCs, no PVs, no LoadBalancer Services, no Ingresses |
| Destroy plan | 72 to destroy |
| Destroy | 02:26:38 to 02:38:16 (11m38s), 72 destroyed, 0 errors |
| Terraform state after destroy | empty |
| Time resources existed | about 33 minutes (02:05 to 02:38) |
| Estimated cost | about $0.19 (about $0.35/h with 1 core node) |

[screenshot: terraform destroy summary "Destroy complete" / "72 destroyed"]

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

A later sweep of all 17 enabled regions found no EC2 instances, volumes,
snapshots, elastic IPs, NAT gateways, interface endpoints, load balancers, EKS
clusters, RDS instances or ECR repositories. In us-east-1 there were no
customer-managed KMS keys, Secrets Manager secrets or log groups. The only
remaining resources are the state bucket (1 object, about 1 KB) and the two
budgets.

[screenshot: leftover-check terminal output]

### vCPU quota increases

| Quota | Before | Requested | Applied value | Request status shown |
|---|---|---|---|---|
| Running On-Demand Standard instances | 5 | 20 | 20 | `CASE_CLOSED` |
| All Standard Spot Instance Requests | 5 | 8 | 32 | `CASE_CLOSED` |

Both were filed before the session 2 apply and were in effect by the
post-destroy check in the same session. `CASE_CLOSED` is the support case
status; the applied value is what counts.

[screenshot: Service Quotas console showing the applied values]

### Stage 1 totals

| Item | Value |
|---|---|
| Sessions | 2 (1 failed, 1 successful) |
| Estimated cost of both sessions | about $0.75 (list prices; actual bill not yet checked) |
| Successful build time | 15m13s |
| Successful teardown time | 11m38s |
| Resources left running after teardown | none, apart from the bootstrap stack |

[screenshot: Billing / Cost Explorer, daily cost for December 14–15]

### Images to capture for Stage 1

Crop or blur the account ID, IP address and resource IDs in every image.

1. `terraform apply` summary line (72 added).
2. `kubectl get nodes -L topology.kubernetes.io/zone,geopulse.io/pool`.
3. `kubectl get storageclass` and `kubectl get pods -n kube-system`.
4. gp3 test: `kubectl get pvc gp3-test` (Bound) and `kubectl logs gp3-test` (ok).
5. EC2 console: the test volume (gp3, 1 GiB, us-east-1a, encrypted, tags).
6. `terraform destroy` summary line (72 destroyed).
7. Leftover-check output.
8. Service Quotas console: the two applied values.
9. Billing: daily cost for the session days, once the data is available.
10. Optional GIF: the full session (apply, nodes Ready, disk test, destroy), sped up.

---

The stages below follow the migration order from the readiness review. Their scope
may change; fill in each section as it happens.

## Stage 2: Core app (Citus, API, Redis, ALB)

Not started.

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

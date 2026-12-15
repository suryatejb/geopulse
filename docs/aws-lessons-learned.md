# GeoPulse on AWS: lessons learned

Problems and decisions from moving GeoPulse from a local kind cluster to Amazon
EKS, and what each one taught. Measured results are in
[aws-results.md](aws-results.md). For the local phases, see
[problems-solutions.md](problems-solutions.md).

Each entry has a status:

- **Encountered:** it happened in a real session; the error text is quoted.
- **Caught before it happened:** a check found it before a failing step ran.
- **Anticipated, not yet encountered:** predicted by the readiness review or the
  Terraform design and handled in advance. It has not been seen in a session.

IDs, account numbers and IP addresses are replaced with placeholders. Times
are UTC.

---

## 1. The AWS Free plan blocked the node instance type

**Status:** Encountered (December 14, 2026, session 1).

**Problem:** `terraform apply` ran for about 50 minutes. The network and the EKS
control plane were created, then the core node group failed:

```
waiting for EKS Node Group (geopulse:<nodegroup-id>) create: unexpected state
'CREATE_FAILED', wanted target 'ACTIVE'. last error: <asg-id>:
AsgInstanceLaunchFailures: Could not launch On-Demand Instances.
InvalidParameterCombination - The specified instance type is not eligible for
Free Tier. For a list of Free Tier instance types, run 'describe-instance-types'
with the filter 'free-tier-eligible=true'. Launching EC2 instance failed.
```

Because the node group failed, Terraform also skipped everything that depended
on it: four EKS add-ons and the gp3 StorageClass.

**Why it happened:** the account was on the AWS Free plan. That plan only allows
free-tier instance types (small types such as t3.micro, t3.small,
m7i-flex.large). m5.xlarge is not one of them. Terraform validation and
`terraform plan` cannot know about account-level restrictions, so the plan
looked fine.

**How we found it:** the error came from the EKS node group's Auto Scaling
group and surfaced through Terraform after the node group timed out in
`CREATE_FAILED`. Checking EC2 showed no instances had started.

**Fix:** did not retry. Destroyed the partial cluster (67 resources), then
upgraded the account to the Paid plan in Billing and Cost Management. Confirmed
the upgrade with `aws freetier get-account-plan-state` (`PAID`, `ACTIVE`).

**Prevention:** before the first real apply in a new account, check the account
plan and run `aws ec2 run-instances --dry-run` for every instance type the
Terraform uses. Both checks are read-only and take seconds; the failed apply
took 50 minutes.

**Takeaway:** a valid plan is not proof the cloud account can run it.
Account-level rules (plans, quotas, service limits) only appear at apply time,
so cheap pre-flight checks pay for themselves.

---

## 2. A 5-vCPU quota would have broken the second attempt

**Status:** Caught before it happened (December 15, 2026, session 2).

**Problem:** after the upgrade, `run-instances --dry-run` passed for m5.xlarge
and c6i.xlarge:

```
An error occurred (DryRunOperation) when calling the RunInstances operation:
Request would have succeeded, but DryRun flag is set.
```

But the account's on-demand quota was 5 vCPUs:

```
Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances    5.0
All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests      5.0
```

Two m5.xlarge nodes need 8 vCPUs, so the second node would have been refused
and the apply would have left another half-built cluster.

**Why it happened:** new AWS accounts start with low EC2 vCPU quotas. A dry run
checks permissions and parameters, not whether the account has quota left.

**How we found it:** read the quotas with
`aws service-quotas get-service-quota` (codes `L-1216C47A` and `L-34B43A08`)
after the dry runs, specifically because a dry run does not cover quotas.

**Fix:** two steps in parallel. Filed quota increases (on-demand to 20 vCPUs,
leaving headroom above the 16 needed for 4 nodes during node replacement; Spot
to 8). Ran the test session with 1 core node (4 vCPUs) by setting
`core_desired_size = 1`, which completed without errors.

**Prevention:** add the quota read to the pre-apply checklist next to the dry
run. Request quota increases days before a stage that needs more nodes.

**Takeaway:** knowing what a check does *not* cover matters as much as
running it. Reducing the test to fit the limit kept the session productive
while the increase was pending.

---

## 3. Quota request status "CASE_CLOSED" is not the same as "approved"

**Status:** Encountered (December 15, 2026).

**Problem:** both quota requests changed from `PENDING` to:

```
Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances    20.0    CASE_CLOSED
All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests      8.0    CASE_CLOSED
```

`CASE_CLOSED` only means the support case behind the request was closed. On its
own it does not say whether the increase was granted.

**Why it happened:** larger quota requests go through an AWS Support case. The
request status follows the case, not the quota.

**How we found it:** read the applied quota values instead of trusting the
request status. On-demand was 20 (as requested). Spot was 32, more than the 8
requested.

**Fix:** none needed; both increases were in effect.

**Prevention:** always confirm with `get-service-quota` (the applied value),
not `get-requested-service-quota-change` (the request status).

**Takeaway:** check the actual state of the system, not a status field
that describes the process around it.

---

## 4. The partial cluster sat idle for almost three hours before destroy

**Status:** Encountered (December 14–15, 2026, session 1).

**Problem:** after the failed apply, the destroy plan was ready at 22:25:35.
Approval to destroy arrived at about 01:16, so the destroy ran 01:16:30 to
01:20:30. The control plane, NAT gateway and public IPv4 address kept billing
for about 2h51m while nothing useful was running. Estimated cost of the wait:
about $0.43 at about $0.15/h, out of about $0.56 for the whole failed session.

**Why it happened:** the workflow required explicit human approval before any
destroy, which is correct, but nothing reminded anyone that a cluster was still
up while the approval waited.

**How we found it:** comparing the destroy start time with the time the destroy
plan was created.

**Fix:** the destroy ran and every leftover check came back empty. The second
session went from apply to destroyed in about 33 minutes.

**Prevention:**

- When an apply fails, decide on destroy immediately; a failed cluster has no
  value while it waits.
- Report uptime and running cost every time the session waits for a human.
- The $20 and $50 budget alerts exist, but they are a backstop measured in
  days, not hours.

**Takeaway:** cost discipline is about idle time as much as instance
size. The small dollar amount here would be about $13 per day for a running
2-node cluster, so the habit matters more than this incident.

---

## 5. Git Bash rewrote the `/aws/eks` log group prefix into a Windows path

**Status:** Encountered (December 15, 2026, session 1 leftover checks).

**Problem:** the leftover check for EKS log groups failed:

```
aws: [ERROR]: An error occurred (InvalidParameterException) when calling the
DescribeLogGroups operation: 1 validation error detected: Value at
'logGroupNamePrefix' failed to satisfy constraint: Member must satisfy regular
expression pattern: [\.\-_/#A-Za-z0-9]+
```

**Why it happened:** Git Bash (MSYS) converts arguments that look like Unix
paths into Windows paths before passing them to Windows programs. `/aws/eks`
became something like `C:/Program Files/Git/aws/eks`, which contains characters
the API rejects.

**How we found it:** the same check works in PowerShell (the runbook's shell),
and the error named the parameter that had been changed.

**Fix:** reran with `MSYS_NO_PATHCONV=1`, which turns off the conversion. The
check returned no log groups.

**Prevention:** in Git Bash, set `MSYS_NO_PATHCONV=1` for AWS CLI calls that
take slash-prefixed names (log groups, SSM parameters such as
`/aws/service/...`). It was used for the SSM AMI lookup in session 2.

**Takeaway:** a failed safety check is not a passed safety check. The
check was rerun until it gave a real answer instead of being skipped.

---

## 6. Plan output files could have been committed

**Status:** Encountered (December 14–15, 2026).

**Problem:** two near misses:

- An early `terraform plan` for the bootstrap stack saved its text output as
  `plan.txt` inside the repository folder. It was moved out before any commit.
  Plan output can include variable values such as the budget email.
- The destroy plan was saved as `tfplan-destroy`. `.gitignore` covered `tfplan`
  and `*.tfplan`, but not `tfplan-destroy`, so `git status` listed it as
  untracked and `git add .` would have committed it.

**Why it happened:** ignore rules were written for the file names in the
runbook, not for every name a plan file might get.

**How we found it:** `git status` after each Terraform step.

**Fix:** added `tfplan*` to `.gitignore` (commit "Ignore all Terraform plan
files (tfplan*)"), confirmed with `git check-ignore -v`, and deleted plan files
after use.

**Prevention:** write ignore rules by pattern rather than exact names, keep
scratch output outside the repo, and check `git status` before every commit.

**Takeaway:** binary Terraform plan files contain the full planned
configuration, which can include sensitive values. Keeping them and state files
out of Git is part of handling secrets, not just tidiness.

---

## 7. PowerShell can write `backend.hcl` in an encoding Terraform cannot read

**Status:** Anticipated, not yet encountered.

**Problem:** the runbook writes `backend.hcl` from a Terraform output. In
Windows PowerShell 5.1, `>` and `Out-File` write UTF-16 by default, and
Terraform expects UTF-8 or ASCII. There is no error to quote because this was
avoided.

**Why it matters:** `terraform init -backend-config=backend.hcl` would fail to
parse the file, and the cause is not obvious from the file's contents in an
editor.

**How it was handled:** the runbook uses
`terraform output -raw backend_hcl | Set-Content -Encoding ascii ..\backend.hcl`.
`terraform init -backend-config=backend.hcl` succeeded.

**Prevention:** set the encoding explicitly whenever PowerShell writes a file
another tool will read.

**Takeaway:** cross-platform tooling problems are often invisible. It
is cheaper to state the encoding explicitly than to debug it later.

---

## 8. The node group ignores later `desired_size` changes in Terraform

**Status:** Anticipated, not yet encountered.

**Problem:** the EKS module's managed node groups use
`lifecycle { ignore_changes = [desired_size] }`. Changing `core_desired_size`
and running `terraform apply` on a running cluster does nothing.

**Why it is designed that way:** autoscalers (and manual scaling) change the
desired size outside Terraform. Without `ignore_changes`, every apply would
reset the node count.

**How it was handled:** the runbook scales a running cluster with
`aws eks update-nodegroup-config`. Because the cluster is created fresh each
session, `core_desired_size` in `terraform.tfvars` does apply at creation. This
is why `core_desired_size = 1` worked in session 2.

**Prevention:** know which attributes a module ignores before relying on
Terraform to change them.

**Takeaway:** Terraform owns the initial shape; runtime scaling belongs to
the cluster. Mixing the two leads to drift or surprises.

---

## 9. EKS needs subnets in two Availability Zones, even with single-AZ nodes

**Status:** Anticipated, not yet encountered (design decision).

**Problem:** the cost goal was one Availability Zone for everything. The EKS
control plane requires subnets in at least two zones. In this account,
us-east-1e (zone ID `use1-az3`) is a zone EKS does not support for the control
plane.

**How it was handled:** the VPC has private and public subnets in us-east-1a and
us-east-1b. Both node groups use only the us-east-1a private subnet, and the
single NAT gateway is in us-east-1a. us-east-1e was avoided. Session 2 confirmed
the node and the test EBS volume were both in us-east-1a.

**Trade-off:** losing us-east-1a takes the whole workload down. That is accepted
for a learning setup and avoids cross-AZ data transfer charges for Kafka and
Citus traffic.

**Takeaway:** know the platform's hard constraints, then minimize cost
inside them, and say clearly what resilience was traded away.

---

## 10. Kubernetes 1.36, not the EKS default 1.37

**Status:** Anticipated, not yet encountered (design decision).

**Problem:** EKS offered 1.35, 1.36 and 1.37 in standard support, with 1.37 the
default. The project pins KEDA 2.21.1, whose tested range (recorded in the
Phase 5 deploy script) is Kubernetes 1.34–1.36.

**How it was handled:** pinned `kubernetes_version = "1.36"`. It stays in
standard support until August 1, 2027. Extended support costs much more per
control-plane hour, so the version needs an upgrade plan.

**Status of the risk:** KEDA has not been deployed on EKS yet (planned for
Stage 4). Other charts (Strimzi, Spark Operator, kube-prometheus-stack) still
need their compatibility confirmed against their release notes.

**Takeaway:** the newest version is not automatically the right one. The
version is chosen by the most restrictive dependency, with a date to revisit it.

---

## 11. Avoiding paid KMS keys and CloudWatch log groups

**Status:** Anticipated, not yet encountered (design decision).

**Problem:** the EKS Terraform module can create a customer-managed KMS key for
secrets encryption and a CloudWatch log group for control-plane logs. With a
cluster created and destroyed every session, each run would create a new paid
KMS key. KMS keys cannot be deleted immediately (minimum 7-day waiting period),
and log ingestion is billed.

**How it was handled:** `create_kms_key = false` with `encryption_config = null`
(EKS still applies its default envelope encryption to Kubernetes API data), and
`enabled_log_types = []` with `create_cloudwatch_log_group = false`.

**Evidence:** after both destroys, the leftover checks found no `/aws/eks` log
groups, and the region sweep found no customer-managed KMS keys.

**Trade-off:** no control-plane audit logs. They can be turned on for a
debugging session if needed.

**Takeaway:** for create-and-destroy environments, look for resources
that outlive the cluster or have waiting periods, not just hourly prices.

---

## 12. Preflight: Terraform missing and no AWS credentials

**Status:** Encountered (December 9, 2026).

**Problem:** the first read-only checks failed:

```
/usr/bin/bash: line 1: terraform: command not found
```

```
aws: [ERROR]: An error occurred (NoCredentials): Unable to locate credentials.
You can configure credentials by running "aws login".
```

**Why it happened:** a new machine setup; Terraform was not installed and the
AWS CLI had never been signed in.

**Fix:** installed Terraform 1.17.3 with winget, created an IAM user for the
project, signed in with `aws login`, and set the default region to us-east-1.
Confirmed with `aws sts get-caller-identity`.

**Prevention:** run a short preflight (tool versions plus caller identity)
before any infrastructure step. The runbook's common-errors table lists the
session-expiry messages.

**Takeaway:** verify identity and region before touching
infrastructure. It prevents changes landing in the wrong account.

---

## 13. The main stack could not be planned before its state bucket existed

**Status:** Encountered (December 2026, during Stage 1 development).

**Problem:** the main stack stores its state in S3, but that bucket is itself
infrastructure. `terraform init` for the main stack cannot succeed before the
bucket exists.

**Fix:** split Terraform into a small `bootstrap` stack with local state (the
bucket and budgets, `prevent_destroy` on the bucket) and the main stack with an
S3 backend. The bucket name goes into a git-ignored `backend.hcl` (partial
backend configuration). Before the bucket existed, the main stack was validated
in a scratch copy with a temporary local backend.

**Prevention:** plan the state backend first in any new Terraform project.
Uses S3 native locking (`use_lockfile = true`, Terraform 1.10+), so no DynamoDB
table is needed.

**Takeaway:** the classic "where does Terraform's own state live"
problem. A bootstrap layer with a different lifecycle from the main stack
solves it.

---

## 14. Smaller observations from Stage 1

- **Dry-run success is printed as an error.** The AWS CLI prints
  `aws: [ERROR] ... (DryRunOperation) ... Request would have succeeded` and
  exits non-zero. Read the message, not the exit code.
- **"Not found" can be the success signal.** After deleting the test PVC,
  `describe-volumes` returned `InvalidVolume.NotFound`, which proved the EBS
  volume was deleted with the claim.
- **`aws eks update-kubeconfig` switches kubectl's active context.** After
  connecting to EKS, kubectl commands no longer go to the local kind cluster
  until the context is switched back.
- **EKS still ships a `gp2` StorageClass, but not as default.** Terraform's
  `gp3` class is the default. Manifests that name `standard` (the kind class)
  will still fail on EKS. That is anticipated, not yet encountered, and is a
  Stage 2 fix.

---

## Anticipated, not yet encountered (from the readiness review)

These were predicted before any AWS work. They belong to later stages and have
not been tested yet.

- Custom images exist only in kind; they must be pushed to ECR.
- Manifests use the kind `standard` StorageClass; PVCs without a class relied on
  a default.
- Spark driver and executors share one ReadWriteOnce checkpoint volume, which
  fails with Multi-Attach on EBS when they land on different nodes.
- The final configuration (Kafka mode, Citus secret) is reached by kubectl
  patches in scripts, not manifests.
- Secrets are created only by Windows scripts.
- No Ingress or load balancer exists for the API.
- Kafka and Citus disks are too small for load tests.
- StatefulSet PVCs and Strimzi `deleteClaim: false` would leak EBS volumes at
  teardown.
- Anonymous Docker Hub pulls through one NAT IP may hit rate limits.

---

## Common questions

**Your first EKS apply failed after 50 minutes. What did you do?**
I did not retry. I read the error: the account's Free plan blocked m5.xlarge.
I listed what had been created, destroyed it (67 resources), upgraded the
account, and added dry-run and quota checks before the next apply.

**How do you know an apply will work before you run it?**
`terraform plan` checks configuration, not account limits. Before applying I
check the account plan, run `run-instances --dry-run` for each instance type,
and read the vCPU quotas. The quota check caught a 5-vCPU limit that the dry run
missed.

**How do you control cost on a cluster you rebuild every session?**
Everything is in Terraform and destroyed at the end of each session. Only the
state bucket and budget alerts stay. Paid extras that outlive a cluster, such as
KMS keys and log groups, are turned off. After every destroy I run leftover
checks for clusters, instances, volumes, load balancers, NAT gateways, IPs, log
groups, VPCs and registries. The successful test session cost an estimated
$0.19.

**Tell me about a mistake.**
A failed cluster stayed up for almost three hours while waiting for approval to
destroy it. The cost was small (about $0.43), but the same habit on a working
2-node cluster costs about $13 per day. Now the uptime and running cost are
stated every time the session waits for a decision.

**Why one Availability Zone?**
Cost and simplicity for a learning environment: no cross-AZ data charges, and
EBS volumes are zonal anyway. EKS still requires two zones of subnets, so the
VPC has two, but nodes and disks use one. The trade-off is that a zone outage
stops everything.

**Why Pod Identity instead of IRSA?**
It needs no per-cluster OIDC provider, which suits a cluster recreated every
session. So far it is used by the EBS CSI driver, and the disk test proved it
works.

**Why Kubernetes 1.36?**
KEDA 2.21.1 is tested on 1.34–1.36, and 1.36 is in standard support until
August 2027. 1.37 was the default but outside KEDA's tested range.

**How do you keep secrets out of Git in a Terraform project?**
Variable files, backend settings, state, plan files and kubeconfig are
git-ignored; only `.example` files are committed. When a plan file name slipped
past the ignore rules, I changed the rule to a pattern (`tfplan*`).

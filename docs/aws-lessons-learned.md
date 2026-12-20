# GeoPulse on AWS: lessons learned

Problems and decisions from moving GeoPulse from a local kind cluster to Amazon
EKS, and what each one taught. Measured results are in
[aws-results.md](aws-results.md). For the local phases, see
[problems-solutions.md](problems-solutions.md).

## Highlights

Six lessons that matter most, each linked to its full entry:

- **[A health check made an overload worse](#52-the-health-check-turned-an-overloaded-api-into-a-restarting-one)**
  (Stage 7). At 1,000 pings per second both API pods were at about 0.9 CPU core, the
  most one Python process can use. The liveness check waited behind the queued
  requests and failed, Kubernetes restarted the containers 3 and 4 times, and 23.7 %
  of the pings failed. With 4 pods the same rate had 0 errors. A liveness probe
  should catch a stuck process, not a busy one.
- **[The backlog blamed the wrong component](#53-the-autoscaler-removed-writers-in-the-middle-of-the-overload)**
  (Stage 7). In the same step, KEDA's 5-minute scale-down window ran out in the
  middle of the overload and it cut the writers from 6 to 2, so the Kafka backlog
  grew. The writers' CPU (0.1 to 0.27 core each) and the events showed they were not
  the limit. Read the events before naming the bottleneck.
- **[A test passed before the restart had happened](#36-the-restart-test-passed-before-the-restart-had-happened)**
  (Stage 5). The Spark restart test reported recovery in 0 seconds. That was too good
  to believe, so I checked the cluster: the old driver had finished one more batch
  while shutting down. The test now waits for a new execution attempt, a new driver
  pod and a batch newer than that pod.
- **[A chart showed a CPU spike that never happened](#29-a-grafana-image-showed-a-cpu-jump-that-never-happened)**
  (Stage 4). A Grafana image captured about 30 seconds before its range ended showed
  every node jumping to 40 % CPU; the real values were 4 to 8 %. Prometheus answers
  for future times by extrapolating. The capture tool now refuses a range that has
  not ended.
- **[The writers were 3 times faster than estimated](#30-the-writers-were-about-3-times-faster-than-estimated)**
  (Stage 4). My estimate of 57 pings per second per writer came from two readings
  taken at different moments; measured on EKS, it was 180 to 190. Before the second
  run I wrote down a prediction of each scaling step (1 → 5 → 6, lag 0 about a minute
  after the switch), and the run matched it.
- **[A valid plan is not proof the account can run it](#1-the-aws-free-plan-blocked-the-node-instance-type)**
  (Stage 1). The first apply failed after 50 minutes: the AWS Free plan blocks
  m5.xlarge. I destroyed the partial cluster instead of retrying. Before applying, I
  now check the account plan, run a dry-run launch for each instance type and read
  the vCPU quotas; the quota check then caught a 5-vCPU limit the dry run missed
  ([entry 2](#2-a-5-vcpu-quota-would-have-broken-the-second-attempt)).

Each entry has a status:

- **Encountered:** it happened in a real session. The error text is quoted when a
  copy of the output was saved; otherwise the error is described.
- **Caught before it happened:** a check found it before a failing step ran.
- **Anticipated, not yet encountered:** predicted by the readiness review or the
  Terraform design and handled in advance. It has not been seen in a session.

IDs, account numbers and IP addresses are replaced with placeholders. Times
are UTC.

**Contents:**

- Stage 1 (foundation)
  - [1. The AWS Free plan blocked the node instance type](#1-the-aws-free-plan-blocked-the-node-instance-type)
  - [2. A 5-vCPU quota would have broken the second attempt](#2-a-5-vcpu-quota-would-have-broken-the-second-attempt)
  - [3. Quota request status "CASE_CLOSED" is not the same as "approved"](#3-quota-request-status-case_closed-is-not-the-same-as-approved)
  - [4. The partial cluster sat idle for almost three hours before destroy](#4-the-partial-cluster-sat-idle-for-almost-three-hours-before-destroy)
  - [5. Git Bash rewrote the `/aws/eks` log group prefix into a Windows path](#5-git-bash-rewrote-the-awseks-log-group-prefix-into-a-windows-path)
  - [6. Plan output files could have been committed](#6-plan-output-files-could-have-been-committed)
  - [7. PowerShell can write `backend.hcl` in an encoding Terraform cannot read](#7-powershell-can-write-backendhcl-in-an-encoding-terraform-cannot-read)
  - [8. The node group ignores later `desired_size` changes in Terraform](#8-the-node-group-ignores-later-desired_size-changes-in-terraform)
  - [9. EKS needs subnets in two Availability Zones, even with single-AZ nodes](#9-eks-needs-subnets-in-two-availability-zones-even-with-single-az-nodes)
  - [10. Kubernetes 1.36, not the EKS default 1.37](#10-kubernetes-136-not-the-eks-default-137)
  - [11. Avoiding paid KMS keys and CloudWatch log groups](#11-avoiding-paid-kms-keys-and-cloudwatch-log-groups)
  - [12. Preflight: Terraform missing and no AWS credentials](#12-preflight-terraform-missing-and-no-aws-credentials)
  - [13. The main stack could not be planned before its state bucket existed](#13-the-main-stack-could-not-be-planned-before-its-state-bucket-existed)
  - [14. Smaller observations from Stage 1](#14-smaller-observations-from-stage-1)
- Stage 2 (core app)
  - [15. Docker could not log in to ECR from Windows](#15-docker-could-not-log-in-to-ecr-from-windows)
  - [16. Windows PowerShell 5.1 turned a JSON list into "System.Object[]"](#16-windows-powershell-51-turned-a-json-list-into-systemobject)
  - [17. Kustomize refused to read the shared phase 4 manifests](#17-kustomize-refused-to-read-the-shared-phase-4-manifests)
  - [18. A stale Helm repository cache broke `terraform plan`](#18-a-stale-helm-repository-cache-broke-terraform-plan)
  - [19. The module's load balancer controller policy was missing a permission](#19-the-modules-load-balancer-controller-policy-was-missing-a-permission)
  - [20. Headless Edge showed an empty page for the ALB](#20-headless-edge-showed-an-empty-page-for-the-alb)
  - [21. A documentation capture almost included my user and computer names](#21-a-documentation-capture-almost-included-my-user-and-computer-names)
  - [22. Smaller observations from Stage 2](#22-smaller-observations-from-stage-2)
- Stage 3 (Kafka)
  - [23. Citus refused the test's check query across shards](#23-citus-refused-the-tests-check-query-across-shards)
  - [24. The lag check broke as soon as the writer stopped](#24-the-lag-check-broke-as-soon-as-the-writer-stopped)
  - [25. The duplicate check cannot fail on its own](#25-the-duplicate-check-cannot-fail-on-its-own)
  - [26. Kafka topics have to go before the operator](#26-kafka-topics-have-to-go-before-the-operator)
  - [27. Every documentation commit would have meant a new image](#27-every-documentation-commit-would-have-meant-a-new-image)
  - [28. Smaller observations from Stage 3](#28-smaller-observations-from-stage-3)
- Stage 4 (autoscaling and monitoring)
  - [29. A Grafana image showed a CPU jump that never happened](#29-a-grafana-image-showed-a-cpu-jump-that-never-happened)
  - [30. The writers were about 3 times faster than estimated](#30-the-writers-were-about-3-times-faster-than-estimated)
  - [31. KEDA's own warning showed that a comment was wrong](#31-kedas-own-warning-showed-that-a-comment-was-wrong)
  - [32. One request in 6,000 got an HTTP 502 from the ALB](#32-one-request-in-6000-got-an-http-502-from-the-alb)
  - [33. Grafana stays private, with no password in any command](#33-grafana-stays-private-with-no-password-in-any-command)
  - [34. Smaller observations from Stage 4](#34-smaller-observations-from-stage-4)
- Stage 5 (streaming)
  - [35. The restart test looked for a checkpoint file Spark had already deleted](#35-the-restart-test-looked-for-a-checkpoint-file-spark-had-already-deleted)
  - [36. The restart test passed before the restart had happened](#36-the-restart-test-passed-before-the-restart-had-happened)
  - [37. A kubectl warning stopped `deploy.ps1`](#37-a-kubectl-warning-stopped-deployps1)
  - [38. The placeholder check matched Python's `__name__`](#38-the-placeholder-check-matched-pythons-__name__)
  - [39. The Spark checkpoint moved from a shared disk to S3](#39-the-spark-checkpoint-moved-from-a-shared-disk-to-s3)
  - [40. Spark's jars are in the image, and its pods reserve half a CPU](#40-sparks-jars-are-in-the-image-and-its-pods-reserve-half-a-cpu)
  - [41. Smaller observations from Stage 5](#41-smaller-observations-from-stage-5)
- Stage 6 (data lake)
  - [42. Spark's executors started without their JVM options](#42-sparks-executors-started-without-their-jvm-options)
  - [43. Changing a running pod's image killed the permission check](#43-changing-a-running-pods-image-killed-the-permission-check)
  - [44. Input piped into `kubectl exec` arrived empty](#44-input-piped-into-kubectl-exec-arrived-empty)
  - [45. Switching on a scheduled DAG starts a run at once](#45-switching-on-a-scheduled-dag-starts-a-run-at-once)
  - [46. Comments in job templates are not just comments](#46-comments-in-job-templates-are-not-just-comments)
  - [47. The emulator could not prove the refusals](#47-the-emulator-could-not-prove-the-refusals)
  - [48. The lake moved from MinIO keys to Glue and Pod Identity](#48-the-lake-moved-from-minio-keys-to-glue-and-pod-identity)
  - [49. Airflow, the archiver's trigger and snapshot expiry](#49-airflow-the-archivers-trigger-and-snapshot-expiry)
  - [50. Smaller observations from Stage 6](#50-smaller-observations-from-stage-6)
- Stage 7 (load testing)
  - [51. The test script could not reach Prometheus on EKS](#51-the-test-script-could-not-reach-prometheus-on-eks)
  - [52. The health check turned an overloaded API into a restarting one](#52-the-health-check-turned-an-overloaded-api-into-a-restarting-one)
  - [53. The autoscaler removed writers in the middle of the overload](#53-the-autoscaler-removed-writers-in-the-middle-of-the-overload)
  - [54. The follow-up changed from writer batching to more API pods](#54-the-follow-up-changed-from-writer-batching-to-more-api-pods)
  - [55. k6 moved off the laptop onto its own Spot node](#55-k6-moved-off-the-laptop-onto-its-own-spot-node)
  - [56. Smaller observations from Stage 7](#56-smaller-observations-from-stage-7)
- [Anticipated, not yet encountered](#anticipated-not-yet-encountered-from-the-readiness-review)
- [Common questions](#common-questions)
- [What I'd do next](#what-id-do-next)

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

**How I found it:** the error came from the EKS node group's Auto Scaling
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

**How I found it:** read the quotas with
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

**How I found it:** read the applied quota values instead of trusting the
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

**Why it happened:** the workflow requires my explicit approval before any
destroy, which is correct. The request for approval stated the uptime (about 51
minutes) and the hourly cost, but I did not see it until about three hours later.
A message in a chat window is not an alert.

**How I found it:** comparing the destroy start time with the time the destroy
plan was created.

**Fix:** the destroy ran and every leftover check came back empty. The second
session went from apply to destroyed in about 33 minutes.

**Prevention:**

- When an apply fails, decide on destroy immediately; a failed cluster has no
  value while it waits.
- Keep reporting uptime and running cost whenever a session waits for approval,
  but do not rely on it being seen; stay at the keyboard until teardown is done.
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

**How I found it:** the same check works in PowerShell (the runbook's shell),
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

**How I found it:** `git status` after each Terraform step.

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

**Status of the risk:** KEDA 2.21.1 ran on this cluster's 1.36 in Stage 4 and
scaled the writer as designed. Strimzi 1.3.1 was confirmed in Stage 3: its release
notes list Kubernetes 1.32 and newer, and it ran on 1.36. kube-prometheus-stack
93.3.0 also ran on 1.36 in Stage 4. The Spark Operator still needs its
compatibility confirmed against its release notes.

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

## 15. Docker could not log in to ECR from Windows

**Status:** Encountered (December 15, 2026, Stage 2 session).

**Problem:** the API image push failed at the login step, twice, for two
different reasons:

1. Piping the token in Windows PowerShell 5.1
   (`aws ecr get-login-password | docker login --password-stdin ...`) was
   rejected by ECR:

   ```text
   Error response from daemon: login attempt to https://<account-id>.dkr.ecr.us-east-1.amazonaws.com/v2/ failed with status: 400 Bad Request
   ```

2. Running the same pipe from Git Bash reached ECR, but Docker could not save
   the token in Windows Credential Manager:

   ```text
   error saving credentials: error storing credentials - err: exit status 1, out: `The stub received bad data.`
   ```

   ECR tokens are too long for Credential Manager. Docker uses that store
   whenever its helper program is on `PATH`, even when the Docker config names
   no store.

**Fix:** a new script, `infra/kubernetes/eks/push-image.ps1`, which
`deploy.ps1` now calls. It builds the image, then logs in and pushes with a
throwaway Docker config folder. Inside that step the credential helpers are
left off `PATH` and `docker.exe` is called by its full path, so the token goes
to a file in that folder. The folder is deleted right after the push. The token
is piped inside `cmd`, never through PowerShell. The push (80 MB) then took 25
seconds, before the cluster apply finished.

**Prevention:** build and push before (or while) the cluster is created, so a
registry problem never costs cluster time. The script is now tested on this
machine.

**Takeaway:** "works on Linux" login one-liners can fail on Windows for reasons
that have nothing to do with AWS. Keep secrets out of PowerShell pipes and know
where your tools store credentials.

---

## 16. Windows PowerShell 5.1 turned a JSON list into "System.Object[]"

**Status:** Caught before it happened (offline test of `deploy.ps1`).

**Problem:** `deploy.ps1` reads the allowed IP ranges from
`terraform output -json api_allowed_cidrs` and writes them into the ALB
annotation. In Windows PowerShell 5.1, `ConvertFrom-Json` returns a JSON array as
one object, and joining it gave the literal text `System.Object[]` instead of
the CIDR list. The ALB would have been created with an invalid allow-list.

**Fix:** unroll the array with `ForEach-Object { $_ }` before joining, and
refuse to continue unless the result matches a CIDR-list pattern.

**Takeaway:** validate values before they reach the cloud. A check costs one
line; a wrong security setting on a public load balancer costs much more.

---

## 17. Kustomize refused to read the shared phase 4 manifests

**Status:** Caught before it happened (offline render of the overlays).

**Problem:** the EKS overlays reuse the phase 4 manifests instead of copying
them. `kubectl kustomize` refused:

```text
security; file '.../infra/kubernetes/phase4/citus.yaml' is not in or below '.../infra/kubernetes/eks/citus'
```

A related mistake: the API patch at first had no namespace, so kustomize found
no matching Deployment to patch.

**Fix:** the scripts render with `--load-restrictor LoadRestrictionsNone`, and
each overlay explains why in a comment. The patch now names its namespace.

**Takeaway:** reuse beats copying, but the tool's safety rules have to be
turned off on purpose, and documented where they are turned off.

---

## 18. A stale Helm repository cache broke `terraform plan`

**Status:** Encountered (offline `terraform plan`, before the Stage 2 session).

**Problem:** after adding the Helm provider, `terraform plan` failed with
`Error locating chart ... no cached repo found`. The Helm provider read the
global Helm settings on this machine. They listed old repositories from earlier
phases whose cache files had been deleted from the temp folder.

**Fix:** the Helm provider now uses its own repository file and cache under
`.terraform/helm/`, so the machine's global Helm settings no longer matter.

**Takeaway:** a Terraform run can depend on state outside the project. Pin tool
configuration inside the project folder.

---

## 19. The module's load balancer controller policy was missing a permission

**Status:** Caught before it happened (plan review).

**Problem:** the Pod Identity module has a built-in policy for the AWS Load
Balancer Controller. Compared with the controller's own v3.8.0 policy, it lacked
`secretsmanager:CreateSecret` for `elasticloadbalancing-nlb*` secrets.

**Fix:** use the controller's official v3.8.0 IAM policy file, stored in the
repository at `infra/terraform/aws/policies/`, and pin the Helm chart to the
same version.

**Takeaway:** pin the permissions to the exact version of the software that
uses them, from the software's own source.

---

## 20. Headless Edge showed an empty page for the ALB

**Status:** Encountered (December 15, 2026, Stage 2 session, documentation images).

**Problem:** the dashboard capture through the ALB returned an empty page, while
`curl` to the same address worked. Edge silently upgrades `http://` to
`https://` for public hosts, and the Stage 2 ALB only listens on port 80.

**Fix:** the capture tool turns that upgrade off for its throwaway browser
profile. The dashboard then loaded through the ALB.

**Takeaway:** the ALB has no TLS yet. Browsers increasingly expect HTTPS, so a
certificate and an HTTPS listener belong in a later stage.

---

## 21. A documentation capture almost included my user and computer names

**Status:** Encountered (December 15, 2026, Stage 2 session, documentation images).

**Problem:** the images in these docs are rendered from real terminal output,
with private values replaced. The capture of `remove.ps1` ended with a block of
PowerShell's serialized output (CLIXML). Windows PowerShell writes `Write-Host`
lines that way when output is redirected. That block contained my Windows user
name, computer name and local time zone. The leak check missed it because it
only looked for the user name inside `C:\Users\<user>` paths.

**Fix:** the files were deleted before anything was committed. The tool now:

- redacts the user name and computer name anywhere, not only in paths;
- refuses any output that contains CLIXML;
- passes `Write-Host` lines through as plain text;
- has self-tests for all three.

The published image was rendered from the saved output without the serialized
copy, with a visible note saying so.

**Takeaway:** an automated privacy check only covers what it was taught to look
for. Every image is still opened and read before it is used.

---

## 22. Smaller observations from Stage 2

- **A new ALB needs a few minutes.** `deploy.ps1` finished at 12:14:36; the
  ALB answered `/health` at 12:16:46. Retrying for a few minutes is normal, not
  a failure.
- **Internal endpoints stay internal.** The Ingress routes only `/api/v1`,
  `/dashboard` and `/health`, so `/metrics` and `/internal/alerts` return 404 at
  the ALB.
- **The laptop clock was about 0.9 seconds ahead.** `recorded_at` is set by the
  simulator on the laptop and `received_at` by the API, so `received_at` came
  out earlier. The difference between the two is not a usable latency measure
  across machines.
- **Without Redis the dashboard loads but shows no data.** `/api/v1/stats/area`
  returns 503 and the page shows "Request failed (503)." Redis was deliberately
  moved to Stage 5.
- **Wide `kubectl` output does not fit an image.** `kubectl get pods,pvc -o wide`
  is about 175 characters wide. The documentation uses `custom-columns` instead.

---

## 23. Citus refused the test's check query across shards

**Status:** Encountered (December 15, 2026, Stage 3 session, test a).

**Problem:** the first run of the end-to-end test worked (1,200 of 1,200 pings
accepted, Citus 0 → 1,200), but its final check failed and printed no verdict.
Run by hand, Citus rejected the query: it cannot run a subquery placed in the
SELECT list when the rows are spread over several shards.

The query put a `SELECT count(*) FROM (SELECT DISTINCT ...)` subquery inside the
SELECT list. That works when all rows live on one shard, but the test's 10
vehicles are spread over several shards. The offline test did not catch it,
because it replaced `psql` with a fake.

**Fix:** two separate statements: `count(*)` and
`count(DISTINCT (vehicle_id, sequence_number))`. Both were checked against the
live cluster with all 10 vehicles before the test was run again, and it passed.

**Takeaway:** a fake database cannot catch what the real database refuses. New
SQL for a distributed database has to be tried against several shards, which
the local kind cluster could have done for free.

---

## 24. The lag check broke as soon as the writer stopped

**Status:** Encountered (December 15, 2026, Stage 3 session, test b).

**Problem:** right after scaling the writer to 0, before any ping was sent, the
writer-outage test stopped with its own error: it expected all 6 `pings`
partitions in the writer group's offsets and found fewer. (The terminal showed
the message cut off, and no copy was saved.) The script then scaled the writer
back to 1, as designed. Two facts combined:

- while a consumer group has no running members, `kafka-consumer-groups.sh` lists
  only partitions that have a committed position;
- Kafka chooses the partition from the vehicle ID, and the 10 test vehicles land
  on only 4 of the 6 partitions (0, 2, 3 and 4, calculated from Kafka's key
  hash). The other 2 had never received a ping.

While the writer was running, all 6 were listed, which is why test a did not
notice.

**Fix:** when partitions are missing, the script reads their end positions with
`kafka-get-offsets.sh` and counts everything in them as unread. An offline test
of exactly this case was added, then test b was run again and passed.

**Takeaway:** a key with few distinct values uses few partitions. That matters
again for autoscaling in the next stage: with 10 vehicles, at most 4 writers
would have any work.

---

## 25. The duplicate check cannot fail on its own

**Status:** Design limitation, found when planning the tests (not a failure).

**Problem:** the goal was to prove zero lost and zero duplicate pings. Citus has
a unique index on (vehicle_id, sequence_number), and the writer inserts with
`ON CONFLICT DO NOTHING`. A ping that Kafka delivers twice is therefore dropped by
the database, and `COUNT(DISTINCT (vehicle_id, sequence_number))` always equals
`count(*)`. The check shows that no duplicate was *stored*. It cannot show
whether Kafka delivered anything twice.

I asked whether the writer exposes a count of skipped repeats. It does not. It
runs from the API image, but it starts only the writer program, not the API's
web server, so it serves no metrics endpoint at all. It logs a skipped repeat at
INFO level, and it does not print INFO messages.

**Decision:** keep the check (it would catch a missing or broken index) and say
in the results what it does and does not prove. Counting skipped repeats would
need a change to the writer's code, which is not part of this stage.

**Takeaway:** know what a test can and cannot prove before quoting its result.

---

## 26. Kafka topics have to go before the operator

**Status:** Anticipated, handled in advance (worked in the Stage 3 session).

**Problem:** each `KafkaTopic` object carries a finalizer, a marker that blocks
deletion until a program confirms the cleanup. Here that program is Strimzi's
entity operator. If Terraform removed the operator first, deleting the topics
would hang, the `kafka` namespace would never finish deleting, and
`terraform destroy` would stall. Strimzi also keeps broker volumes on purpose
(`deleteClaim: false`), so those would stay and keep costing money.

**Fix:** `remove.ps1` deletes the topics first, while the operator runs, then
the Kafka cluster, waits until every Kafka pod is gone, and deletes the volume
claims in both namespaces. In the session it finished in 70 s, and AWS showed no
ALB, target group or claim volume before the destroy.

**Takeaway:** teardown order is part of the design, and it is tested in every
session, not just written down.

---

## 27. Every documentation commit would have meant a new image

**Status:** Caught before it happened (Stage 3 preflight).

**Problem:** the API image was tagged with the current commit. Stage 2's docs
commit changed the commit, so the next deploy would have rebuilt an identical
image, and every docs-only commit after that would do the same.

**Decision (mine):** tag the image with the last commit that changed what goes
into it (`app/`, `Dockerfile`, `requirements.txt`, `.dockerignore`). I
changed `push-image.ps1`, the deploy script's comments and the runbook. The
check that refuses to build from uncommitted changes stays.

**Takeaway:** the tag still identifies exactly one version of the code, but
infrastructure and docs work no longer costs a rebuild.

---

## 28. Smaller observations from Stage 3

- **A failed test cannot become an image, by design.** When the test script
  stopped with an error, PowerShell wrapped the error as serialized output
  (CLIXML). The capture tool refuses CLIXML since entry 21, so nothing was
  written. The raw output stayed outside the repository and was read from there.
  Results that the script reports with `RESULT: FAIL` are still captured.
- **Long titles were cut off in two images.** The title bar only wrapped at its
  "·" separators. The capture tool now also wraps at spaces. The two images were
  re-rendered from the saved output of the same runs, and the captions say so.
- **The dead-letter messages were unreadable in an image.** They were long JSON
  lines that PowerShell broke at 120 characters. The script now prints reason,
  original text and source on separate lines, and test d was run again.
- **Git Bash rewrote `/opt/kafka/...` into a Windows path** in a quick manual
  check, the same problem as entry 5. The PowerShell scripts are not affected.
- **Kafka tools run inside a broker's container** and share its 2 GiB memory
  limit. The scripts start them with a 128 MiB Java heap as a precaution. Whether
  they would otherwise start with a large heap was not checked.
- **Strimzi 1.4.0 came out the day before the session.** I stayed on 1.3.1, the
  version tested on kind, which supports Kubernetes 1.36. 1.4.0 deprecates Kafka
  Exporter, which is not deployed on EKS (monitoring comes later).
- **The capacity estimate held.** Before the session, requests were estimated at
  about 6.0 to 6.2 CPU and 13.7 GiB. Measured: 6.11 CPU and 13.66 GiB.
- **One broker loss did not fail a single request.** Kafka publish p95 rose from
  5.9 ms to 8.4 ms during test c; all 900 pings got HTTP 202.

---

## 29. A Grafana image showed a CPU jump that never happened

**Status:** Encountered (December 16, 2026, Stage 4 session, documentation images).

**Problem:** the first "after" image of the 12,000-ping autoscaling run used a
time range ending at 01:21:00, and it was captured about 30 seconds before that.
In the CPU panel, every node jumped from about 8 % to 40 % at the last point.
I noticed the jump while reviewing the image and asked Prometheus
directly. A query running up to 01:23:00 showed 40 to 61 % for times that had not
happened yet, while the real values up to the present were 4 to 8 %. The laptop
and Prometheus clocks agreed to within a second, so it was not clock drift.

The cause: for a time in the future, Prometheus still answers, from the newest
data it has. A rate over a window that has not finished yet is extrapolated (it
is computed as if the missing part of the window had continued), and the result
can be far from anything that happened.

**Fix:** I added a check to the capture tool. It refuses a Grafana range
whose end is still in the future, and the self-test covers both cases. The image
was then captured again once its range had ended; its highest CPU value is about
26 %, on one node while the writers were draining the backlog.
Later in the session, the check refused a capture made 10 seconds before its
range ended; it worked after waiting.

**Takeaway:** a chart that reaches past "now" can show invented values. Capture
only ranges that have ended, and when reviewing an image, check that its values
make sense, not just that it is readable.

---

## 30. The writers were about 3 times faster than estimated

**Status:** Encountered (December 16, 2026, Stage 4 session, autoscaling test).

**Problem:** the autoscaling test was designed to reach the maximum of 6 writers
with 12,000 waiting pings. It reached 5. I had estimated, in the design,
that one writer stores about 57 pings per second, and wrote that into the
ScaledObject's comments. Measured on EKS, one writer stored about 180 to 190 per
second, and six together about 930.

The autoscaler adds at most 4 pods per 15-second check, so its first step went
from 1 to 5. At the writers' real speed the backlog was almost gone by the next
check, which then asked for only 1 or 2, so the 6th writer was never needed.

The estimate came from Stage 3's writer-outage table, where the lag fell from 568
to 0 between two rows 10 seconds apart. But the row with lag 568 already showed
all 600 pings stored: the lag and the row count are read a few seconds apart,
and the writer had finished in between (the Stage 3 results point this out). So
the "sample" measured the gap between two readings, not the writer.

**What I did:** I worked out why the run stopped at 5, using the run's
own numbers. Then I ran it again with three times the pings (36,000), after writing
a one-line prediction of each scaling step. The prediction was 1 → 5 at the
first check, 5 → 6 at the second, and lag 0 about a minute after the switch. The
run matched it: 6 writers 39 s after the switch, lag 0 at 67 s. Both runs are in
the results, because the first one shows the 4-pods-per-check limit clearly. The
comments in `scaledobject.yaml` and `kafka-tests.ps1` now give the measured
speeds, and the runbook lists both test commands.

**Takeaway:** a rate taken from two readings made at different moments can be
badly wrong. A test meant to reach a limit needs margin based on measured speeds,
and writing a prediction down before the run makes it easy to see whether the
system behaves as understood.

---

## 31. KEDA's own warning showed that a comment was wrong

**Status:** Encountered (December 16, 2026, Stage 4 session, deploy).

**Problem:** my comment on the ScaledObject said that
`pollingInterval: 15` makes KEDA check the lag every 15 seconds and decide the
writer count. When the ScaledObject was applied, KEDA's admission webhook
answered with a warning:

```text
Warning: PollingInterval is configured but is not relevant for scaling. It only affects
scaling when minReplicaCount = 0, idleReplicaCount is set, or useCachedMetrics is
enabled, but it still controls how often KEDA refreshes the ScaledObject status
conditions and events
```

With at least one writer always running, the decisions are made by Kubernetes'
own autoscaler. It asks KEDA for the lag every 15 seconds (its default), and KEDA
reads Kafka at that moment. The 15 seconds in the comment was right, but for the
wrong reason.

**Fix:** I corrected the comment; the earlier explanation
had been wrong. The value stays at 15, as on kind. The warning appears in the test
images, because the webhook prints it every time a test pauses or un-pauses KEDA.

**Takeaway:** warnings are worth reading. This one corrected my own
documentation, and it pointed to the loop that also holds the 4-pods-per-check
limit from entry 30.

---

## 32. One request in 6,000 got an HTTP 502 from the ALB

**Status:** Encountered (December 16, 2026, Stage 4 session, alert test). Cause
likely, not proven. Fix applied in Stage 5; no 502 since (63,836 requests).

**Problem:** in the alert test, 5,999 of 6,000 requests were accepted and one got
HTTP 502 from the ALB. It was never accepted, so the "0 lost" check is not
affected. No other request through the ALB failed in the session (55,439 of
55,440 accepted), and the API pods did not restart.

**Likely cause:** the ALB keeps an idle connection to the API open for 60 seconds
(its default), but the API server (uvicorn) closes idle connections after 5 seconds
(its default; the image's start command does not change it). If the API closes a
connection at the moment the ALB sends a new request on it, the ALB answers 502.
AWS advises a keep-alive on the target longer than the ALB's idle timeout. This is
not proven: ALB access logs are not turned on, so the exact reason was not
recorded.

**Decision:** the fix is one start option for the API: raise uvicorn's
`--timeout-keep-alive` above 60 seconds in the `Dockerfile`'s `CMD`. That needs a
new API image, and this stage changed no application code, so it is recorded as a
follow-up for the next stage that rebuilds the image.

**Update (Stage 5):** the API image is now built with `--timeout-keep-alive 75`,
longer than the ALB's 60 seconds. In the Stage 5 session, CloudWatch counted
63,836 requests through the ALB, with 0 502s and no other 5xx. That fits the
explanation but does not prove it: before the fix, the rate was about one 502 in
55,000 requests across the Stage 4 session, so one clean session of similar size
could also be luck. Access logs would be the proof, and they stay off for cost
and simplicity.

**Takeaway:** one failure in tens of thousands is still worth explaining, and the
explanation should say how sure it is.

---

## 33. Grafana stays private, with no password in any command

**Status:** Anticipated, handled in advance (design decision, checked in the
Stage 4 session).

**Problem:** the documentation needs Grafana images, and Grafana has an admin
password. A public Grafana, or a password in a script or an image, would be a
leak.

**How it was handled:** I chose this design:

- Grafana and Prometheus have only cluster-internal addresses. They are reached
  through `kubectl port-forward` on 127.0.0.1, which needs admin access to the
  cluster.
- Visitors who are not signed in can view dashboards, read-only. So the capture
  tool needs no password.
- Terraform generates the admin password and stores it in a Secret; no command in
  the session read it.
- While checking the chart version, I found advisory GHSA-w924-56xw-8jfv:
  Grafana's dashboard loader, which by default reads dashboards from every
  namespace, could be made to send the admin credentials to an outside address.
  The fix is in a newer chart than the 93.3.0 tested on kind. The loader now reads
  only the `monitoring` namespace, which keeps that input under my control.

**Checked in the session:** every monitoring Service is internal only; the only
Ingress routes only the API's paths; a visitor who has not signed in cannot edit
or save, and the admin API and creating a dashboard both answer HTTP 403.

**Takeaway:** decide how a tool will be reached before installing it. Here,
"private and read-only" also meant the images could be made without handling a
password.

---

## 34. Smaller observations from Stage 4

- **Two webhook details were found on kind for free.** The Prometheus image has
  no shell or web client, so the scripts run queries with Prometheus's own
  `promtool` inside the pod. The Prometheus Operator refuses a bad rule with "is
  invalid ... could not parse expression", not "denied the request" as KEDA does.
  The webhook check matched the real text the first time on EKS.
- **The brokers' own metrics were several times the estimate.** About 24,000 series for
  3 brokers, against "a few thousand". Prometheus still used only about 335 MiB of
  its 2 GiB. The comment now gives the measured number.
- **KEDA's operator restarts once at startup.** It creates its certificates on
  first start and exits so that it restarts with them. One restart is normal.
- **The Grafana capture could crash instead of refusing.** Each retry waited
  longer, and the third wait went past the browser's own time limit. It was found
  with a stand-in page before the session. Now each retry adds a fixed amount and
  the time limit grows with it.
- **Windows PowerShell 5.1 mixed up the order of `remove.ps1`'s output** when it
  was saved to a file: kubectl's "No resources found" lines landed next to the
  wrong headings. The image shows only the "deleted" lines, and the checks were
  run again with the capture tool, which keeps the order.
- **A new API image was needed although the app had not changed.** Its tag is the
  last commit that changed the app (entry 27), and rewriting the history gave that
  commit a new ID. Building and pushing took 13 s.
- **Two images were remade for readability.** The alert table wrapped at 96
  characters and was re-rendered at 122 (like the Stage 2 Ingress image), and the
  API log image was captured again without PowerShell's line breaks.

---

## 35. The restart test looked for a checkpoint file Spark had already deleted

**Status:** Encountered (December 16, 2026, Stage 5 session, driver-restart
test).

**Problem:** to prove that a restarted Spark job continues from its checkpoint
instead of starting over, my test read the time of the checkpoint's
first file, `offsets/0`. It expected the time to stay the same after the
restart. But Spark keeps the files of only the last 100 batches. By then the
session was past batch 108, so `offsets/0` was gone and the test stopped:
reading it returned "Not Found". The offline test had run only 11 batches, so it
never got that far. The test stopped before it deleted the driver, so the
cluster was not affected. Its simulator had been started as separate processes,
so it kept sending pings. I stopped those two processes before the
next run.

**Fix:** the test now reads the checkpoint's `metadata` file. Spark writes it
once, when the query first starts, and never rewrites or deletes it. If the job
continues the checkpoint, its time stays the same; if the job started over, it
would be new.

**Takeaway:** a test of "the same as before" needs something that is known to
last. Batch files rotate; the query's metadata does not.

---

## 36. The restart test passed before the restart had happened

**Status:** Encountered (December 16, 2026, Stage 5 session, driver-restart
test, second run).

**Problem:** after the fix in entry 35, the test deleted the driver and waited
for two things: a batch newer than the last one before the deletion, and the
application state RUNNING. It finished at once and reported:

```text
Execution attempts (Spark Operator)       : 1 before, 1 after
Statistics resumed (first new batch) after: 0 s
```

Zero seconds is not believable for starting a new Java process. I
noticed this and checked the cluster instead of reporting a pass. The restart
had really happened: the operator had moved to attempt 2, the new driver pod
appeared 32 seconds after the deletion, and all 5 minutes still matched Citus.
But the test had measured the wrong moment. The old driver finished one more
batch (136) while it was shutting down, and the operator had not yet noticed the
driver was gone, so the state still said RUNNING.

**Fix:** the test now waits for three things together:

- a new execution attempt;
- a driver pod created after the deletion;
- a batch whose commit file on S3 is newer than that pod.

It reports the old driver's last batch, the new driver's first batch, and both
times. Three cases were added to the offline harness, which checks the scripts
with fake `aws` and `kubectl` commands and now has 18. The third run showed
RUNNING → PENDING_RERUN → RUNNING, attempt 2 → 3, batch 205 → 206, a new driver
pod after 31 s and its first batch after 76 s. Those are the numbers in
[the results](aws-results.md#test-b-driver-restart).

**Takeaway:** "it worked" and "the test measured it" are separate claims. A
result that is too good, like 0 seconds, is a reason to look closer.

---

## 37. A kubectl warning stopped `deploy.ps1`

**Status:** Encountered (December 16, 2026, Stage 5 session, deploy).

**Problem:** to save a copy of its output, the first run of `deploy.ps1` was
started with PowerShell's `*>&1`, which sends every output stream to one file.
At step 8, kubectl printed KEDA's harmless `PollingInterval` warning (entry 31)
on its error stream. Windows PowerShell 5.1 turns each such line into an error
record when the stream is redirected this way. The script stops on any error, so
it stopped, before any of the Stage 5 steps (Redis, Spark) had run.

**Fix:** no change to the script. Following the session rules, I
stopped instead of retrying, then ran it again in a way that redirects
outside PowerShell:
`cmd /c "powershell -File deploy.ps1 > file 2>&1"`. kubectl's error stream then
goes straight to the file. The steps already done were applied again with no
changes. Every later script run in the session was started this way.

**Takeaway:** in Windows PowerShell 5.1, how you capture a script's output can
change whether it fails. Capture outside the shell that runs the script.

---

## 38. The placeholder check matched Python's `__name__`

**Status:** Encountered (December 16, 2026, Stage 5 session, deploy, second
run).

**Problem:** the scripts fill in values such as `__ECR_REGISTRY__` before
applying a manifest. Then they stop if any `__WORD__` is left, so that a missing
value can never reach the cluster. The new Pod Identity check puts a small
Python script into a ConfigMap, and that script ends with
`if __name__ == "__main__":`. The check failed with:

```text
A placeholder was not filled in: __name__
```

The pattern looked only for capital letters. But PowerShell's `-match` ignores
case, so it matched `__name__` too. The offline checks rendered every overlay but
did not run this guard on the rendered Pod Identity check, so this was missed.

**Fix:** I stopped and changed `-match` to
`-cmatch` (the case-sensitive version) in `spark-s3-check.ps1` and
`deploy.ps1`. The third deploy run succeeded.

**Takeaway:** in PowerShell, `-match`, `-eq` and `-like` ignore case unless you
use the `c` versions. A check that is meant to be strict should say so.

---

## 39. The Spark checkpoint moved from a shared disk to S3

**Status:** Anticipated, handled in advance (readiness review must-fix 3;
checked in the Stage 5 session).

**Problem:** on kind, the Spark driver and executor shared one ReadWriteOnce
volume for the checkpoint. On EBS, a volume can be attached to only one node at
a time. If the two pods land on different nodes, the second fails with a
"Multi-Attach" error.

**How it was handled:** I chose this design:

- **The checkpoint is on S3.** It lives under a new prefix for each session,
  `checkpoints/live-stats/session-<random id>/`, in a data bucket that stays
  between sessions. Kafka is new in every session, so an old checkpoint's Kafka
  positions would mean nothing. A fresh prefix avoids reading one by mistake.
- **No access keys.** The Spark service account gets AWS credentials through
  Pod Identity. Hadoop's S3 client reads them from the pod's credentials
  endpoint.
- **Least privilege.** The role may list only inside its session's prefix, and
  read, write and delete only there. A first draft also allowed listing the
  folders above it. A run against a local S3 emulator showed Spark does not need
  that, so it was removed.
- **No half-written files.** S3 has no rename. So Spark uses the checkpoint
  writer from `spark-hadoop-cloud`, which either finishes a file or abandons it,
  instead of writing a temporary file and renaming it.
- **Cleanup.** `remove.ps1` deletes the session's prefix and checks that 0
  objects are left. A 3-day lifecycle rule deletes anything left by mistake.

**Checked:**

- **Before the session,** inside the built Spark image against a local Kafka,
  Redis and S3 emulator, the job matched 8 of 8 cell-minutes. It then continued
  from its checkpoint after being killed (batches 0 to 10, no gap). The MinIO
  images could not be pulled, so the emulator was moto. moto does not evaluate
  the `s3:prefix` condition the refusal relies on, so the "access denied" half
  could only be shown on AWS (corrected in entry 47).
- **In the session,** the Pod Identity check passed, including the denial, and
  the restart test continued from S3 (entry 36).

**Takeaway:** state that must survive a pod restart does not have to live on a
disk. Here object storage removed the disk problem and the cleanup step at the
same time.

---

## 40. Spark's jars are in the image, and its pods reserve half a CPU

**Status:** Anticipated, handled in advance (readiness review should-fix 4 and
6; checked in the Stage 5 session).

**Problem:** on kind, every start of the Spark job downloaded its Kafka and S3
libraries (jars) from Maven Central. A restart then depends on the internet and
on Maven being up. And each Spark pod reserved a full CPU, which on 3 nodes
leaves little room next to Kafka, Citus and monitoring.

**How it was handled:**

- **Jars.** `Dockerfile.streaming` downloads the 7 jars once, at build time,
  and checks each against a pinned SHA-256. The build fails if any file
  differs. The image runs as a non-root user (uid 185) on a Java 21 runtime
  image, not a full JDK. Before the session, I ran the offline test
  inside this image, to check permissions as the non-root
  user. The image rebuilt from the commit had the same 16 file layers as the
  tested one.
- **CPU.** The driver and the executor each reserve 0.5 CPU but still run 1
  Spark core, and can use more CPU when the node has it spare. All requests
  together come to about 9.5 of the 11.8 CPUs on 3 nodes (an estimate from the
  manifests). The plan was to add a fourth node only if a Spark pod could not
  be placed. It was not needed.

**Cost of the choice:** the Spark image is about 1.07 GB compressed. Pushing it
took 102 s, once, before the apply. After that, the nodes pull it from ECR, not
from my computer.

**Takeaway:** download at build time and check the checksums. A restart should
need nothing from the internet.

---

## 41. Smaller observations from Stage 5

- **`--query KeyCount` printed "None".** For a prefix with many objects, the AWS
  CLI fetches several pages, and `KeyCount` then came out as "None" instead of a
  number. I found this while preparing the teardown, before
  `remove.ps1` ran. `remove.ps1` and the runbook now count with
  `aws s3 ls --recursive --summarize` ("Total Objects"). That command exits with
  code 1 when the prefix is empty, which the scripts accept.
- **`aws s3 ls` prints local time.** The first checkpoint image showed the
  computer's time zone. It was captured again with `TZ=UTC`, so every time in
  the docs is UTC.
- **The browser capture works only from PowerShell.** Headless Edge exited at
  once when started from Git Bash. Running the capture tools from PowerShell
  fixed it.
- **A wide word shifted a table row.** In the restart image, `PENDING_RERUN` is
  wider than its column, so those rows are shifted. The image shows the real
  output; the script's column is now wider.
- **Double quotes did not survive the capture tool.** The capture tool runs a
  command in a new PowerShell. A command with double quotes inside it failed
  there twice and rendered nothing. Single quotes, with backticks around the
  JSON query's text values, fixed it.
- **The Spark Operator was used one Kubernetes version beyond its tests.**
  Version 2.6.0 is tested on Kubernetes 1.32 to 1.35; here it ran on 1.36. Its
  webhook, the job's submissions and both restarts worked.

---

## 42. Spark's executors started without their JVM options

**Status:** Encountered (December 16, 2026, Stage 6 session, test b, first run).

**Problem:** the backfill job failed on AWS. Its executors stopped with
`java.lang.reflect.InaccessibleObjectException`, thrown by Arrow's memory code.
Iceberg's fast (vectorized) Parquet reader uses Arrow, and on Java 21 Arrow needs
the JVM option `--add-opens=java.base/java.nio=ALL-UNNAMED`. Spark sets that option
for the executors, but it hands executor JVM options to the executor pod as
environment variables (`SPARK_JAVA_OPT_0`, `_1`, ...). Spark's own image has a
start script that adds them to the `java` command. Mine, `streaming/entrypoint.sh`,
did not. The driver was fine, because its options reach it another way.

**Why it was not found before:** the offline run started Spark with
`--master local[2]`, where the executors run inside the driver's JVM, so no
separate executor was ever started. Stage 5's live-statistics job did run
separate executors on EKS, but it never reads Iceberg, so the missing option made
no difference there.

**Fix:** I stopped, found the cause and made one
fix. The entrypoint now reads every `SPARK_JAVA_OPT_<n>` in numeric order and passes
them to `java` before the memory settings, as Spark's own image does. It was
tested locally with a stand-in `java` (order, a value with spaces, no options), then
committed, rebuilt, pushed and deployed. On the cluster, the executors' command
lines then showed the option, and test b passed.

**Takeaway:** a custom container entrypoint takes over every job of the one it
replaces, including ones nobody wrote down. Test the jobs in the layout they will
run in, with separate executors.

---

## 43. Changing a running pod's image killed the permission check

**Status:** Encountered (December 16, 2026, Stage 6 session, deploy, second run).

**Problem:** after the new Spark image (entry 42), `deploy.ps1` ran again. Its step 4
applies the lake-query pod, a helper pod with the Spark image, and runs the
permission check inside it. The pod already existed, so applying it with the new
image changed the running pod in place: Kubernetes restarted its container with the
new image, and the check running inside was killed (exit code 137). The script then
reported:

```text
The lake permission check failed (see above). Nothing else was deployed
```

That message was misleading: the permissions were fine, the check had simply been
stopped.

**Fix:** I stopped and made two changes to
`deploy.ps1`. Step 4 now deletes the lake-query pod first and waits until it is
gone. And it tells the two cases apart: if the check prints no `RESULT:` line, the
script says the check did not finish (with its exit code), not that permissions
failed. The third run passed.

**Takeaway:** for a pod you run commands in, recreate it rather than change it. And
an error message should say what was seen, not what it probably means.

---

## 44. Input piped into `kubectl exec` arrived empty

**Status:** Encountered (December 16, 2026, Stage 6 session, test c three times,
test d once).

**Problem:** test c stopped three times with:

```text
No busy cells found for the late pings.
```

To pick the cells for its late pings, the test reads the live statistics from Redis.
It sent a small Lua script to `redis-cli` by piping it into `kubectl exec -i`.
Checked by hand, Redis held the statistics and the live job was fully caught up,
yet inside the test the export returned no rows: the script had arrived empty. Test
d then failed the same way: the trigger's settings, also piped into
`kubectl exec -i`, arrived empty and `airflow dags trigger` exited with code 1.
The test's other piped command (SQL into `psql`) worked throughout. Why the input
arrived empty only in these runs, in Windows PowerShell 5.1, was not pinned down.

**Fix:** the input no longer goes through standard input. The scripts encode it as
base64 and pass it as an argument; the pod decodes it (`base64 -d`). Test c passed
on the next run, and test d too. While finding this, I started the DAG
once by hand to check the trigger; that run also succeeded and is the extra run in
the Airflow image.

**Takeaway:** in Windows PowerShell 5.1, piping text into a native command is
fragile. For small inputs, an argument is simpler and can be checked.

---

## 45. Switching on a scheduled DAG starts a run at once

**Status:** Caught before it happened (December 16, 2026, offline Airflow run
before the session).

**Problem:** the nightly DAG has the schedule `0 2 * * *` and `catchup=False`. In
the offline run, switching the DAG on started a run immediately, for the most recent
02:00. `catchup=False` stops Airflow from running every missed night, but it still
runs the latest one. On EKS that would have started an unplanned batch at deploy
time. And the cluster lives about two hours a session, so a real 02:00 run would
never come.

**Fix:** I made the DAG manual-only on EKS: the
DAG reads `GEOPULSE_BATCH_SCHEDULE` and has no schedule when it is `none`, which
`airflow.yaml` sets. Elsewhere the default is still `0 2 * * *`. On EKS the DAG is
on from the start and runs only when triggered (test d).

**Takeaway:** "no catch-up" does not mean "nothing runs when switched on". Decide
what a schedule should do on a cluster that is never up at that time.

---

## 46. Comments in job templates are not just comments

**Status:** Caught before it happened (December 16, 2026, offline checks before the
session).

**Problem:** two comments would have broken a job:

- **Jinja reads comments.** Airflow fills in the batch job's SparkApplication file
  with Jinja before submitting it. A YAML comment in it showed an example with
  `{{ ... }}`. YAML ignores comments, but Jinja runs first and does not, so the
  offline Airflow run failed to render the file.
- **The placeholder check reads comments.** `deploy.ps1` stops if any
  `__WORD__` is left after it fills in values (entry 38). A comment in a job file
  mentioned the placeholder style with such a word, which would have stopped the
  deploy. A reference check I ran over all Stage 6 files found it.

**Fix:** both comments were reworded. The files now contain `{{ ... }}` only where
Airflow is meant to fill in a value.

**Takeaway:** a file that is a template for some tool is code for that tool,
comments included.

---

## 47. The emulator could not prove the refusals

**Status:** Caught before it happened (December 16, 2026, offline run before the
session; proven on AWS in the session).

**Problem:** offline, the lake ran against moto, an emulator of S3, Glue and IAM.
moto does apply IAM policies, so it refused creating a Glue database and writing
outside the session's lake. But it does not evaluate everything AWS does:

- it ignores `s3:prefix` conditions, so it allowed listing `lake/` and the live
  job's checkpoints;
- it ignores Glue resource ARNs, so it allowed listing another database's tables;
- it checks bulk deletes (`DeleteObjects`) against the bucket, not against each
  key as AWS does. So with the real policy, Iceberg's deletes were refused and,
  without an error, nothing was deleted: snapshot expiry and `DROP TABLE ... PURGE`
  reported success and left every file.

**Fix:**

- For the offline run only, the emulator's policy was adjusted for the bulk-delete
  difference; the real policy is unchanged.
- The permission check now counts the files left at the table's location after
  `DROP TABLE ... PURGE` and fails if any remain, so a refused delete can no longer
  pass silently. On AWS it went from 5 files to 0.
- The three refusals moto could not show were proven on AWS: all 5 refusals in the
  permission check were "access denied".

**Correction to Stage 5:** entry 39 first said moto "does not enforce IAM". More
exactly, it does enforce IAM policies, but not the `s3:prefix` condition that Stage
5's refusal relies on, so only AWS could show it. The conclusion was right; the
reason was not precise. Entry 39 now says this.

**Takeaway:** an emulator shows what works, much less what is refused. Make each
check count its result (files left, objects listed), and prove the refusals on the
real service.

---

## 48. The lake moved from MinIO keys to Glue and Pod Identity

**Status:** Anticipated, handled in advance (readiness review must-fix 4, 5, 6 and
7; checked in the Stage 6 session).

**Problem:** the kind lake code had never run, and it was written for MinIO:

- `lake_session.py` always set a MinIO endpoint, path-style access and static keys
  (must-fix 4);
- Iceberg used its file-based (Hadoop) catalog, which needs an atomic rename to
  commit safely; S3 has no rename (must-fix 5);
- the jobs read static MinIO credentials (must-fix 6);
- the bucket name `geopulse` was written into the manifests (must-fix 7).

**How it was handled:** I chose this design:

- **Catalog by configuration.** `LAKE_CATALOG=glue` on EKS: the AWS Glue Data
  Catalog, with Iceberg's own S3 file client, no endpoint and no keys. `hadoop`
  with a MinIO endpoint stays for kind.
- **One Glue database,** `geopulse_analytics`, created and destroyed by Terraform.
- **Pod Identity.** The lake's service account may use that database and its
  tables, and read, write and delete only under `lake/session-<random id>/` and the
  archiver's checkpoint prefix.
- **A fresh lake every session.** Kafka is new each session, so an old lake's Kafka
  offsets would not match it. `remove.ps1` deletes the files, the destroy deletes the
  database, and a 3-day lifecycle rule catches anything missed.
- **No fixed names.** The bucket and prefixes come from Terraform outputs and are
  filled in by `deploy.ps1`.
- **Libraries in the image.** Iceberg 1.12.0 and the AWS SDK bundle are pinned and
  checksummed in the Spark image, as in entry 40.

**Checked:** offline, all jobs ran end to end against the emulator (with entry
47's limits). On AWS, the permission check passed (3 allowed checks, 5 refusals), the
archiver lost nothing across a driver restart, and the batch matched Citus in 867 of
867 cell-minutes.

**Cost of the choice:** the Spark image grew from about 1.07 to 1.25 GB compressed.

**Takeaway:** "works with MinIO" is not "works with S3". The catalog, the
credentials and the names each had to change.

---

## 49. Airflow, the archiver's trigger and snapshot expiry

**Status:** Anticipated, handled in advance (readiness review must-fix 12 and
should-fix 7 and 9; checked in the Stage 6 session).

**Problem:**

- Airflow was set to the SequentialExecutor, which Airflow 3 no longer has
  (must-fix 12).
- The DAG read a SparkApplication file baked into the Airflow image, so every job
  change meant a new image; and nothing said how Airflow should be updated without
  two copies running (should-fix 9).
- The archiver had no trigger, so it committed as fast as it could, each commit
  adding small files and a snapshot; and nothing ever expired old snapshots
  (should-fix 7).

**How it was handled:** I chose this setup:

- **Airflow 3.1.3, one pod:** the API server, the scheduler and the DAG processor
  as three containers, LocalExecutor, and SQLite on a 2 GiB gp3 volume. Not a
  production layout (that would be PostgreSQL and separate deployments), but the
  smallest that runs Airflow 3 properly. SQLite allows one writer at a time, so
  parallelism is 2, one replica, and the Recreate strategy, so an update never runs
  two schedulers on one file.
- **Job templates in a ConfigMap,** rendered by `deploy.ps1` with the session's
  image and names. The Airflow image holds only the DAG and the web server settings.
- **The archiver commits once a minute.**
- **A maintenance job expires snapshots** older than a cut-off, keeping at least
  the newest 5, and the nightly DAG runs it after the batch.
- **No password anywhere:** Terraform generates the Airflow secrets. The UI image
  was taken through `kubectl port-forward` on 127.0.0.1 as a read-only user.

**Checked:** in the session, the DAG run succeeded (batch, then expiry) in 202 s,
and the expiry test took `raw_pings` from 39 snapshots to 5 with the rows unchanged.

**Takeaway:** a scheduler on one SQLite file is fine for one user, as long as there
is never a second scheduler.

---

## 50. Smaller observations from Stage 6

- **A fourth node.** The lake jobs and Airflow run next to Stage 5's workload, so
  the cluster had 4 nodes (16 of the 20 on-demand vCPUs in the quota).
- **Two display bugs in the test script.** Test b's snapshot list printed
  "System.Object[]" (PowerShell turned a list into text the wrong way), and test e
  read only the last 400 lines of the job's log, which missed the `raw_pings`
  line. Both are fixed, and both tests were run again for the images; they passed
  again.
- **Airflow's UI showed local time.** A trial capture before the session showed the
  computer's time zone. The capture tool now sets the UI to UTC while it takes the image.
- **A failed capture left nothing to read.** The capture tool now keeps the full
  output of a failing command, outside the repository and not printed, so the
  failure can be read without running it again.
- **The late-ping step waits.** The live statistics for a minute can still be
  arriving when test c picks its cells, so the step now tries up to 4 times, 15 s
  apart.

---

## 51. The test script could not reach Prometheus on EKS

**Status:** Encountered (December 16, 2026, Stage 7 session, first ladder run).

**Problem:** the ladder stopped in its first check, before sending anything:

```text
Prometheus query failed (exit code 1).
```

The script read Prometheus through the Kubernetes API server's proxy
(`kubectl get --raw .../services/...prometheus:9090/proxy/...`), which needs no
port-forward. On kind that works. On EKS the API server runs in AWS's own network, and
to proxy a request it must reach the Prometheus pod on port 9090. The node security
group lets the control plane reach the nodes only on 443, 10250 and the webhook ports
(the runbook explains these), so the request never got through.

**Why it was not found before:** the dry run used kind, where the API server sits next
to the pods with no security group in between.

**Fix:** I stopped, found the cause, tested a fix and applied it as
the session's one in-session fix. The script now runs each query with `promtool`
inside the Prometheus pod through `kubectl exec`, which goes through the kubelet's
port 10250, already open. Every query the ladder uses was checked on EKS and on kind
first (read-only), then the ladder ran. No AWS change was needed.

**Takeaway:** "works through the API server" depends on which ports the control
plane may use to reach the nodes. On EKS, prefer paths through the kubelet
(`exec`, `port-forward`) or open the port on purpose.

---

## 52. The health check turned an overloaded API into a restarting one

**Status:** Encountered (December 16, 2026, Stage 7 session, ladder step 1,000/s).

**Problem:** at 1,000 pings per second both API pods were at about 0.9 CPU core,
the most one Python process can use. Requests waited in the process, and the
health check (`/livez`, every 10 s, 3 s timeout, 3 failures) waited with them. The
check failed, and Kubernetes restarted both containers, 3 and 4 times, cutting the
requests in flight. 23.7 % of the pings failed, k6's p95 hit its 5 s timeout, and k6
could not even send 15,649 pings because all its virtual users were waiting.

**What it showed:** the API was the first limit, at between 750 and 1,000 pings per
second with 2 pods (entry 54). With 4 pods the same rate had 0 errors and 0 restarts.

**Not changed in this stage:** the probes and the API's layout are as before. A
liveness check that fails because the process is busy, not because it is broken,
makes overload worse; and one process per pod caps each pod at about one core. See
[What I'd do next](#what-id-do-next).

**Takeaway:** a liveness probe should catch a stuck process, not a busy one. Under
overload, restarts turn slow answers into failed ones.

---

## 53. The autoscaler removed writers in the middle of the overload

**Status:** Encountered (December 16, 2026, Stage 7 session, ladder step 1,000/s).

**Problem:** during the 1,000 step, KEDA scaled the writers from 6 down to 4 and then
2 (23:56:56 and 23:57:11), and back to 6 at 23:57:26. The writers had kept the backlog
low since about 23:53, and KEDA's scale-down waits 5 minutes after the last high
reading; that time ran out just as the API was failing and fewer pings arrived.
Pings then piled up again. Each change also makes Kafka hand the 6 partitions out
again, which pauses the writers briefly. The backlog that "grew" at the end of the
step came from this, not from writers that were too slow.

**Why it matters for the result:** the step had already failed on the API's errors, so
the verdict is the same. But the backlog number alone would have blamed the writers.
The evidence that they were not the limit: each used about 0.1 to 0.27 core, and at
750 per second 6 of them stored 800 per second.

**Takeaway:** scaling on backlog alone can remove consumers just as the load changes
shape. When a test fails on more than one rule, read the events before naming the
bottleneck.

---

## 54. The follow-up changed from writer batching to more API pods

**Status:** Decision (December 16, 2026, Stage 7 session).

**Problem:** before the session, the plan predicted the writers would break first, at
about 930 pings per second (Stage 4's measurement), and I chose writer batching for the
one follow-up: one database insert and one offset commit per batch of up to 500 pings
instead of one per ping. I built it with tests (an invalid ping in a batch
goes to the dead-letter topic without failing the others, and a ping repeated in one
batch is stored once), and it was in the deployed image, switched off. But the ladder
showed the API failing first (entry 52), so a batching run at 1,000 per second would
most likely have failed again on the same errors.

**Decision:** I weighed the evidence and the options, and chose to change
only the part that failed: 4 API pods instead of 2. The script gained a `-Change
ApiReplicas` option for this and put the API back to 2 pods afterwards.

**Result:** 1,000 pings per second accepted with 0 errors (p95 52 ms), and the writers
became the limit at about 980 per second (6 writers, the most the topic's 6 partitions
allow). Batching targets exactly that limit, but it has not run on EKS.

**Takeaway:** decide the follow-up from the evidence, not from the plan's prediction.

---

## 55. k6 moved off the laptop onto its own Spot node

**Status:** Anticipated, handled in advance (readiness review should-fix 10; checked in
the Stage 7 session).

**Problem:** every earlier load result came from k6 or the simulator running on the
same laptop as the system, or sending across the internet through the ALB. Either
way, the number partly measured the laptop.

**How it was handled:** I chose this setup:

- **A separate node group** for the load generator: one c6i.xlarge, Spot, 0 nodes
  except during a test. A taint keeps every other pod off it. Terraform ignores later
  size changes (entry 8), so the script scales it with the AWS CLI, and `remove.ps1`
  reports any node still running.
- **k6 as a Kubernetes Job on that node,** sending to the API's Service inside the
  cluster. The ALB is not in the path, so the result is GeoPulse's own limit.
- **Fixed vehicle IDs and sequence numbers,** and a log line for every failed request,
  so the zero-loss check can look up every ping by key.
- **Checked offline first:** against a local web server, k6 sent 3,000 pings per
  second with about 1.1 cores, so one 4-vCPU node is enough.

**Checked:** the node was Ready 49 s after scaling. At 1,000 per second k6 used at most
0.33 core and its node 11 % CPU, so the load generator was never the limit.

**Takeaway:** put the load generator next to the system but not on it, and prove it
had room to spare.

---

## 56. Smaller observations from Stage 7

- **A list argument became one number (caught before AWS).** In the kind dry run,
  `-Rates 20,40` passed through `powershell -File` arrived as the number 2040, and
  kind got a 2,040-per-second burst for 30 s (it recovered). The stop rules all fired
  as they should. `-Rates` is now a comma-separated text.
- **The Spot node was replaced during the session.** Grafana's node legend shows two
  addresses for the load generator: one until about 00:05, another after. The group
  allows one node, so one replaced the other between the ladder and the follow-up.
  Whether it was a Spot interruption or EKS's capacity rebalancing was not checked
  before the destroy. Nothing was running on it then.
- **The API used more CPU per ping on EKS than on kind.** About 2 ms of CPU per ping
  at 750 per second (1.58 cores for 2 pods), against about 0.9 ms locally at 700 per
  second (0.65 core for 1). Not investigated; the laptop's faster cores and the
  tracing export are candidates.
- **Kubernetes merges repeated events.** The event list shows each API pod's last
  restart only; the restart counts (3 and 4) came from the pods themselves.
- **The capture tool refused two things, rightly.** A Grafana range ending in the
  future (entry 29) and an AWS command whose output PowerShell had wrapped as CLIXML.
  The AWS checks were run through `cmd` into a plain file instead.

---

## Anticipated, not yet encountered (from the readiness review)

These were predicted before any AWS work. Items marked "handled" were solved in
the stage named; the rest belong to later stages and have not been tested yet.

- Custom images exist only in kind; they must be pushed to ECR. *Handled in
  Stage 2 for the API image (see entry 15).*
- Manifests use the kind `standard` StorageClass; PVCs without a class relied on
  a default. *Handled in Stage 2 for Citus: the overlay sets `gp3`.*
- Spark driver and executors share one ReadWriteOnce checkpoint volume, which
  fails with Multi-Attach on EBS when they land on different nodes. *Handled in
  Stage 5: the checkpoint is on S3, with no volume (entry 39).*
- The final configuration (Kafka mode, Citus secret) is reached by kubectl
  patches in scripts, not manifests. *Handled in Stage 3: the API in Kafka mode
  and the writer on the Citus Secret are plain manifests (kustomize overlays).*
- Secrets are created only by Windows scripts. *Handled in Stage 2 for the
  Citus secret: Terraform generates the password and creates the Secret.*
- No Ingress or load balancer exists for the API. *Handled in Stage 2: an
  Ingress creates an internet-facing ALB, open only to one IP address.*
- Kafka and Citus disks are too small for load tests. *Handled: Citus and Kafka use
  20 GiB volumes, and the `pings` topic has a size limit (about 10.5 GiB per
  broker at most). Stage 7 accepted about 590,000 pings, an estimated 0.2 GB per
  broker, so the disks were far from full (estimated, not measured).*
- The load generator shares a machine with the system it measures. *Handled in
  Stage 7: k6 runs on its own Spot node inside the cluster (entry 55).*
- StatefulSet PVCs and Strimzi `deleteClaim: false` would leak EBS volumes at
  teardown. *Handled in Stage 2 for Citus and in Stage 3 for Kafka:
  `remove.ps1` deletes the claims in both namespaces and waits until no volumes
  remain; the leftover checks found none (entry 26).*
- Anonymous Docker Hub pulls through one NAT IP may hit rate limits.

---

## Common questions

**Your first EKS apply failed after 50 minutes. What did you do?**
I did not retry. I read the error (the account's Free plan blocked
m5.xlarge), listed what had been created, destroyed it (67 resources) and
upgraded the account. Before the next apply I added dry-run launch checks and a
vCPU quota check.

**How do you know an apply will work before you run it?**
`terraform plan` checks configuration, not account limits. Before applying, I
check the account plan, run `run-instances --dry-run` for each instance type,
and read the vCPU quotas. The quota check caught a 5-vCPU limit that the dry run
missed. I chose the new limits (20 on-demand, 8 Spot) and ran the test with one
node while the increase was pending.

**How do you control cost on a cluster you rebuild every session?**
Everything is in Terraform and destroyed at the end of each session. Only the
state bucket and budget alerts stay. Paid extras that outlive a cluster, such as
KMS keys and log groups, are turned off. After every destroy, I run
the leftover checks from the runbook (clusters, instances, volumes, load
balancers, NAT gateways, IPs, log groups, VPCs, registries) and review the
results. The Stage 1 test session cost an estimated $0.19; the Stage 2 session
with the app running (42 minutes) about $0.40; the Stage 3 session with Kafka
and four tests (58 minutes) about $0.75; the Stage 4 session with autoscaling,
monitoring and five tests (81 minutes) about $1.05; the Stage 5 streaming session
(88 minutes) about $1.20; the Stage 6 data-lake session with 4 nodes (133 minutes)
about $2.30; the Stage 7 load-test session (91 minutes, plus a Spot node for about
55) about $1.65. Cost Explorer's figures for December 14 and 15 (Stages 1 to 3) came to
$1.53 of usage against about $1.90 estimated, and all five days from December 14 to 18
(the seven stages plus the upgrade 1 sessions) to $7.27 against about $8.45, all of it
covered by credits (see [aws-results.md](aws-results.md#billed-cost)).

**Tell me about a mistake.**
A failed cluster stayed up for almost three hours. The destroy plan was ready
and the uptime had been reported, but my approval came about three hours later.
The cost was small (about $0.43), but the same delay on a working 2-node cluster
costs about $13 per day. The lesson: decide on a failed cluster immediately.

**Why one Availability Zone?**
I chose it for cost and simplicity in a learning environment: no cross-AZ data
charges, and EBS volumes are zonal anyway. EKS still requires two zones of
subnets, so the VPC has two, but nodes and disks use one. The trade-off is that a
zone outage stops everything.

**Why Pod Identity instead of IRSA?**
The readiness review recommended it and I chose it: it needs no per-cluster OIDC
provider, which suits a cluster recreated every session. It is used by the EBS
CSI driver and, since Stage 2, the AWS Load Balancer Controller. Both worked:
volumes were created and the ALB came up. Since Stages 5 and 6 the Spark jobs use
it too, to reach S3 and Glue without any access keys.

**Why Kubernetes 1.36?**
I chose it when writing the Terraform: KEDA
2.21.1 is tested on 1.34–1.36, and 1.36 is in standard support until August
2027. 1.37 was the default but outside KEDA's tested range.

**How do you keep secrets out of Git in a Terraform project?**
Variable files, backend settings, state, plan files and kubeconfig are
git-ignored; only `.example` files are committed. When a plan file name slipped
past the ignore rules, I asked for the rule to become a pattern (`tfplan*`).

**How were the images in these docs made?**
None of the images are hand-taken screenshots.
A small tool in `tools/docs-capture/` renders real terminal output, or a headless
browser capture, into an image after replacing private values (account ID, IP
addresses, resource IDs, user and computer names). If anything private-looking
is left, it writes nothing. Each image says how it was made and when. Entry 21
describes the one time the check missed something, and how that was fixed.

**How do you know no pings were lost when the writer was down?**
I asked for exact numbers, not totals. The simulator records each vehicle's last
sequence number, so the test knows exactly which (vehicle, sequence number) pairs
a run sent. After the outage it looks up exactly those pairs in Citus. In the
Stage 3 test, 600 pings were accepted while the writer was stopped, the backlog in
Kafka reached 600 while Citus stayed flat, and 21 seconds after the restart all
600 pairs were in Citus once each. Duplicates cannot be stored at all because of a
unique index, so that part proves less than it sounds (entry 25).

**What happens if a Kafka broker dies?**
I tested it by deleting the broker that led a busy partition while 10 vehicles
were sending. Leadership moved to another broker, no request failed, the broker
came back in 29 seconds on the same disk, and all 900 pings reached Citus. Each
message is stored on three brokers, and a write only needs two, so one broker can
be lost without losing data or stopping writes. With 2 nodes, two brokers would
share a node, which is why I chose 3 nodes.

**How do you know the autoscaler works?**
The test pauses it with no writer running, so pings pile up in Kafka, then
switches it back on and records the writer count, the backlog and the Citus row
count as it goes (every 10 seconds while the backlog drains). With 12,000 waiting pings it went to 5 writers, not 6.
The run's own numbers show why: Kubernetes adds at most 4 pods
per check, and the writers were about 3 times faster than estimated, so the
backlog was nearly gone by the next check (entry 30). I then ran it with
36,000 pings, after writing a prediction of each step. It went 1 → 5 → 6 as
predicted, stored all 36,000 in 67 seconds with 0 lost, and went back to 1 writer
5 minutes later.

**How do you know the data lake has every ping?**
The test compares keys, not totals. Each ping is identified by its vehicle and
sequence number, in Citus and in the lake. Every lake row also keeps the Kafka
partition and offset it came from, so a message stored twice would show up. In the
Stage 6 test, 18,000 pings went in, and the comparison found 0 missing, 0 extra and
0 stored twice, even though the archiver's driver was deleted in the middle. Then
the batch job, run over the lake, matched Citus in 867 of 867 cell-minutes. The live
statistics differed from it in exactly 3, the cells where the test had sent late
pings on purpose, by exactly those pings.

**How much load does GeoPulse take on EKS?**
I asked for a ladder with stop rules written down before the run, and k6 on its own
node so the laptop was out of the measurement (entry 55). With 2 API pods it took 750
pings per second with 0 errors. At 1,000 the API's two Python processes ran out of
CPU and the health check restarted them (entry 52). The follow-up changed only that,
to 4 API pods: 1,000 per second with 0 errors, and the writers became the limit at
about 980 per second. At one ping per vehicle per second that is about 980 vehicles,
about 10 % of the 10,000-vehicle target. Every accepted ping in the two steps checked
(315,002) was in Citus exactly once.

---

## What I'd do next

GeoPulse on EKS is a learning setup, built and destroyed each session. These are the
next steps, in the order I would take them. [The upgrade plan](upgrade-1.md) develops
them further, with goals, evidence and an order of work:

- **Scale the ingest path towards 10,000 vehicles.** Run the writers in batch mode on
  EKS (built and tested, entry 54); give the `pings` topic more partitions so more
  than 6 writers can share it; run several API worker processes per pod or scale the
  API on CPU; and loosen the API's liveness check so a busy pod is not restarted
  (entry 52). Then run the ladder again above 1,000 per second.
- **Tune the writer autoscaler** so it does not remove writers while the load is
  changing (entry 53), for example by scaling on the incoming rate as well as the
  backlog.
- **Multiple Availability Zones.** Nodes and volumes are in one zone to save cost; a
  zone outage stops everything. Spread the nodes, Kafka brokers and Citus over three.
- **TLS and a domain.** The ALB serves plain HTTP to one IP address. Add a domain, an
  ACM certificate and HTTPS only.
- **Secrets Manager.** Passwords are generated by Terraform and kept in Kubernetes
  Secrets and the Terraform state. Move them to AWS Secrets Manager and read them into
  the pods from there.
- **CI.** Run the unit tests, `terraform validate`, the kustomize builds, the
  PowerShell parse check and the capture tool's self-test on every push.
- **Update the kind Airflow.** The EKS Airflow uses job templates from a ConfigMap; the
  kind manifests do not yet (see [Phase 7 in the local setup](local-setup.md#phase-7-data-lake-and-batch-analytics)).
- **Make the scripts stderr-safe.** `deploy.ps1` and `remove.ps1` must be run through
  `cmd` with the output redirected there, because in Windows PowerShell 5.1 a native
  tool's warning on stderr can stop them (entry 37). Fixing that in the scripts would
  let them run directly.

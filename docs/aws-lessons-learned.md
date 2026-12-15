# GeoPulse on AWS: lessons learned

Problems and decisions from moving GeoPulse from a local kind cluster to Amazon
EKS, and what each one taught. Measured results are in
[aws-results.md](aws-results.md). For the local phases, see
[problems-solutions.md](problems-solutions.md).

**How this work was done:** I used Claude Code (an AI coding assistant) for this
migration. I made the decisions (region, single-AZ layout, create-and-destroy per
session, Pod Identity, instance sizes, quota values, what to expose) and approved
every plan, apply and destroy before it ran. Claude Code ran most of the commands,
wrote most of the Terraform and scripts, and proposed the checks described here.
"We" below means the two together.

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

**Why it happened:** the workflow requires my explicit approval before any
destroy, which is correct. The request for approval stated the uptime (about 51
minutes) and the hourly cost, but I did not see it until about three hours later.
A message in a chat window is not an alert.

**How we found it:** comparing the destroy start time with the time the destroy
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

## Anticipated, not yet encountered (from the readiness review)

These were predicted before any AWS work. Items marked "handled in Stage 2" were
solved for the core app; the rest belong to later stages and have not been
tested yet.

- Custom images exist only in kind; they must be pushed to ECR. *Handled in
  Stage 2 for the API image (see entry 15).*
- Manifests use the kind `standard` StorageClass; PVCs without a class relied on
  a default. *Handled in Stage 2 for Citus: the overlay sets `gp3`.*
- Spark driver and executors share one ReadWriteOnce checkpoint volume, which
  fails with Multi-Attach on EBS when they land on different nodes.
- The final configuration (Kafka mode, Citus secret) is reached by kubectl
  patches in scripts, not manifests.
- Secrets are created only by Windows scripts. *Handled in Stage 2 for the
  Citus secret: Terraform generates the password and creates the Secret.*
- No Ingress or load balancer exists for the API. *Handled in Stage 2: an
  Ingress creates an internet-facing ALB, open only to one IP address.*
- Kafka and Citus disks are too small for load tests. *Citus now uses 20 GiB
  volumes; whether that is enough is a Stage 7 question.*
- StatefulSet PVCs and Strimzi `deleteClaim: false` would leak EBS volumes at
  teardown. *Handled in Stage 2 for Citus: `remove.ps1` deletes the claims and
  waits until no volumes remain; the leftover check found none. Kafka is Stage 3.*
- Anonymous Docker Hub pulls through one NAT IP may hit rate limits.

---

## Common questions

Answers describe who did what: I decided and approved; Claude Code ran most
commands and wrote most of the code.

**Your first EKS apply failed after 50 minutes. What did you do?**
We did not retry. Claude Code read the error (the account's Free plan blocked
m5.xlarge), listed what had been created and recommended destroying it. I
approved the destroy (67 resources) and upgraded the account. Before the next
apply I asked for dry-run launch checks, and Claude Code added a vCPU quota check.

**How do you know an apply will work before you run it?**
`terraform plan` checks configuration, not account limits. Before applying, we
check the account plan, run `run-instances --dry-run` for each instance type,
and read the vCPU quotas. The quota check caught a 5-vCPU limit that the dry run
missed. I chose the new limits (20 on-demand, 8 Spot) and ran the test with one
node while the increase was pending.

**How do you control cost on a cluster you rebuild every session?**
Everything is in Terraform and destroyed at the end of each session. Only the
state bucket and budget alerts stay. Paid extras that outlive a cluster, such as
KMS keys and log groups, are turned off. After every destroy, Claude Code runs
the leftover checks from the runbook (clusters, instances, volumes, load
balancers, NAT gateways, IPs, log groups, VPCs, registries) and I review the
results. The Stage 1 test session cost an estimated $0.19; the Stage 2 session
with the app running (42 minutes) about $0.40.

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
volumes were created and the ALB came up.

**Why Kubernetes 1.36?**
Claude Code proposed it when writing the Terraform and I approved it: KEDA
2.21.1 is tested on 1.34–1.36, and 1.36 is in standard support until August
2027. 1.37 was the default but outside KEDA's tested range.

**How do you keep secrets out of Git in a Terraform project?**
Variable files, backend settings, state, plan files and kubeconfig are
git-ignored; only `.example` files are committed. When a plan file name slipped
past the ignore rules, I asked for the rule to become a pattern (`tfplan*`).

**How were the images in these docs made?**
I asked Claude Code to make every image, so none are hand-taken screenshots.
A small tool in `tools/docs-capture/` renders real terminal output, or a headless
browser capture, into an image after replacing private values (account ID, IP
addresses, resource IDs, user and computer names). If anything private-looking
is left, it writes nothing. Each image says how it was made and when. Entry 21
describes the one time the check missed something, and how that was fixed.

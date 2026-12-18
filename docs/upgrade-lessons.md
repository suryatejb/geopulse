# GeoPulse upgrades: lessons learned

Problems and decisions from the upgrades in [the upgrade plan](upgrade-1.md), in the
same format as the [AWS lessons learned](aws-lessons-learned.md).

Each entry has a status:

- **Encountered:** it happened. The error text is quoted when a copy of the output
  was saved; otherwise the error is described.
- **Caught before it happened:** a check found it before a failing step ran.
- **Anticipated, not yet encountered:** predicted and handled in advance. It has not
  been seen.
- **Decision:** a design choice rather than a problem, with the reason for it.

Each entry also says what found the problem (a local run, a CI job, a scanner) and
which decisions were mine. Times are UTC.

**Contents:**

- Upgrade 6 (CI/CD with GitHub Actions)
  - [1. A bare `pytest` run tried to connect to Kafka](#1-a-bare-pytest-run-tried-to-connect-to-kafka)
  - [2. The Linux runner rejected the Terraform lock files](#2-the-linux-runner-rejected-the-terraform-lock-files)
  - [3. The infrastructure scan never ran after the secret scan failed](#3-the-infrastructure-scan-never-ran-after-the-secret-scan-failed)
  - [4. The secret scan flagged the capture tool's fake test data](#4-the-secret-scan-flagged-the-capture-tools-fake-test-data)
  - [5. 298 infrastructure findings, accepted file by file](#5-298-infrastructure-findings-accepted-file-by-file)
  - [6. Hardening the pods without a cluster could have stopped them starting](#6-hardening-the-pods-without-a-cluster-could-have-stopped-them-starting)
  - [7. Smaller observations from upgrade 6](#7-smaller-observations-from-upgrade-6)
- Upgrade 2 (data modelling, quality and contracts)
  - [8. The batch job counts a retried ping twice](#8-the-batch-job-counts-a-retried-ping-twice)
  - [9. DuckDB needed numpy to use the API's cell function](#9-duckdb-needed-numpy-to-use-the-apis-cell-function)
  - [10. A package that Windows never installs](#10-a-package-that-windows-never-installs)
  - [11. A quality check that cannot fail proves nothing](#11-a-quality-check-that-cannot-fail-proves-nothing)
  - [12. Smaller observations from upgrade 2](#12-smaller-observations-from-upgrade-2)
- Upgrade 1 (lakehouse at real scale)
  - [13. The apply waited 50 minutes for capacity that did not exist](#13-the-apply-waited-50-minutes-for-capacity-that-did-not-exist)
  - [14. A Spot machine refused the shutdown setting](#14-a-spot-machine-refused-the-shutdown-setting)
  - [15. Every Systems Manager command was refused](#15-every-systems-manager-command-was-refused)
  - [16. An EC2 Fleet that could never be created](#16-an-ec2-fleet-that-could-never-be-created)
  - [17. A machine that runs the session by itself](#17-a-machine-that-runs-the-session-by-itself)
  - [18. Athena scanned the least on the untuned table](#18-athena-scanned-the-least-on-the-untuned-table)
  - [19. Smaller observations from upgrade 1](#19-smaller-observations-from-upgrade-1)
- Upgrade 3 (orchestration)
  - [20. Switching the daily DAG on must not start a run](#20-switching-the-daily-dag-on-must-not-start-a-run)
  - [21. A manual run processed the wrong day](#21-a-manual-run-processed-the-wrong-day)
  - [22. Fast-forward failed when one run processed two days](#22-fast-forward-failed-when-one-run-processed-two-days)
  - [23. A backfill stopped with a task deadlock](#23-a-backfill-stopped-with-a-task-deadlock)
  - [24. Late data found by row counts, not a watermark](#24-late-data-found-by-row-counts-not-a-watermark)
  - [25. The same rows gave different checksums](#25-the-same-rows-gave-different-checksums)
  - [26. A data-interval check instead of source freshness](#26-a-data-interval-check-instead-of-source-freshness)
  - [27. Deadline Alerts instead of SLAs, and their limits](#27-deadline-alerts-instead-of-slas-and-their-limits)
  - [28. Smaller observations from upgrade 3](#28-smaller-observations-from-upgrade-3)

---

## 1. A bare `pytest` run tried to connect to Kafka

**Status:** Encountered (December 17, 2026, on the laptop, while preparing CI).

**Problem:** running `pytest` from the repository root stopped during collection,
before any test ran:

```text
ERROR collecting streaming/producer_test.py
...
aiokafka.errors.KafkaConnectionError: KafkaConnectionError: Unable to bootstrap from
[('geopulse-kafka-bootstrap.kafka.svc', 9092, <AddressFamily.AF_UNSPEC: 0>)]
```

**Why it happened:** pytest collects every file named `test_*.py` or `*_test.py`.
`streaming/producer_test.py` matches, but it is a script that sends pings to the
in-cluster Kafka as soon as it is imported. Earlier runs passed only because they
named the `tests` folder.

**How I found it:** the first local run of exactly the command CI would use.

**Fix:** a `pytest.ini` that collects only from `tests/`. A bare `pytest` now runs the
135 tests (133 on Windows, where two Spark checkpoint tests are skipped).

**Takeaway:** test the command a new user, or CI, will actually type, not the one
you have been typing.

---

## 2. The Linux runner rejected the Terraform lock files

**Status:** Encountered (December 17, 2026, first CI run).

**Problem:** `terraform init -backend=false -lockfile=readonly` succeeded, then
`validate` failed on the first stack:

```text
Error: registry.terraform.io/hashicorp/aws: the cached package for
registry.terraform.io/hashicorp/aws 6.75.0 (in .terraform/providers) does not match
any of the checksums recorded in the dependency lock file
```

**Why it happened:** a lock file holds two kinds of checksum. The `zh:` ones cover the
downloaded zip files for every platform; the `h1:` one covers the unpacked provider,
and the lock files, made on Windows, have it only for Windows. init checked the Linux
download against the `zh:` checksums and wanted to add the Linux `h1:` checksum, which
`-lockfile=readonly` forbids, so the unpacked Linux provider matched nothing.

**How I found it:** the Terraform job's log in the first CI run.

**Fix:** CI runs init without `-lockfile=readonly`. It still installs exactly the
locked versions and checks every download; the Linux checksum is added only to the
runner's copy, which is thrown away. The other fix, adding Linux checksums to the
committed lock files, would have changed `infra/terraform/phase5`, which stays as it
was.

**Takeaway:** a lock file made on one operating system is not complete for another.

---

## 3. The infrastructure scan never ran after the secret scan failed

**Status:** Encountered (December 17, 2026, first CI run).

**Problem:** the security job runs gitleaks, then Trivy. gitleaks failed (entry 4), and
GitHub Actions skips the remaining steps of a job after a failure, so the Trivy report,
which was meant to be reviewed before anything was decided, did not exist.

**How I found it:** the job log ended after gitleaks.

**Fix:** both Trivy steps run with `if: ${{ !cancelled() }}`, so they run whatever the
secret scan found.

**Takeaway:** a report-only step placed after a failing step reports nothing.

---

## 4. The secret scan flagged the capture tool's fake test data

**Status:** Encountered (December 17, 2026, first CI run). Found by gitleaks.

**Problem:** gitleaks scanned 85 commits and found one "generic API key", in
`tools/docs-capture/selftest.py`:

```text
image: 111122223333.dkr.ecr.us-east-1.amazonaws.com/geopulse-api:abc123def456
```

**Why it happened:** the line is deliberate test data. The self-test feeds it to the
capture tool to prove that account IDs and image tags are redacted.
`111122223333` is the example account ID from AWS's documentation and `abc123def456` a
made-up tag. gitleaks' general rule matched the `name:value` shape.

**Decision (mine):** accept it, but only this one occurrence: `.gitleaksignore` lists
its fingerprint (commit, file, rule and line) with the reason. Anything new, even in
the same file, still fails CI. The next run scanned 87 commits with no leaks found.

Quoting that line in this file, as above, tripped the scan again on main: a new commit
and file give a new fingerprint. It was accepted the same way, with its own line in
`.gitleaksignore`.

**Takeaway:** fake secrets in tests will be found by real scanners. Silence them one by
one, with a reason, never by file or by rule.

---

## 5. 298 infrastructure findings, accepted file by file

**Status:** Encountered (December 17, 2026, second CI run). Found by Trivy.

**Problem:** the first Trivy report listed 298 findings in 51 files: 2 CRITICAL, 57
HIGH, 85 MEDIUM and 154 LOW. 190 were in the local kind manifests, 88 in the EKS
manifests, 17 in Terraform and 3 in the Dockerfiles.

**What they were:**

- The two CRITICALs, a public EKS endpoint and unrestricted node egress, are reported
  inside the public `terraform-aws-modules` code but come from settings in `eks.tf`.
  The endpoint accepts only the allowed address, which Trivy cannot see in CI.
- No customer-managed KMS keys and no control-plane, VPC or S3 logs: turned off on
  purpose, because they outlive a cluster that is created and destroyed each session
  ([AWS lessons learned, entry 11](aws-lessons-learned.md#11-avoiding-paid-kms-keys-and-cloudwatch-log-groups)).
- Two false positives: a ConfigMap "secret" that is `AIRFLOW__API__PORT: "8080"`, and
  an "untrusted registry" that is the project's own ECR, written as a placeholder.
- A real gap: the pods set no `securityContext` (16 rules, including resource requests
  and limits). See entry 6.

**Decision (mine):** accept them, with three conditions:

- each accepted rule in `.trivyignore.yaml` lists only the files it was found in, with
  its reason, so the same problem in a new file still fails CI;
- the 16 container-hardening rules expire on 2027-03-17, after which CI reports them
  again until they are fixed under upgrade 7 (Security);
- the scan becomes a gate: any HIGH or CRITICAL finding that is not accepted fails CI.
  MEDIUM and LOW stay in the job summary.

The next run had 0 findings left in all 51 files and passed the gate.

**Takeaway:** a scanner's first report is a list of decisions to make. Writing each
one down, limited in scope and, where it is debt, in time, is what turns the scan into
a useful gate.

---

## 6. Hardening the pods without a cluster could have stopped them starting

**Status:** Anticipated, not yet encountered.

**Problem:** the obvious fix for entry 5 was to add Trivy's suggested `securityContext`
settings to every manifest. Two of them would have broken pods that run today:

- Citus (PostgreSQL) starts as root and switches to the `postgres` user, which needs
  Linux capabilities that "drop ALL" removes. The database would not start.
- `runAsNonRoot: true` with an image whose user is a name (the API's `app`) is
  refused by the kubelet unless a numeric user ID is also set.

**How it was handled:** upgrade 6 involves no AWS, so there was no cluster to test on.
The hardening is recorded as open work under upgrade 7, to be applied and tested in an
EKS session; the expiry date in `.trivyignore.yaml` makes sure it is not forgotten.

**Takeaway:** a security fix that has not been run can be an outage. Accepting a
finding for a limited time is better than an untested change.

---

## 7. Smaller observations from upgrade 6

- **Ruff's defaults are now broad.** With no settings, ruff 0.17 reported 89 style
  suggestions. `ruff.toml` selects the rules that catch real problems (syntax errors,
  undefined names, unused imports and variables, likely bugs). They found one unused
  import and five `zip()` calls that would silently drop a chart point if two lists
  differed in length; the chart is unchanged.
- **Two tests that skip on Windows run in CI.** The Spark checkpoint tests need
  Hadoop's native libraries, which exist only on Linux, and one needs a real Redis.
  CI runs them with a Redis service, so all 135 tests run on Python 3.11 and 3.12, and
  a skipped test fails the job.
- **Several checks ran for the first time in CI,** not on the laptop: kubeconform (36
  objects valid against Kubernetes 1.36 and the operators' schemas), PSScriptAnalyzer,
  gitleaks, Trivy and the API image build.
- **CI logs need a sign-in.** For a public repository GitHub serves job annotations
  without one, but not logs. Reading logs from the terminal needed the GitHub CLI.
- **No merge commit.** The `ci` branch was fast-forwarded into main once all jobs were
  green, and CI then passed on main as well.

---

## 8. The batch job counts a retried ping twice

**Status:** Encountered (December 17, 2026, on the laptop). Found by
`analytics/compare_with_batch.py`. **Fixed in upgrade 1** (see the update at the end of
this entry).

**Problem:** the comparison runs the real Spark batch job
(`streaming/batch_analytics.py`) on the upgrade 2 sample twice. On deduplicated input,
all 44,276 cell-minute rows equal the dbt model. On the raw input, as the batch reads
the lake today, its totals were higher (lines from its output):

```text
"batch_ping_count": 225949,
"dbt_ping_count": 225518,
"batch_late_pings": 688,
"dbt_late_pings": 684,
"batch_borderline_pings": 230,
"dbt_borderline_pings": 229
"batch_extra_pings_from_duplicates": 431,
"duplicates_planted": 431,
```

**Why it happened:** when the API retries a message, Kafka receives the same vehicle and
sequence number twice. The writer stores it once, because the database ignores the
second insert. The archiver keeps both copies, which is right for an archive. The batch
job filters invalid rows but never removes the second copy.

A retry also arrives later than the original, so a borderline copy can count as late.
That explains the 4 extra late pings and the 1 extra borderline one. Vehicle counts and
average speeds are not affected: both copies carry the same position, time and speed.
All three batch reports share the same input filter, so `busiest_cells` and
`hourly_traffic_heatmap` count the copies too, not just `cell_minute_stats`.

**Do the published Stage 6 results stand?** Yes. The cluster and the lake no longer
exist, so this is from the recorded Stage 6 output, not a new query:

- **Test a:** 18,000 pings were looked up one by one. "Pings Kafka received twice: 0"
  ([Stage 6, test a](aws-results.md#test-a-archive)).
- **Test c:** the lake held 90,007 messages and Citus 90,007 distinct pings. Equal
  totals mean no duplicates, provided no ping was missing from the lake. Test c did not
  check that one by one; test a did for its run.
- **What test c compared:** vehicle counts and average speeds, which duplicates cannot
  change. Its late-ping count, 6, matched the 6 sent on purpose.

**Decision (mine):** record it here, leave the batch job as it is for now, and fix it
in upgrade 1. The fix: deduplicate by (vehicle_id, sequence_number), keeping the first
copy to reach Kafka, for all three reports, with a test. That rule matches the writer
exactly: messages are keyed by vehicle, so both copies land in the same partition, and
the first by offset is the copy the writer stores. Once fixed, `compare_with_batch.py`
can require the raw-input run to match dbt exactly.

**Update (upgrade 1): fixed.** Every batch report now keeps one copy of each ping, the
first to reach Kafka (`_first_copy_of_each_ping` in
[batch_analytics.py](../streaming/batch_analytics.py)). The key is (`source_topic`,
`vehicle_id`, `sequence_number`) rather than the two columns planned above. A backfill
run writes synthetic rows under its own topic name, `backfill-<run id>`, and those can
reuse a real vehicle's ID and sequence number without being the same ping, so without
the topic a report would merge them and lose a row. Two tests in
[tests/test_lake_archive.py](../tests/test_lake_archive.py) cover retries, a retry that
would otherwise look late, a backfill row with a real ping's vehicle and sequence
number, and which copy is kept. `compare_with_batch.py` now requires the raw-input run
to match dbt exactly, and it does: 225,518 pings on both sides.

**Takeaway:** "0 duplicates stored" is a property of the database, not of everything
downstream of Kafka. Every reader of the raw topic needs its own deduplication.

---

## 9. DuckDB needed numpy to use the API's cell function

**Status:** Encountered (December 17, 2026, the first `dbt run`).

**Problem:** the models assign H3 cells with the API's own function
(`app.geo.location_cell`), registered in DuckDB by a dbt plugin. The first run failed
while opening the database:

```text
_duckdb.InvalidInputException: Invalid Input Error: 'numpy' is required for this
operation, but it wasn't installed
```

**Why it happened:** DuckDB 2.0 needs numpy to register a Python function, even one
that only takes and returns plain numbers and strings. Nothing in the project used
numpy before.

**Fix:** `numpy==2.4.6` in `analytics/requirements.txt`, with a comment saying why.

**Takeaway:** reusing the application's own code in the warehouse (here, one cell
function for the API, the batch job and dbt) is worth an extra dependency. Three
copies of the cell rule could drift apart.

---

## 10. A package that Windows never installs

**Status:** Caught before it happened (December 17, 2026, before the first CI run).

**Problem:** the CI job was to install every package at a pinned version, from
`analytics/constraints.txt`, which is `pip freeze` of the laptop's environment. But the
API's `uvicorn[standard]` installs `uvloop` only on Linux and macOS. On Windows it is
never installed, so `pip freeze` could not list it. CI would have installed whatever
version was newest that day.

**How I found it:** reading the API's requirements before the first push.

**Fix:** `uvloop==0.24.0` is pinned by hand, with a comment. The CI job also has a step
that fails if any installed package is missing from the constraints file or has a
different version. The first CI run installed `uvloop` 0.24.0 and passed that step.

**Takeaway:** a lock file made on one operating system is not complete for another
(the same lesson as entry 2, from Python this time). A check in CI catches the next
one.

---

## 11. A quality check that cannot fail proves nothing

**Status:** Anticipated, not yet encountered.

**Problem:** a custom test that queries the wrong table, or a condition that is never
true, passes for ever. It looks exactly like a test that found nothing wrong. The AWS
stages met this once: the duplicate check could not fail on its own
([AWS lessons learned, entry 25](aws-lessons-learned.md#25-the-duplicate-check-cannot-fail-on-its-own)).
dbt's `relationships` test has a version of it: it ignores nulls. A ping from a vehicle
missing from the registry gets a null vehicle key, and `relationships` on that key
would pass.

**How it was handled:**

- Each of the six custom tests has a pytest case
  (`analytics/tests/test_quality_checks.py`). It copies the built database, breaks one
  thing, such as overlapping vehicle versions, an overlapping trip or a lost invalid
  row, and requires the real dbt test to fail. An untouched copy must pass.
- `fact_pings.vehicle_key` has `not_null` as well as `relationships`.
- The publish-gate run shows `not_null` catching the 60 pings from an unknown vehicle.

**Takeaway:** for every check, also run the input it is meant to reject.

---

## 12. Smaller observations from upgrade 2

- **JSON Schema, not Avro, for the pings contract. Decision (mine).** The topic carries
  JSON, and its format was not to change. JSON Schema describes those bytes as they are
  and expresses the API's limits (lengths, ranges, a required time zone). A schema
  registry is in the
  [runtime-enforcement proposal](../analytics/contracts/README.md#proposal-enforcing-the-contract-at-runtime-not-implemented)
  for later. Confluent's serializers add a schema ID to every message, which would
  change the format.
- **The vehicle history is a model, not a dbt snapshot.** The registry provides its
  full change log, so the history can be rebuilt the same way on every run. A snapshot
  only records the state at each run and misses changes in between.
- **The laptop was enough.** Building, testing and running Spark on 226,000 messages
  lowered free memory by about 1.1 GB at its peak, with Docker and kind not running. No
  cloud machine was needed.
- **Same numbers on Windows and Linux.** CI produced exactly the local counts (225,518
  pings, 1,012 trips, 431 duplicates), because the generator's seed and time origin are
  fixed to the minute.
- **dbt's catalog skips sources that are files.** `dbt docs generate` lists only tables
  and views, so the documentation check reads the sample's Parquet and JSON files
  directly. That way their columns are checked too.
- **A figure written from memory was wrong.** The first draft of the contract proposal
  said the API handled 2,000 pings/s on EKS. The README says about 1,000 with 4 pods.
  It was corrected before any commit.

---

## 13. The apply waited 50 minutes for capacity that did not exist

**Status:** Encountered (December 17, 2026, lakehouse session 1). Found by the apply's
own error.

**Problem:** `terraform apply` sat on the machine for 49 minutes, then failed (account
and request IDs removed):

```text
aws_instance.machine: Still creating... [49m20s elapsed]
Error: creating EC2 Instance: operation error EC2: RunInstances, exceeded maximum number
of attempts, 25, https response error StatusCode: 500, ... api error
InsufficientInstanceCapacity: We currently do not have sufficient m6i.4xlarge capacity in
the Availability Zone you requested (us-east-1a). ... You can currently get m6i.4xlarge
capacity by not specifying an Availability Zone in your request or choosing us-east-1b,
us-east-1c, us-east-1d, us-east-1f.
```

**Why it happened:** AWS had no m6i.4xlarge machines free in us-east-1a. The Terraform
AWS provider treats InsufficientInstanceCapacity as worth retrying, up to the provider's
`max_retries` (25 by default), waiting longer between attempts each time. Nothing was
wrong with the configuration; it was waiting for capacity that never came.

**Fix:** the one fix allowed in that session moved the machine to us-east-1f, where it
started at once. For later sessions:

- the lakehouse stack sets the provider's `max_retries = 3`
  ([versions.tf](../infra/terraform/aws/lakehouse/versions.tf)), so a zone with no
  capacity fails in minutes;
- `session.ps1 -Action Preflight` asks AWS for Spot placement scores (how likely a
  request is to succeed, from 1 to 10, per zone) and current prices for five instance
  types, and ranks up to three type and zone candidates;
- `-Action Launch` applies the plan for candidate 1. Only if that fails for lack of
  capacity, and no machine exists, does it plan the next candidate. It checks that plan
  creates nothing but the machine, then applies it. It stops after the third candidate
  and on any other error. I approved the list of three before the first apply.

In session 3, candidate 1 started first time, 34 seconds after the apply began.

**Takeaway:** a cloud API's "retry" can turn "not available here" into a long silent
wait. Cap the retries, and choose capacity before the apply rather than during it.

---

## 14. A Spot machine refused the shutdown setting

**Status:** Encountered (December 17, 2026, lakehouse session 1). Found by the apply.

**Problem:** the machine started in us-east-1f, but the apply then failed and marked it
for replacement (the instance ID is replaced by a placeholder):

```text
Error: modifying EC2 Instance (<instance-id>) InstanceInitiatedShutdownBehavior
attribute: operation error EC2: ModifyInstanceAttribute, https response error StatusCode:
400, ... api error UnsupportedOperation: Modifying 'instanceInitiatedShutdownBehavior' is
not supported for spot instances.
```

**Why it happened:** I had set `instance_initiated_shutdown_behavior = "terminate"`, so
that a shutdown from inside the machine (its own time limit) deletes it rather than
leaving it stopped. As the error shows, the provider set it with a separate API call
(`ModifyInstanceAttribute`) after the launch, and AWS refuses that call for Spot
machines. A one-time Spot machine already
terminates when it shuts down, so the setting was never needed for Spot.

**Fix:** set it only for on-demand machines
(`var.use_spot ? null : "terminate"` in
[instance.tf](../infra/terraform/aws/lakehouse/instance.tf)). With my approval I then
removed the replacement mark (`terraform untaint`), and a new plan showed no change to
the machine, so the session went on with the same machine.

**Takeaway:** offline checks (`validate`, the plan) can't catch a rule that only the
live API enforces. Check that every setting is supported for the purchase option
you're using (here Spot).

---

## 15. Every Systems Manager command was refused

**Status:** Encountered (December 17, 2026, session 1, and December 18, session 3).
Found by the session script's test command. **Cause: not known.**

**Problem:** in session 1, the plan was to send the build and run commands to the
machine through Systems Manager Run Command (no SSH, no open port). The machine's
agent showed as Online, but every command ended like this, also in session 3's test:

```text
SSM agent: Online
Run Command (status, details, response code, output): Failed	AccessDenied	-1
```

**What I checked, offline:**

- The IAM policy simulator says my user is allowed `ssm:SendCommand` and
  `ssm:GetCommandInvocation` on that machine and document, with and without the
  `aws:ViaAWSService` condition.
- The account is not in an AWS Organization, so no service control policy applies. My
  user has no permissions boundary, no groups and no inline policies.
- My command-line credentials come only from `aws login`. AWS's documentation doesn't
  say anything about those credentials and Run Command.
- In session 3 the machine copied its own Systems Manager agent log to S3. Between
  00:21 and 00:32 UTC, while the test ran, the log shows only routine health checks and
  credential refreshes. No command arrived. So the refusal happened in the service,
  before delivery, not on the machine.

**Likely cause:** none that I can prove. My best guess is something about `aws login`
credentials and Run Command, but the simulator allows it and I haven't tested other
credentials.

**Decision (mine):** stop depending on it. The machine now runs the session by itself
([entry 17](#17-a-machine-that-runs-the-session-by-itself)), and Systems Manager stays
only as a debugging option. Next time I'd repeat the test from AWS CloudShell, which
uses the console's credentials, to see whether the `aws login` credentials are the
difference.

**Takeaway:** "Allowed" in the policy simulator only means the IAM policies allow it.
When a call is still refused, a log from the receiving end, here the agent's, shows
where the refusal happened.

---

## 16. An EC2 Fleet that could never be created

**Status:** Encountered (December 17–18, 2026, lakehouse session 2). Found by the
apply; cause confirmed in the Terraform AWS provider's source code.

**Problem:** to stop capacity from blocking a session (entry 13), session 2 requested
the machine through an "instant" EC2 Fleet: one request listing 10 instance types in
5 zones, where AWS picks whatever is available. The request was rejected:

```text
Error: creating EC2 Fleet: operation error EC2: CreateFleet, https response error
StatusCode: 400, ... api error InvalidParameterCombination: The minimum target capacity
is only available with single instance fleets or single AZ fleets.
```

I hadn't set a minimum. The one in-session fix allowed (`single_instance_type = true`,
which makes it a "single instance fleet") gave a different error:

```text
Error: creating EC2 Fleet: ... api error InvalidParameterValue: The minimum target
capacity should be larger than or equal to 1.
```

**Why it happened:** the provider always sends a minimum target capacity in the Spot
and on-demand options, 0 when it isn't set. AWS accepts a minimum only for single-type
or single-zone fleets, and then only 1 or more. So with several types and zones, the
provider's default made every request invalid. With one type, the 0 it sent was below
the minimum allowed. No machine ever started; I tore everything down.

**Decision (mine):** drop the fleet. Go back to a plain Spot instance, which had already
started in session 1, and handle capacity in `session.ps1` instead: try up to three
ranked candidates in order (entry 13).

**Takeaway:** an apply that fails in seconds costs little, but each one uses up a
session's single fix. When a resource is new to me, I'd read how the provider builds the
API request before the session, not after the first error.

---

## 17. A machine that runs the session by itself

**Status:** Decision (mine), December 17, 2026, after session 1.

**The problem it solves:** session 1 depended on sending commands to the machine, and
every command was refused (entry 15). Any design that needs a working connection to the
machine has the same weakness.

**What I chose:** the machine does the whole session on its own:

- At start-up ([user_data.sh.tftpl](../infra/terraform/aws/lakehouse/user_data.sh.tftpl))
  it schedules its own shutdown after the time limit, downloads the code archive from
  S3, checks its SHA-256 against the value fixed in the Terraform plan, and starts the
  session as a background service. If any start-up step fails, it uploads its start-up
  log and shuts down.
- The session ([remote.sh](../infra/lakehouse/remote.sh)) builds the image, runs
  everything, and writes a status file (state, start times, minutes elapsed, exit
  code, machine type and zone) and the logs to S3 every 2 minutes. When the run ends,
  whether it worked or not, it uploads the final status and logs, then shuts down,
  which terminates a one-time Spot machine.
- From the laptop, `session.ps1 -Action Watch` reads the status file and `-Action Fetch`
  copies the logs. Nothing needs to connect to the machine.

**Why:** the run needs only outgoing connections (S3 for the code and the reports,
plus package and image downloads), made with the machine's own role. The checksum means the machine runs exactly the code I reviewed. A
machine that stops itself can't run on by mistake while I wait.

**How I tested it before paying:** the start-up and session scripts ran in Git Bash
with fake `aws`, `docker` and `shutdown` commands. Five cases: a good run, a failed
run, a failed build, a tampered code archive and a slow heartbeat. They found three
bugs: a fake `systemd-run` that waited when the real one doesn't (a test bug),
the start-up log uploaded twice, and the heartbeat's `sleep` surviving after the
heartbeat was stopped.

**Result:** in session 3 the machine ran for 60 minutes, ended with exit code 0 and
stopped itself. I followed it through 7 status checks and never connected to it.

**Takeaway:** a batch job doesn't need a remote shell. Give it the code, a place to
report, and its own deadline.

---

## 18. Athena scanned the least on the untuned table

**Status:** Encountered (December 18, 2026, lakehouse session 3). Found by the run's
own measurements. **Cause: likely, not reproduced.**

**Problem:** I expected tuning to help both engines. On Spark, four of the five
queries got clearly faster (the whole-table query went from 69.8 s to 4.4 s) and the
fifth stayed about the same. On Athena, three of the five queries scanned the least on
the untuned baseline: for example 1.9 MB for one vehicle's two hours, against 106.6 MB
after compaction and 9.0 MB after full tuning.

**Likely cause (not reproduced):** the baseline isn't random. It is written in Kafka
arrival order, which is nearly time order, so each of its 10,000 small files holds a
few minutes of one Kafka partition, in a single row group. Athena can skip most row
groups for a time window and reads only the columns it needs. Compaction made each row
group cover far more time, so less could be skipped. The full analysis, with both
engines' numbers, is in
[the upgrade results](upgrade-results.md#why-athena-scanned-the-least-on-the-untuned-table).

**What I tried:** the tables were deleted at teardown, and the saved log has no
per-file or row-group statistics. I tried a small rebuild on my laptop (one day, the
same code, the same rows per file). The first try ran out of Spark's 2 GB of memory
(Java heap space). The second wrote the baseline (8,207,807 rows in 406 files) but
couldn't read the files back from the local S3 emulator (HTTP 403). I had agreed in
advance to stop there and label the cause as likely.

**Takeaway:** "untuned" is not the same as "badly laid out". The order data arrives in
can already suit some queries. And compare each engine only with itself: Spark's
planned bytes and Athena's scanned bytes measure different things. Next time I'd save
per-file statistics before teardown and run each Athena query 3 times.

---

## 19. Smaller observations from upgrade 1

- **An instant EC2 Fleet doesn't fail when it gets no machine. Caught before it
  happened**, while reading the provider's source before session 2: the apply succeeds
  even with 0 instances, and destroying the fleet doesn't wait for its machines to
  terminate. So `session.ps1 -Action Verify` checked that a machine really existed, and
  `-Action RemoveData` refuses to delete the data while a machine still exists. The
  fleet was dropped after session 2 (entry 16), but both checks stayed.
- **Spot placement scores are coarse for one type.** Asked about one instance type at a
  time, the scores were 1 or 3. Asked about all 10 types together, the best zone scored
  9. AWS also limits how many different requests an account can make in 24 hours, so
  Preflight asks about 5 types.
- **The deduplication rule changed the batch job's counts on purpose.** The Spark batch
  reports now keep one copy of each ping (entry 8), so on raw input they count fewer
  pings than before: on the upgrade 2 sample, 225,518 instead of 225,949. That matches
  dbt and the database.
- **200 million rows fit on one 64 GiB machine.** Generating and writing the baseline
  took 645 seconds, and the whole run 60 minutes, without a cluster.

---

## 20. Switching the daily DAG on must not start a run

**Status:** Decision (mine), December 18, 2026, before the DAG was first switched on.
It builds on [AWS lesson 45](aws-lessons-learned.md#45-switching-on-a-scheduled-dag-starts-a-run-at-once).

**Problem:** the Stage 6 fix for lesson 45 was to give the DAG no schedule on EKS. A
daily pipeline needs a schedule, so that fix doesn't apply. With Airflow's usual daily
timetable and a `start_date`, switching the DAG on runs the latest past day at once,
even with `catchup=False`.

**What I chose:** `CronTriggerTimetable("0 0 * * *", timezone="UTC",
interval=timedelta(days=1), run_immediately=False)` and no `start_date`. Each run
still has a one-day data interval `[D, D+1)`, but switching the DAG on starts nothing:
the first run is the next midnight. Past days are run on purpose with
`airflow backfill create`.

**How I checked it:** switching the DAG on created no run, and Airflow showed the next
midnight as the next run. [test_dag.py](../orchestration/tests/test_dag.py) asks the
timetable the question the scheduler asks when a DAG is switched on for the first
time, and fails if the answer is a past day.

**Takeaway:** "no catch-up" and "nothing runs when switched on" are different settings.
Test the second one directly.

---

## 21. A manual run processed the wrong day

**Status:** Encountered (December 18, 2026, the first manual run in WSL). Found by the
run's own output: `detect` prints the day it checks.

**Problem:** `airflow dags trigger --logical-date 2026-01-01` did not process
January 1. In Airflow 3.1 a manual run's data interval comes from its `run_after`
time, which is the moment of the trigger, not from the logical date. So the run
checked the last full day before the trigger and found nothing to do. The command
line can't set `run_after`.

**Fix:** [trigger_day.py](../infra/airflow/local/trigger_day.py) calls Airflow's own
trigger function with `logical_date = D` and `run_after = D + 1 day`, which is what the
scheduler and a backfill use for day D. My first version set the logical date to
`D + 1 day`, the end of the interval. That would have clashed with the next day's run
(a DAG's logical dates must be unique) and didn't match the dates a backfill uses, so
I changed it to `D`.

**Takeaway:** in a DAG keyed by data interval, check which interval a run really got,
not only that it succeeded.

---

## 22. Fast-forward failed when one run processed two days

**Status:** Encountered (December 18, 2026, scenario run 1, the day with late data).
Found by the scenario runner.

**Problem:** the January 3 run had two days to process: January 2 (late rows) and
January 3. Publishing the second day failed:

```text
pyspark.errors.exceptions.captured.IllegalArgumentException: Cannot fast-forward: main is not an ancestor of audit_20260103
```

**Why it happened:** each day is a mapped copy of the task group
stage → build_models → publish_lake → publish_analytics. I had assumed each copy would
run start to finish, like a loop. Airflow 3.1.3 runs a mapped group breadth-first
instead: the stage of every day, then the build of every day, and so on. Both
branches were created from the same `main`. Once January 2 was published, `main` had
moved, and Iceberg refuses to fast-forward `main` to a branch that doesn't contain
it. `dag.test()` runs the group the same way.

**Fix:** `publish_lake` first checks whether the current `main` is in the branch's
history. If not, it writes and audits the day again on a new branch from the current
`main`, and fast-forwards only if that audit passes. So the audit always checks exactly
what gets published. The pool `geopulse_lake` has one slot, so two days never write at
the same time.

**Takeaway:** a mapped task group is not a loop. Don't rely on its copies running one
after another.

---

## 23. A backfill stopped with a task deadlock

**Status:** Encountered (December 18, 2026, scenario run 2, the backfill). Found by
the scenario runner; the cause was found in Airflow's source.

**Problem:** the first design had one more task after the mapped group, which saved a
watermark (the newest lake snapshot processed). In the backfill, the January 3 run
stopped with:

```text
Task deadlock (no runnable tasks); marking run <DagRun geopulse_daily_pipeline @ 2026-01-03 00:00:00+00:00: daily__2026-01-03, state:running, queued_at: 2026-12-18 04:00:48.002632+00:00. run_type: backfill> failed
```

**Why it happened:** a backfill clears and reruns the existing run for each day. The
January 3 run first processed two days (entry 22); in the backfill it had only one.
Airflow marks the mapped copy that is no longer needed as `removed`. In 3.1.3 the
trigger rules skip `removed` upstream tasks only when the waiting task is itself
mapped. An ordinary task downstream of the group therefore waited for a task that
would never finish. Changing its trigger rule to `none_failed_min_one_success` gave
the same deadlock.

**Fix:** nothing runs after the mapped group, and there is no watermark. Each day
records what it published in the same step that publishes it, which led to the
row-count design in entry 24. A comment at the end of
[the DAG](../orchestration/dags/geopulse_daily_pipeline.py) explains why nothing may
be added after the group.

**Takeaway:** test the rerun of a run, not only the first run. In the scenarios, the
first runs passed and only the backfill found this.

---

## 24. Late data found by row counts, not a watermark

**Status:** Decision (mine), December 18, 2026, after entry 23.

**What I chose:** a table `published_days` keeps, for each published day, the number
of raw rows it was built from and the raw snapshot. Each run's `detect` step:

- counts the run's own day in `raw_pings` at the current snapshot;
- counts each earlier day of the last 7 (`max_late_days`) at the same snapshot, and
  reprocesses any day that now has more raw rows than when it was published;
- only reports late rows for days older than that, from the table's partition
  metadata, without reprocessing them.

Every later step reads the snapshot that `detect` pinned, so the whole run sees the
same data. Each day reads only its own partition, so a run never reloads the whole
table.

**Why:** a watermark needs a step that runs after every day is done, which entry 23
ruled out. A per-day record is written in the same step as the day's publish, so a
rerun simply writes it again.

**Limits:**

- **It detects new rows only.** If a row were corrected in place and the day kept the
  same row count, the change would not be found. This is safe today because
  `raw_pings` is append-only: the archiver only adds rows, and a resent ping arrives as
  an extra row, which is detected.
- **A day that failed is not retried by later runs,** because it was never published.
  Its run stays failed until I clear it (scenario 3 in
  [the results](upgrade-results.md#upgrade-3-orchestration)).
- Late rows older than 7 days are reported, not reprocessed; a backfill handles them.

**Takeaway:** keep the state a pipeline needs next to the work that produces it.

---

## 25. The same rows gave different checksums

**Status:** Encountered (December 18, 2026, scenario run 2, the backfill). Found by
the backfill comparison.

**Problem:** after the backfill, every table had the same row counts as before, but
the checksums of `agg_cell_minute_stats` and `fact_trips` differed.

**Why it happened:** both tables hold sums and averages of floating-point numbers.
DuckDB adds them in parallel, and the order of the additions can change between runs.
The result of a floating-point sum depends on that order in its last digits, so the
same rows gave slightly different averages and distances from one run to the next.

**Fix:** the checksum rounds floating-point columns to 6 decimal places before hashing
them ([analytics_day.py](../orchestration/analytics_day.py), with a unit test). Six
places keep about 0.1 m of a coordinate and a millionth of a km/h of a speed, far
above the noise from addition order and far below any real change. Counts, IDs and
timestamps are compared exactly.

**Takeaway:** compare floating-point results with a stated precision, never bit for
bit.

---

## 26. A data-interval check instead of source freshness

**Status:** Decision (mine), December 18, 2026.

**Problem:** upgrade 2's gate includes dbt source freshness, which compares the newest
ping with the current time. That is right for a one-off build of recent data, but not
for a pipeline that processes a given day: a backfill of January from December would
always look stale, and a rerun a week later would be blocked.

**What I chose:** each build checks its rows against its own day instead
([analytics_day.py](../orchestration/analytics_day.py)): no rows, or rows outside
`[D, D+1)`, block the build; a newest ping more than 12 hours before the end of the day
is a warning. The dbt models and tests are unchanged, and the upgrade 2 CI job still
runs the freshness check on its own build.

**Takeaway:** in a scheduled pipeline, "fresh" means "complete for its interval", not
"recent".

---

## 27. Deadline Alerts instead of SLAs, and their limits

**Status:** Decision (mine) and Encountered (December 18, 2026, while building the
end-to-end test).

**Background:** Airflow 3 removed task-level SLAs. Their replacement in 3.1 is the
Deadline Alert: a notice when a run hasn't finished a set time after it was queued.
The DAG sets 60 minutes, and the deadline scenario shows a missed deadline being
reported while the run is still going.

**Limits I found in 3.1.3:**

- **One deadline per DAG run.** A deadline can't be set on one task.
- **The notice must be an async function** (`AsyncCallback`, run by the triggerer).
  The code raises `NotImplementedError` for a `SyncCallback`.
- **A deadline is removed only when the run succeeds.** A run that fails early still
  gets a "deadline missed" notice later. The notice says the run's state, so it can be
  read correctly.
- **`dag.test()` fails with a queued-at deadline.** It looks the deadline up before the
  run exists:

  ```text
  No matching record found in the database for query:
  ```

  The end-to-end test removes the deadline from its in-memory copy of the DAG, with a
  comment explaining why. The DAG test checks the deadline is set, and the deadline
  scenario proves it on a real run.

**Takeaway:** a new feature's limits are in its code and tests, not yet in blog posts.
Prove it with a run that really misses the deadline.

---

## 28. Smaller observations from upgrade 3

- **Airflow's own `duration` column disagreed with its timestamps.** In 3.1.3 it was
  about double the end time minus the start time, and once negative. The results use
  the timestamps.
- **`dag.test()` takes the data interval from the logical date,** ending at it, unlike
  the scheduler. It also needs the DAG to be stored in Airflow's database first
  (`airflow dags reserialize`). The end-to-end test passes the next midnight.
- **The generator's changed vehicle sometimes stopped driving before its change.**
  With several days, dbt's vehicle-history test failed for a day where the change came
  after the vehicle's last ping. The change now goes halfway between that vehicle's
  first and last ping of the day. The default single-day output is unchanged, byte for
  byte.
- **Trip IDs restart every day.** Each day's dbt build numbers trips from 1, so the
  publish adds the day (`vehicle/2026-01-02/trip-001`) to keep them unique.
- **A failed test was printed with no name.** Upgrade 2's `failed_checks` gave an
  empty name for custom (singular) tests. Fixed; the gate itself was not affected.
  Later, the blocked error in Airflow said only "see the result above"; it now names
  the failed checks.
- **DuckDB names the database after its file.** A file called `build.duckdb` clashed
  with the `build` schema, so it is `models.duckdb`.
- **PySpark reads a datetime without a time zone as local time.** The jobs pass
  timezone-aware UTC datetimes.
- **A scheduled run for a real day appeared.** After I restarted Airflow during the
  scenarios, the scheduler created the run for the latest finished real day
  (`scheduled__2026-12-17`). That day had no data, so it skipped, as designed. It is
  the normal daily run, not a switch-on run, but I didn't establish why it was created
  at that moment.
- **The laptop was enough.** Airflow, Spark and DuckDB ran in WSL with a 6 GB memory
  cap. The peak is in [the results](upgrade-results.md#upgrade-3-orchestration).

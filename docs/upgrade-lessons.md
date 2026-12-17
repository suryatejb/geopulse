# GeoPulse upgrades: lessons learned

Problems and decisions from the upgrades in [the upgrade plan](upgrade-1.md), in the
same format as the [AWS lessons learned](aws-lessons-learned.md).

Each entry has a status:

- **Encountered:** it happened. The error text is quoted when a copy of the output
  was saved; otherwise the error is described.
- **Caught before it happened:** a check found it before a failing step ran.
- **Anticipated, not yet encountered:** predicted and handled in advance. It has not
  been seen.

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
`analytics/compare_with_batch.py`.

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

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

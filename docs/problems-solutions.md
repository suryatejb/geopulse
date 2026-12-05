# GeoPulse: problems and lessons for interviews

This is a living interview-preparation journal, not a claim that every problem
has been completely solved. It summarizes documented problems and design
challenges through November 25, 2026. Add new entries as the project develops.
For detailed measurements and commands, see the
[engineering notes](engineering-notes.md).

## How to use this file

Each entry explains the **problem**, **investigation**, **response**, and
**result or limitation**. The interview answer is a starting point: explain
what you understand and be honest about your own contribution and any
assistance you received.

Some useful terms:

- **Throughput:** successful work per second, such as pings per second.
- **Latency:** how long a request takes. **p95** is the time that 95% of
  measured requests were at or below.
- **Idempotency:** doing the same operation again does not create another
  database record.
- **Offset:** a consumer's recorded position in a Kafka partition.

## 1. The load generator was hiding the real bottleneck

**Problem:** Early load tests ran the simulator on Windows. Some runs were
slow or had connection errors, but that did not tell us which part of the
system was responsible.

**Investigation:** We measured time in the simulator's worker queue, the API,
and PostgreSQL separately. In one 750-vehicle run, simulator queue p95 was
1,424.5 ms, while database transaction p95 was 3.4 ms. Increasing simulator
workers from 64 to 96 or 128 made throughput worse and introduced failures.

**Response:** We added configurable simulator concurrency and ran a separate
k6 load generator as a Kubernetes job, avoiding the Windows-to-cluster network
path for the later baseline.

**Result and limitation:** The first tests could not establish the system's
capacity. Tracing showed that 28 failed requests in one Windows run did not
reach the API or database, but the exact connection-reset cause remains
unknown. The later k6 test still shared the laptop with the system under test.

**Interview answer:** "Our first benchmark was partly measuring the load
generator. We added timing at each stage and moved load generation into the
cluster before drawing conclusions about the API."

Evidence: [component timings](engineering-notes.md#component-timing-diagnosis-november-13-2026),
[connection investigation](engineering-notes.md#connection-reuse-investigation-november-15-2026),
and [k6 baseline](engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes).

## 2. The API struggled before PostgreSQL did

**Problem:** The project plan expected database writes to become a bottleneck,
but we needed measurements rather than assumptions.

**Investigation:** In the direct-write baseline, one API pod and one database
pod ran against 30-second k6 tests. At a 500-pings/second target, no requests
failed and p95 was 33 ms. At 600, achieved throughput was about 502/second
and p95 rose to 3,929 ms. At 700, 10.9% of requests failed.

**Response:** We kept this direct-write setup as a baseline for comparison and
later introduced a Kafka-based ingestion path.

**Result and limitation:** API CPU was around one core under overload while
PostgreSQL used roughly 0.13-0.15 cores. This strongly suggests the API was
the limiting component in these runs, but we did not profile the exact
CPU-heavy code. Each rate was measured once on a shared laptop; 500/second
is a local observed clean rate, not a universal capacity limit.

**Interview answer:** "We expected the database to be the bottleneck, but
latency and CPU measurements pointed to the API first. That changed the
question from 'how do we fix PostgreSQL?' to 'how do we improve ingestion
and validate the result?'"

Evidence: [baseline measurements](engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes).

## 3. Overload caused Kubernetes to restart the API

**Problem:** At high load, the API became too busy to respond to health
checks, so Kubernetes restarted it. A restart during an already overloaded
test can make the situation worse.

**Response:** We added `/livez`, a lightweight endpoint that does not query
the database, for readiness and liveness checks. The database-aware `/health`
remained the startup check.

**Result and limitation:** This separated a process check from a database
check, but it did **not** solve overload: even `/livez` timed out during
heavy runs. A cheap probe alone cannot guarantee an overloaded app responds.

**Interview answer:** "We separated liveness from database health to avoid
making every probe depend on the database. The test also showed that health
checks can still fail if the application itself is saturated."

Evidence: [baseline findings](engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes),
[API deployment](../infra/kubernetes/phase1/api.yaml).

## 4. A timeout did not mean the ping was lost

**Problem:** A client may stop waiting even though the server completes the
write afterward. Retrying such a request can create a duplicate.

**Investigation:** In the 750-pings/second baseline test, approximately 1,760
pings counted as failed by the client were still stored in PostgreSQL.

**Response:** GeoPulse uses a vehicle ID and sequence number to identify a
ping. PostgreSQL has a partial unique index on that pair, and an existing
ping is not inserted again on retry. The Kafka writer confirms an offset only
after a successful database insert.

**Result and limitation:** This protects the database against duplicate
inserts for pings with the same vehicle and sequence number. Kafka itself may
still contain duplicates, and a timeout can leave the client unsure of the
outcome. This is not a blanket exactly-once or no-loss guarantee.

**Interview answer:** "A timeout is an unknown outcome, not proof of failure.
We used an idempotency key and a database uniqueness constraint so retries
of the same ping don't create extra rows."

Evidence: [baseline findings](engineering-notes.md#phase-1-baseline-where-it-breaks-in-kubernetes)
and [Kafka writer details](engineering-notes.md#phase-2-kafka).

## 5. A stopped database writer must not immediately lose incoming pings

**Problem:** If the writer cannot save pings to PostgreSQL for a while, the
system needs a place to hold incoming work until it recovers.

**Response:** The API can publish pings to Kafka, and a separate writer reads
them and saves them to PostgreSQL. The writer confirms Kafka offsets after
successful inserts. When a database connection fails, it retries rather than
confirming the unprocessed offset.

**Verification:** In a two-minute local test, the writer was stopped while
120 pings were accepted. No rows appeared during the outage; all 120 sequence
numbers were stored once after restart. Catch-up took 5.21 seconds including
pod startup. A separate connection-interruption test checked that the offset
stayed unconfirmed during the interruption and advanced after recovery.

**Limitation:** These are small, controlled tests, not proof of no loss for
every failure. Kafka retains messages for a configured time; it is not an
unlimited buffer.

**Interview answer:** "We decoupled receiving requests from database writes
with Kafka. We tested recovery by stopping the writer and checking that it
caught up, while being careful not to claim that one test proves durability
in every scenario."

Evidence: [writer recovery checks](engineering-notes.md#writer-recovery-check).

## 6. Faster API responses were not the same as completed database writes

**Problem:** In Kafka mode, an API success means Kafka acknowledged a ping;
it does not mean the separate writer has already stored it in PostgreSQL.
Looking only at HTTP latency could hide a growing writer backlog.

**Investigation:** At targets of 500, 600, and 700 pings/second, the Kafka
tests reported no failed or dropped requests and p95 values of 8.3, 6.1,
and 5.8 ms respectively. The writer lagged during each run and later reported
zero lag across all six partitions.

**Result and limitation:** Database row-count changes during individual runs
could include earlier backlog, so they do not prove delivery for each ping
in each run. The Kafka and earlier direct-write tests also used different
schema, software, and input details, so the comparison is indicative rather
than a controlled like-for-like experiment.

**Why did p95 fall as the target rate rose?** These were single 30-second
runs, so the observations do not establish that more traffic caused lower
latency. Run-to-run variation or warm-up could be factors, but their effects
were not measured. The k6 script also allocates more virtual users at higher
target rates. Repeat and alternate runs before drawing a conclusion; 700
pings/second was the highest Kafka target tested, not a proven ceiling.

**Interview answer:** "Kafka improved observed request latency in our local
tests, but acknowledgment and database completion are separate events. We
also watched consumer lag and avoided treating HTTP success as proof that
every ping had already reached the database."

Evidence: [Kafka comparison](engineering-notes.md#kafka-comparison-november-21-2026).

## 7. Broken messages needed a safe place for investigation

**Problem:** A Kafka message may contain malformed JSON, invalid data, or
even invalid UTF-8 bytes. Such messages cannot be processed normally, but
discarding them would lose useful evidence.

**Response:** The writer sends invalid messages to the dead-letter topic
`pings-dlq`, recording the reason, source topic/partition/offset, original
key, and original value as base64 so the exact bytes can be recovered.
Temporary database failures are retried instead of being treated as malformed
messages.

**Verification and limitation:** An isolated test checked invalid UTF-8,
empty bytes, and a null value, including their keys and source positions.
An oversized dead-letter envelope can still exceed Kafka's size limit; the
writer retries without confirming that source offset, potentially blocking
later processing. Automatic handling of this case is not implemented.

**Interview answer:** "We distinguished bad data from a temporary database
outage and preserved the exact bytes of bad messages for diagnosis. We also
documented that an oversized dead-letter message can block progress."

Evidence: [dead-letter behavior](engineering-notes.md#phase-2-kafka).

## 8. Live statistics needed to survive restarts and handle late data

**Problem:** Location updates can arrive late, and streaming jobs may restart.
Without a recovery strategy, live counts could be lost or replayed incorrectly.

**Response:** Spark groups pings by one-minute event-time windows, H3 area,
and vehicle, with a one-minute watermark for late data. Redis maintains
counts and speed sums using atomic updates. Spark checkpoints and Redis data
use persistent volumes, and the sink is designed to make replayed observations
idempotent.

**Verification and limitation:** A local recovery test verified that Redis
data survived a pod restart and Spark resumed from its checkpoint and ingested
a new batch. It did not test recovery from node or cluster loss.

**Interview answer:** "We used event time rather than just arrival time,
added a watermark to bound late-data handling, and persisted both the Spark
checkpoint and Redis data. We tested pod-level recovery but haven't proven
recovery from loss of the whole cluster."

Evidence: [Phase 3 details](engineering-notes.md#phase-3-live-statistics).

## 9. A full local stack competed for limited laptop memory

**Problem:** Kubernetes, Kafka, monitoring, the database, and other apps all
share the laptop's memory. Running everything together sometimes left less
than 1 GiB free.

**Response:** We capped Docker's Linux VM at 7 GB, added a monitoring toggle,
and checked free host memory before deploying workloads. Monitoring can be
left off during heavier development tests. We kept the planned architecture
instead of replacing the full project with a smaller one.

**Result and limitation:** The project can be developed incrementally, but
resource limits affect test conditions and are not equivalent to a
production cluster. Stopping pods may not immediately return VM memory to
Windows. During an early isolated Spark test, the pod was OOMKilled at its
768 MiB limit. A later local-mode test with a 1.5 GiB limit and fewer shuffle
partitions succeeded; because more than one setting changed, that test did
not isolate which change was responsible.

**Interview answer:** "We worked within a constrained development machine by
controlling resource usage and running only the components needed for each
test, while documenting that local performance isn't production capacity."

Evidence: [limited-memory notes](engineering-notes.md#running-with-limited-memory)
and the Phase 3 development session's local Spark test.

## 10. Stopping and restarting Kafka required operator awareness

**Problem:** On November 19, scaling the Strimzi Kafka node pool to zero did
not stop the brokers. The operator reported that the Kafka cluster must have
at least one node-pool replica.

**Response:** We restored the desired three-broker count, stopped the Strimzi
operators, and then stopped the broker pods while retaining their storage.
On restart, we started the operators again; they recreated the broker pods.

**Result and limitation:** The entity operator initially restarted while the
brokers were coming back, but later became ready, as did all three brokers.
An earlier cluster-operator restart issue had been observed separately; its
root cause was not established. Stopping pods is not a backup, and the local
volumes do not protect against losing the kind cluster.

On December 4, 2026, the cluster operator again restarted shortly before a
Phase 6 writer outage was confirmed. Its previous logs reported lost leader
election and an orderly shutdown with exit code 1; Kubernetes reported `Error`, not
`OOMKilled`. The operator and Kafka custom resource recovered to Ready, and
the broker restart counts did not change during the test. The reason for the
lost election is unknown; memory-pressure alerts were also observed, but
causation was not established. Recheck stability before further fault tests.

A later restart at 01:31:22 UTC followed a timeout accessing the Kubernetes
API during leader-election renewal. The underlying cause was not established.
All three node exporters had active major page-fault alerts and the host had
about 1.71 GiB available memory at a subsequent check. The nodes and Kafka
resource still reported Ready. Further broker and network fault injection was
deferred until the resource pressure and operator stability can be assessed;
the alerts do not by themselves prove why the API request timed out.

**Interview answer:** "An operator continually manages the desired state, so
stopping an operator-managed service requires understanding what the operator
supports. Scaling this Kafka node pool to zero was invalid; we retained its
desired configuration and checked recovery after restarting."

Evidence: November 19-20 session observations and
[Kafka storage notes](engineering-notes.md#phase-2-kafka).

## 11. Moving data to sharded storage without losing the original

**Problem:** Phase 4 needs to migrate pings from the original PostgreSQL
database to Citus, which distributes data across servers. New writes during
the copy or rollback after new writes could otherwise be missed.

**Response:** The migration creates a separate Citus cluster, pauses the API
during the copy, and keeps the original database for rollback. Before reusing a
migration marker, it compares all ordered ping rows in both databases. Rollback
also pauses the API and refuses to switch when the data differs, unless the
operator explicitly accepts leaving Citus changes behind. Other database
writers must be stopped separately.

**Sharding constraint:** Citus requires uniqueness constraints on distributed
tables to include the distribution column. The schema distributes
by `vehicle_id` and includes it in both the primary key and the unique
vehicle/sequence index. A vehicle-specific query can then target its shard,
while an all-vehicle count must gather results across shards.

**Result and limitation:** A live local migration copied 242,274 pings and
matching binary-export hashes verified the copied rows. A vehicle-keyed query
targeted one task, and an API canary verified a duplicate retry returned the
same ID. Controlled tests confirmed that divergent data blocks rollback and
marker reuse, while a matching-data rollback and subsequent cutover succeeded.
An isolated Kafka-to-Citus test confirmed that two acknowledged retries
produced one stored row. Later direct-write and Kafka-to-Citus load tests and
query measurements are recorded in the engineering notes. They were single
local runs, not production capacity or worker-failure tests.

**Deployment validation:** A partial API Deployment patch failed Kubernetes
server-side validation, so we used a complete Citus API manifest instead.
That manifest passed a server-side dry run, which checks the API object but
does not prove Citus startup, SQL compatibility, or migration correctness.

**Interview answer:** "For the shard migration, we retained the original data
and tested cutover and rollback separately. Comparing the complete datasets
prevented a stale marker or newer writes from silently hiding divergence."

Evidence: [Phase 4 details](engineering-notes.md#phase-4-sharding-with-citus)
and [prepared Citus schema](../infra/kubernetes/phase4/bootstrap.sql).

## 12. Spark streaming tests could not run on Windows

**Problem:** The Windows development environment could run static Spark
aggregation checks, but the streaming/checkpoint tests needed native Hadoop
libraries that were unavailable there.

**Response:** We skipped those process-level streaming tests on Windows and
ran the streaming and checkpoint paths on Linux instead.

**Result and limitation:** This allowed the integration behavior to be tested,
but a passing Windows test run alone does not validate Spark checkpoint
behavior. Linux-based tests and the separate Kubernetes recovery test provide
that coverage; they do not prove recovery from node or cluster loss.

**Interview answer:** "Spark's Windows environment lacked the native Hadoop
support required by the streaming tests. We kept the Windows static checks
and moved the checkpoint tests to Linux rather than treating skipped tests as
passing."

Evidence: [Phase 3 test notes](../README.md#phase-3-live-statistics) and
[Phase 3 recovery details](engineering-notes.md#phase-3-live-statistics).

## 13. The database writer and Spark had different timestamp rules

**Problem:** The database writer accepts a ping without `recorded_at` and
assigns the current time. Spark needs an explicit event timestamp so replaying
the same Kafka message does not change its window, so Spark skips such a ping.
Spark also logs and skips invalid records while the database writer publishes
its own dead-letter messages; a Spark skip does not guarantee a corresponding
DLQ entry.

**Response:** We extracted shared Kafka message parsing and validation for the
writer and Spark. Spark applies the additional explicit-timestamp requirement
and logs the Kafka topic, partition, and offset when it skips a record.

**Result and limitation:** The common parser reduces differences in core
validation, but the timestamp-policy difference remains. A record without
`recorded_at` can therefore be stored by the database writer but omitted from
live statistics, with no Spark-side DLQ guarantee.

**Interview answer:** "We found that the database writer's fallback timestamp
wasn't safe for deterministic event-time replay. Spark therefore requires an
explicit timestamp and logs skipped records, but the two consumers still have
different outcomes for that input. Aligning the producer schema and defining
a shared dead-letter policy remain follow-up work."

Evidence: [Phase 3 Kafka handling](engineering-notes.md#phase-3-live-statistics)
and [shared parser and source](../streaming/kafka_source.py).

## 14. A Kafka port-forward did not make broker addresses reachable

**Problem:** A host-side Kafka test using a bootstrap port-forward could not
connect to the brokers from Windows.

**Investigation:** Kafka clients use the bootstrap address to discover broker
addresses. The brokers advertised addresses that were reachable inside the
cluster, not from the host, so forwarding only the bootstrap connection was
not enough.

**Response:** We ran the test producer and Spark job inside kind, using an
isolated topic and Redis instance, instead of changing the broker listeners.

**Result and limitation:** The in-cluster Kafka-to-Spark-to-Redis check
produced the expected two-vehicle statistics. This did not make the Kafka
brokers directly accessible from the Windows host.

**Interview answer:** "Reaching a Kafka bootstrap endpoint doesn't guarantee
that a client can reach the broker addresses returned in metadata. We moved
the test inside the network where those advertised addresses resolved."

Evidence: the Phase 3 development session's host port-forward and isolated
cluster test, plus the [Kafka listener configuration](../infra/kafka/cluster.yaml).

## 15. Spark Operator could not start the custom image as expected

**Problem:** A Spark image that worked for a local-mode job did not initially
work when launched by the Spark Operator. Submission encountered an Ivy
dependency-cache permission problem, and the driver then exited because the
custom image did not implement the Operator's driver/executor entrypoint.

**Investigation:** We inspected the Operator submission and container startup
failures. Windows line endings also broke the shell entrypoint's shebang, and
a later driver attempt used the wrong deploy mode for the Operator's launch.

**Response:** We configured a writable Ivy directory, added driver and
executor dispatch to the image entrypoint, and used client mode for the
driver and the Kubernetes executor backend. Git attributes enforce LF line
endings for the shell script.

**Result and limitation:** The later Operator-based recovery test passed and
the live Spark application reached `RUNNING`. These fixes addressed the
observed startup failures; they are not proof that every image or Operator
version is compatible.

**Interview answer:** "A container image needs to implement the runtime
contract of the orchestrator launching it. We diagnosed startup, filesystem,
and line-ending failures separately rather than assuming a working local
Spark command would work under the Operator."

Evidence: [Spark image](../Dockerfile.streaming),
[entrypoint](../streaming/entrypoint.sh), [line-ending rule](../.gitattributes),
and [Spark application configuration](../infra/kubernetes/phase3/spark-application.yaml).

## 16. The Spark driver and executor needed the same checkpoint storage

**Problem:** Persisting a checkpoint was not enough for the recovery test:
the Spark executor could not access state-store files after a restart.

**Investigation:** The checkpoint volume was mounted on the driver but not on
the executor. The executor also needed the checkpoint path to access the
streaming state used by its tasks.

**Response:** We mounted the checkpoint PVC at the same path in both driver
and executor for the production and recovery-test applications.

**Result and limitation:** The isolated recovery test subsequently passed:
Redis retained its statistics after a pod restart, and Spark resumed from its
checkpoint and processed another batch. This tested pod-level recovery, not
loss of the node or cluster.

**Interview answer:** "A checkpoint's durability and its accessibility to
all processes that need it are different requirements. We fixed the missing
executor mount and verified restart behavior with an isolated recovery test."

Evidence: [production Spark application](../infra/kubernetes/phase3/spark-application.yaml),
[recovery application](../infra/kubernetes/phase3/spark-test-application.yaml),
and [recovery result](engineering-notes.md#phase-3-live-statistics).

## 17. A healthy dashboard did not mean the streaming path had data

**Problem:** After deploying the scoreboard, the dashboard loaded but showed
no statistics for the requested area and minute. The API was still in its
default PostgreSQL ingestion mode, which writes pings directly to the database
rather than publishing them to Kafka for Spark.

**Response:** For an end-to-end check, we explicitly deployed Kafka ingestion,
sent controlled pings, and checked the Redis-backed API and dashboard. We then
restored the PostgreSQL baseline mode as requested.

**Result and limitation:** Three test vehicles in the same H3 cell produced
an average speed of 30 km/h in the dashboard. The test confirmed that path for
the controlled input; a no-data response for a different area or minute is
not necessarily a failure.

**Interview answer:** "I separated service health from data-flow health: a
dashboard can be up even when its streaming source receives no events. We
verified ingestion mode and followed controlled events through each stage."

Evidence: [ingestion mode and dashboard setup](engineering-notes.md#phase-2-kafka)
and the Phase 3 end-to-end check in the development session.

## 18. The default test command tried to contact Kafka during collection

**Problem:** Running `pytest -q` in the offline Windows environment failed
before the suite ran because pytest collected `streaming/producer_test.py`.
That file is a cluster-side producer utility and starts its Kafka connection
when the module is imported.

**Response:** For the offline regression run, we explicitly excluded that
utility with `--ignore=streaming/producer_test.py`; the separate recovery
workflow runs the producer inside the cluster where Kafka is reachable.

**Result and limitation:** The offline suite passed with 68 tests passed and
2 skipped. The default collection behavior remains, and excluding the utility
does not validate the live producer or Kafka integration.

**Interview answer:** "Our default test discovery included a live producer,
so collection unexpectedly needed Kafka. We separated the offline regression
run from the cluster-side integration check and reported the limitation."

Evidence: [producer utility](../streaming/producer_test.py) and
[recovery workflow](../infra/kubernetes/phase3/test-recovery.ps1).

## 19. A benchmark chart obscured its own result

**Problem:** The chart's PostgreSQL legend overlapped the 10,000 ms timeout
label, making a measured result difficult to read.

**Response:** We moved the legend to an open area and regenerated the SVG
from the chart script rather than editing only the generated image.

**Result and limitation:** The legend and timeout label were separated without
changing the underlying benchmark values. Future chart changes should still be
checked visually.

**Interview answer:** "Benchmark results need to be understandable as well as
correct. We fixed the chart in its source so regeneration preserves the fix."

Evidence: [chart script](plot_benchmark_chart.py) and
[generated chart](img/p95-latency-vs-target-rate.svg).

## 20. Quickstart reliability needed a clean-install check

**Problem:** The first Quickstart block does not set `KUBECONFIG` in the
PowerShell session, raising the question of whether its deployment and load
test might accidentally target the user's default cluster.

**Investigation and response:** Both scripts set `KUBECONFIG` to the project
config internally. The separate Kafka block sets it explicitly because that
block also calls `kubectl` directly.

**Result and limitation:** Script inspection and PowerShell syntax checks passed,
but the exact Quickstart has not been run end to end on a clean cluster. A
fresh-install smoke test remains a follow-up, not a verified success.

**Interview answer:** "We checked which commands set their own cluster context
and distinguished static validation from an actual clean-install test."

Evidence: [Quickstart](../README.md#quickstart),
[deployment script](../infra/kubernetes/phase1/deploy.ps1), and
[load-test script](../infra/loadtest/run.ps1).

## 21. Cutover safeguards needed live verification

**Problem:** The prepared Citus API manifest referenced an older image that
did not include the vehicle-route endpoint. A migration marker or equal row
counts alone could also hide different data, and the baseline deployment could
switch the API away from Citus without checking for newer writes.

**Response and verification:** We built and loaded the current API image,
compared ordered binary exports with SHA-256 before marker reuse or rollback,
and made baseline deployment require the guarded rollback first. Live tests
confirmed that a baseline-only ping blocked marker reuse, a Citus-only ping
blocked rollback, and the matching-data rollback and cutover succeeded.

**Additional issue:** A PowerShell here-string sent CRLF to Linux Bash, causing
`set -o pipefail` to fail. Normalizing carriage returns fixed the actual
rollback comparison; both refusal and successful rollback were then exercised.

**Limitation:** The guard cannot stop external writers and does not merge
divergent databases. Kafka writer integration with Citus remains untested and
is not provided by the current deployment.

**Interview answer:** "A marker tells you a migration ran, not that two
databases still match. We verified the actual data, tested both safe and
refused rollback paths, and prevented another deployment script from bypassing
the guard."

Evidence: [Citus validation](engineering-notes.md#local-validation),
[migration](../infra/kubernetes/phase4/migrate.yaml), and
[rollback](../infra/kubernetes/phase4/rollback.ps1).

## 22. Kafka-to-Citus testing needed isolation and memory headroom

**Problem:** A live end-to-end test should not replay or delete the normal
Kafka topic or consumer group. Additional test pods would also compete with the
running Spark and Citus workloads on the same laptop.

**Investigation and response:** The existing writer's schema initialization
succeeded against Citus. Its normal consumer group's committed offsets matched
the end offsets on all six partitions when checked. The API and writer now
accept a configurable Kafka topic, defaulting to `pings`, so a test can
use a separate topic. Invalid messages still go to the shared DLQ.

**Result and limitation:** The free host memory initially fell below the
2.25 GiB deployment guard. With permission, we paused Spark while keeping its
checkpoint and Redis volumes; available Linux VM memory increased. In an
isolated test, two Kafka-acknowledged retries produced one Citus row and the
writer committed the offset. We removed the test topic, group, pods and row,
then restored Spark to `RUNNING`. This is not a high-rate or failure test.

**Safe mode switching:** A separate script switches the Citus API and writer to
Kafka. Before returning to direct Citus writes, it pauses the API and checks
that committed offsets have reached the ends of all partitions. An isolated
pending-message test confirmed that the check times out instead of declaring
the writer drained. Other producers and consumers must be stopped separately,
and messages already lost to retention cannot be recovered by this check.

**Interview answer:** "Before testing the new storage path, we checked the
existing consumer offsets and used an isolated topic for an end-to-end test.
Before changing modes, we also made draining explicit so Kafka acknowledgments
are not mistaken for completed database writes."

Evidence: [Kafka topic configuration](engineering-notes.md#phase-4-sharding-with-citus),
[API](../app/main.py), and [writer](../app/kafka_writer.py).

## 23. The load-test runner measured the wrong database after Citus cutover

**Problem:** The existing load-test script always counted rows and measured
database CPU on the original PostgreSQL pod, even when the API used Citus.
That would make a Citus result misleading.

**Response and verification:** The runner now checks the API's database secret,
queries the matching database, and sums CPU across the Citus coordinator and
workers. A small 5-second run targeting 5 pings/s accepted and stored 26
requests; its uniquely identified test rows were removed.

**Limitation:** This was a smoke check, not a Citus capacity benchmark. In
Kafka mode, an HTTP acknowledgment and a database write happen at different
times, so the row-count difference during a run is not proof of per-ping
delivery.

**Interview answer:** "After changing the storage backend, we checked that the
benchmark was still measuring the system under test rather than the old
database. We verified the new measurement path with a small run before making
any performance claims."

Evidence: [load-test runner](../infra/loadtest/run.ps1) and
[Citus validation](engineering-notes.md#local-validation).

## 24. A fast Kafka acknowledgment hid the Citus writer backlog

**Problem:** A successful Kafka-mode HTTP response confirms Kafka accepted a
ping, not that the Citus writer has stored it. Comparing that latency directly
to a synchronous database write can hide accumulated work.

**Investigation:** An isolated 30-second test targeted 500 pings/s. All
15,001 requests were acknowledged, with no failed or dropped requests, and
HTTP p95 was 7.3 ms. The writer initially had 7,902 offsets remaining after the
run; it later reached zero and the Citus test-prefix count reached 15,001.

**Response and limitation:** We checked offsets and stored rows after the run,
then removed only the isolated test resources and rows. Matching counts are not
proof that every individual ping arrived. In a separate direct-write Citus
run at a 600/s target, 7.77% of requests failed and 2,293 iterations were
dropped; those modes and runs were not a controlled comparison.

**Interview answer:** "Kafka gave a fast acknowledgment, but the writer had
thousands of offsets left after the load stopped. We waited for the consumer
to catch up and checked storage separately instead of equating HTTP latency
with completed database writes."

Evidence: [Citus load and query measurements](engineering-notes.md#citus-load-and-query-measurements).

## 25. Phase 5 could not be deployed to the offline local cluster

**Phase and date:** Phase 5, December 4, 2026.

**Problem:** The Terraform CLI was not available on `PATH`, and the saved
GeoPulse kubeconfig pointed to a Kubernetes API that refused connections.
This prevented a live KEDA deployment.

**How we investigated it:** The available `kubectl` client reported version
1.36.1, but no server version was returned. A read-only node query also could
not connect to the API. No cluster resources were changed.

**What we changed:** Added Terraform configuration for the KEDA Helm release
and Kafka writer `ScaledObject`, plus a guarded deployment script. The script
requires Terraform 1.10+, checks the cluster/Kafka/Citus prerequisites, and
requires at least 3 GiB of free Windows host memory before applying.

**Verification:** A checksum-verified temporary Terraform 1.10.5 CLI passed
`fmt -check`, `init -backend=false`, and `validate`; its generated
`.terraform.lock.hcl` records the Helm provider checksums. The Helm chart lint
and template render passed, as did PowerShell parsing. No cluster resources
were changed.

**Solution and follow-up:** Start Docker Desktop and the GeoPulse kind cluster,
then run `infra/kubernetes/phase5/deploy.ps1`. Live KEDA installation,
backlog-driven scaling, and recovery measurements still need to be verified.

**Interview answer:** "I prepared and validated a guarded, Terraform-managed
KEDA scaler, but I did not claim live behavior from configuration alone. The
local cluster was offline, so I left installation and scaling measurements as
follow-up validation."

Evidence: [Phase 5 deployment](../infra/kubernetes/phase5/deploy.ps1),
[Terraform configuration](../infra/terraform/phase5/main.tf), and
[engineering notes](engineering-notes.md#phase-5-backlog-autoscaling).

## 26. Phase 5 preflight blocked by cluster version and resource headroom

**Phase and date:** Phase 5, December 4, 2026.

**Problem:** Once Docker Desktop started, the GeoPulse cluster became
reachable, but Phase 5 prerequisites were not met. The API was using direct
Citus writes and no Kafka writer Deployment existed. The server was Kubernetes
1.37, outside the tested Kubernetes 1.34-1.36 range for the pinned KEDA
2.21.1 chart. Free Windows host memory was 0.62 GiB, then 0.90 GiB after a
30-second recheck, below both the 2.25 GiB Phase 4 Kafka-mode guard and the
3 GiB Phase 5 guard.

**How we investigated it:** Read-only checks confirmed the three nodes were
Ready and Kafka/the six-partition `pings` topic were Ready. Workloads were
restarting after Docker startup but recovered to Running; a number of pods had
recent restarts. The live Spark driver and executor were using about 1.8 GiB
of configured memory across two pods. At the user's request, the Spark
application was stopped, along with the unused Phase 1 PostgreSQL standby,
Phase 3 Redis, and Spark Operator deployments. Their PVCs remain Bound. Windows
free memory rose from 1.82 GiB to 2.42 GiB; Linux reported 2.1 GiB available.
No database, Kafka broker, API, Docker, or WSL process was stopped.

**Solution and follow-up:** At the user's request, proceeded as an explicitly
experimental local trial: added an opt-in for Kubernetes 1.37 and used lower,
per-run memory thresholds while retaining the default deployment guards. Kafka
mode and its Citus writer became Ready. Terraform then initially failed to
locate KEDA because the Helm repository cache referenced a missing Spark
Operator index; refreshing Helm indexes resolved it. KEDA 2.21.1 installed,
the Kafka `ScaledObject` reports Ready, and its HPA reads zero lag against the
1,000-message target with one writer replica. KEDA itself logs that Kubernetes
1.37 is untested. No backlog/load test was run because free host memory was
limited; scaling behavior and recovery remain unmeasured. The default KEDA
version and 3 GiB memory guards remain unchanged, and the 1.37 override is
limited to that minor version.

The SparkApplication, Phase 1 PostgreSQL standby, Phase 3 Redis, and Spark
Operator deployments remain paused with their PVCs intact. Restore them after
the autoscaling work by scaling the PostgreSQL and Redis StatefulSets and Spark
Operator Deployments back to one, then reapply the Phase 3 SparkApplication
manifest. Kafka retention is 24 hours, so prolonged Spark downtime may omit
live-statistics windows.

**Interview answer:** "I checked cluster readiness, Kafka, Citus, Helm, and
host memory before deploying KEDA. Because Kubernetes 1.37 is outside KEDA
2.21.1's tested range, I used an explicit opt-in and kept the default guard
strict. The ScaledObject and HPA became ready, but I did not claim load-driven
scaling measurements without safe memory headroom."

Evidence: [Phase 5 deployment](../infra/kubernetes/phase5/deploy.ps1),
[Phase 4 Kafka-mode switch](../infra/kubernetes/phase4/kafka-mode.ps1), and
[engineering notes](engineering-notes.md#phase-5-backlog-autoscaling).

## 27. Phase 5 load test saturated the API and exposed a writer rebalance exit

**Phase and date:** Phase 5, December 4, 2026.

**Problem:** A bounded local test requested 500 pings/s for 20 seconds. KEDA
successfully scaled the writer from one to two replicas after Kafka lag crossed
the 1,000-message target, but the API could not sustain the offered load.

**How we investigated it:** k6 reported 8,341 requests, 7,971 accepted
responses, 4.44% failed responses, 1,659 dropped iterations, 285.4 achieved
requests/s, and 9,385 ms p95 latency. API health probes timed out during the
test. During a consumer-group rebalance, one writer exited with
`CommitFailedError` and Kubernetes restarted it. After the backlog drained,
8,313 test rows were present with unique `(vehicle_id, sequence_number)` keys;
the test rows were removed using their unique run ID. `kubectl top` could not
provide node or pod metrics because the cluster's metrics API was unavailable.

**Solution and follow-up:** Added a narrow `CommitFailedError` catch around
offset commit so a rebalance does not terminate the writer; the focused Kafka
writer suite passes (22 tests). The regression test verifies that processing
continues after the commit failure. Built and deployed
`geopulse-api:0.4.2`; the writer Deployment is Ready at one replica with no
restart. The rollout logged group-rebalance heartbeat warnings, but no
`CommitFailedError` appeared in the new pod's log. No messages were in flight
during rollout, so a controlled live-message rebalance test remains before
marking Phase 5 complete. The HPA held two replicas through its ten-minute
stabilization window, then returned to one ready writer. Do not treat this
overloaded API run as a capacity result.

**Interview answer:** "KEDA scaled on Kafka lag as configured, but a bounded
end-to-end load test exposed API saturation and a writer exit during consumer
rebalancing. I fixed the writer's handling of the commit error and added a
regression test; deployment and safe recovery validation remain before I claim
the phase is complete."

Evidence: [load-test and Phase 5 measurements](engineering-notes.md#phase-5-backlog-autoscaling),
[writer fix](../app/kafka_writer.py), and
[writer regression test](../tests/test_kafka_writer.py).

## 28. Concurrent writer startup deadlocked on schema DDL

**Phase and date:** Phase 5, December 4, 2026.

**Problem:** A 12,000-record Kafka burst exercised the configured six-writer
maximum and drained successfully, but one writer restarted once with a
PostgreSQL deadlock while adding `sequence_number` to `pings`.

**How we investigated it:** API and writer startup paths independently ran the
same table and index DDL. When several writer replicas started together, their
concurrent `ALTER TABLE` statements contended for `AccessExclusiveLock`. The
failure was an application exit, not an OOM kill. The six-pod run ultimately
stored all 12,000 distinct `(vehicle_id, sequence_number)` keys; its test rows
were removed.

**Solution and verification:** Moved schema DDL into
[`app/database.py`](../app/database.py) and acquired a PostgreSQL
transaction-scoped advisory lock before running it. Both API and writer now
use this initializer. Added a focused test verifying the lock is the first
statement in the database initialization transaction. Image
`geopulse-api:0.4.3` passed a repeated six-writer startup test: lag drained,
all 12,000 records were stored exactly once, and no database deadlock occurred.
That run exposed a separate unhandled commit error, tracked in problem 29.

**Interview answer:** "Scaling Kafka writers to six exposed concurrent schema
initialization deadlocking on PostgreSQL DDL. I centralized the initializer
and serialized it with a transaction advisory lock; the six-writer validation
confirmed that the DDL deadlock no longer recurs."

Evidence: [shared initializer](../app/database.py), [API startup](../app/main.py),
[writer startup](../app/kafka_writer.py), and
[database regression test](../tests/test_database.py).

## 29. Writer exited when a partition was reassigned before commit

**Phase and date:** Phase 5, December 4, 2026.

**Problem:** During the six-writer validation, one writer exited with
`aiokafka.errors.IllegalStateError: Partition ... is not assigned` from
`consumer.commit()`. The record had already been stored, but a rebalance had
reassigned its partition before the offset commit.

**How we investigated it:** The terminated-container traceback identified the
commit call, and the new container logs showed rebalances. The database
contained all 12,000 test keys exactly once; their unique run prefix was
removed after verification. This was distinct from the DDL deadlock, which did
not recur with the advisory lock.

**Solution and verification:** The writer now logs and continues for
`IllegalStateError` messages indicating no current partition assignment or a
reassigned partition; unrelated `IllegalStateError` cases are re-raised. The
rebalance regression test covers both `CommitFailedError` and the observed
assignment error. The focused database, API, and writer suite passes (38
tests). Image `geopulse-api:0.4.5` passed a live 12,000-record test: HPA scaled
from one to six Ready writers, lag drained to zero, all keys were unique, and
no writer restarted. The test rows were removed and verified absent; KEDA was
restored to min one/max six and the 600-second stabilization window.

**Interview answer:** "The schema-lock fix eliminated the six-pod DDL
deadlock, but scale-up then exposed a second rebalance case where a commit
target was no longer assigned. I handle only that known assignment error and
keep unexpected illegal states visible; the final six-writer run completed
without a restart or unhandled commit error."

Evidence: [commit handling](../app/kafka_writer.py),
[rebalance regression test](../tests/test_kafka_writer.py), and
[Phase 5 measurements](engineering-notes.md#phase-5-backlog-autoscaling).

## 30. OpenTelemetry context import blocked test collection

**Phase and date:** Phase 6, December 4, 2026.

**Problem:** The first observability test run could not collect the API or
writer tests because the W3C trace-context propagator was imported from a
module path that is not provided by the installed OpenTelemetry packages.

**Solution and verification:** Import
`TraceContextTextMapPropagator` from
`opentelemetry.trace.propagation.tracecontext`. The API and writer test files
then collected and passed (39 tests).

**Limitation:** This verified context injection/extraction in unit tests, not
export to a live Jaeger service.

Evidence: [OpenTelemetry context setup](../app/observability.py),
[API and writer tests](../tests/test_kafka_writer.py).

## 31. Broker quorum inspection triggered an out-of-memory restart

**Phase and date:** Phase 6, December 4, 2026.

**Problem:** A `kubectl exec` launched Kafka's JVM-based
`kafka-metadata-quorum.sh` inside broker 0. The command exited 137, and
Kubernetes reported the broker's last termination reason as `OOMKilled`.

**How we investigated it:** Broker 0 temporarily became unready and restarted.
After recovery, all three broker pods were Ready; the Kafka custom resource
and `pings` topic also reported Ready. Host free memory was 2.07 GiB. No
observability workloads or test pings had been applied.

**Response and limitation:** We stopped Phase 6 deployment and chaos work and
waited for broker 0 to become Ready. This confirms service readiness, not
replica ISR state or absence of data loss. Avoid running JVM diagnostics inside
brokers under memory pressure; use Kafka exporter metrics or a separately
budgeted client after increasing headroom.

Evidence: the December 4 `kubectl` pod status for
`geopulse-brokers-0` (`lastState.reason=OOMKilled`), Kafka custom-resource and
topic readiness, and [Phase 6 limitations](engineering-notes.md#phase-6-observability-and-controlled-failure-testing).

## 32. Prometheus could not discover GeoPulse scrape targets

**Phase and date:** Phase 6, December 4, 2026.

**Problem:** The API ServiceMonitor selected a label missing from the API
Service. The Kafka exporter also had no Service for its ServiceMonitor to
select.

**Solution and verification:** Both API Service manifests now carry the
matching label. The Kafka exporter uses a PodMonitor targeting its existing
labelled pod and metrics port. Prometheus reported both targets up and
returned API request samples and all six writer lag samples.

**Limitation:** A healthy scrape does not by itself prove alerts or dashboards.

Evidence: [API service](../infra/kubernetes/phase4/api-citus.yaml) and
[monitoring rules](../infra/monitoring/phase6-rules.yaml).

## 33. Alertmanager could not start and resolved alerts were not logged

**Phase and date:** Phase 6, December 4, 2026.

**Problem:** Helm merged the chart's default Watchdog route, which referenced a
`null` receiver missing from the overridden receiver list. After adding that
receiver, firing notifications appeared in the API log, but resolved
notifications did not: Uvicorn's default logging filters INFO from the
application logger.

**Solution and verification:** Preserve the chart's `null` receiver and send
alert messages through Uvicorn's configured logger. A regression test
reproduces the default logging configuration. A temporary Prometheus rule
then fired and resolved through Alertmanager, and both events appeared in
the API logs; the rule was removed.

**Limitation:** This tests a synthetic alert, not a real workload failure.

Evidence: [monitoring values](../infra/monitoring/values.yaml),
[alert endpoint](../app/main.py), and [API tests](../tests/test_api.py).

## 34. A zero error rate appeared as missing data

**Phase and date:** Phase 6, December 4, 2026.

**Problem:** Grafana showed "No data" for API server errors even though
requests were being served successfully.

**Investigation:** No 5xx counter series existed, so the Prometheus sum over
that series returned no result rather than zero. The denominator for total
traffic did have data.

**Solution and verification:** Use a zero-valued fallback for the absent
error series, while leaving missing total-traffic data visible as missing.
The dashboard then rendered a zero error rate. Synthetic `promtool` queries
also verified zero errors, a 10 percent error rate, and absent traffic.

**Limitation:** The fallback is not a substitute for monitoring whether
Prometheus can scrape the API.

Evidence: [Phase 6 dashboard](../infra/monitoring/phase6-dashboard.yaml).

## 35. Spark timestamp checks used the host's local clock

**Phase and date:** Phase 7, December 4, 2026.

**Problem:** A local Spark test collected a generated UTC timestamp into a
Python `datetime` whose displayed hour was shifted to the Windows host's
local timezone. Checking `.hour` in Python made deterministic 08:00/18:00 UTC
backfill events appear to have the wrong time.

**Investigation and response:** Spark stores `TimestampType` values without a
Python timezone marker when collecting rows. The test now evaluates
`hour(recorded_at)` inside the Spark session configured for UTC, and uses
timezone-aware values for test input when asserting UTC analytics.

**Result and limitation:** The generated dataset is deterministic and the
Spark-side hour check passes. This was a local test interpretation issue, not
evidence of a production timestamp defect; the backfill has not yet been
written to Iceberg.

**Interview answer:** "Spark's SQL timezone and Python's displayed datetime
were not the same view of the timestamp. We asserted event hours in Spark
under UTC instead of deriving them from a timezone-naive collected value."

Evidence: [backfill generator](../streaming/backfill.py) and
[Phase 7 tests](../tests/test_lake_archive.py).

## Template for the next problem

```text
## Title
Phase and date:
Problem:
How we investigated it:
What we changed:
How we verified it:
Result and remaining limitations:
Interview answer:
Evidence (files, tests, or measurements):
```

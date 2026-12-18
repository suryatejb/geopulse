# GeoPulse upgrades: results

This page records what the upgrades in [the upgrade plan](upgrade-1.md) actually
produced when they ran on AWS. Results come from real sessions; times are UTC. Costs
are estimates from the prices shown at launch, not billed amounts. Problems and
decisions along the way are in [the upgrade lessons](upgrade-lessons.md).

**About the images:** none are hand-taken screenshots. Each one is rendered from real
terminal output by [tools/docs-capture/](../tools/docs-capture/) after private values
were replaced. The results images come from the run's saved log, turned into tables by
[streaming/lakehouse/report.py](../streaming/lakehouse/report.py), which prints the
logged values without changing them. The image header shows when the output was
recorded.

**Contents:**

- [Upgrade 1: lakehouse at real scale](#upgrade-1-lakehouse-at-real-scale)
  - [Results at a glance](#results-at-a-glance)
  - [What ran where](#what-ran-where)
  - [Sessions](#sessions)
  - [Six table layouts](#six-table-layouts)
  - [Query results](#query-results)
  - [Why Athena scanned the least on the untuned table](#why-athena-scanned-the-least-on-the-untuned-table)
  - [Iceberg features](#iceberg-features)
  - [Write-Audit-Publish and backfill](#write-audit-publish-and-backfill)
  - [One copy of each ping, and why the key includes the topic](#one-copy-of-each-ping-and-why-the-key-includes-the-topic)
  - [Teardown and cost](#teardown-and-cost)
  - [Not done, and what I'd change](#not-done-and-what-id-change)

---

## Upgrade 1: lakehouse at real scale

### Results at a glance

- **202,291,652 pings** (15,000 vehicles over 7 days, one ping every 5 seconds while
  driving), generated on the machine and written as an Iceberg table on S3 with the
  Glue catalog.
- **Six layouts, same answers:** an untuned table of 10,000 small files, then
  compaction, partitioning by day, bucketing by vehicle, sorting by area and a target
  file size. Every query gave the same answer on every layout, on Spark and on Athena.
- **Spark:** the whole-table query went from 69.8 s to 4.4 s, almost all of it from
  compaction. One-vehicle queries went from 0.87 s and 2.80 s to about 0.4 s, reading
  1 file instead of 240 and 1,155.
- **Athena:** tuning cut the bytes scanned for the per-area query (191 to 48.5 MB) and
  the whole-table query (535 to 340 MB), but for three of the five queries the
  **untuned** table scanned the least. [Why that likely happened](#why-athena-scanned-the-least-on-the-untuned-table).
- **Iceberg features:** 6 of 6 proofs passed (19 checks): schema evolution, time
  travel, branches and tags, MERGE, partition evolution and a row-level delete that
  leaves no copy behind after snapshots expire.
- **Write-Audit-Publish:** a good day was published; a day written with a planted bug
  (no deduplication) failed 2 of 5 checks and was **not** published, and the table
  readers see stayed exactly as it was.
- **Backfill:** run twice over the same two days, it gave identical rows (same count,
  same checksum), and the day outside the range was untouched.
- **Teardown:** the machine stopped itself when the run ended; everything else was
  destroyed afterwards, and the leftover checks found nothing.

### What ran where

- **One EC2 Spot machine** (16 vCPUs, 64 GiB) in us-east-1, in its own small VPC with
  no inbound access. Terraform is in
  [infra/terraform/aws/lakehouse/](../infra/terraform/aws/lakehouse/); the session
  script is [infra/lakehouse/session.ps1](../infra/lakehouse/session.ps1).
- **The machine runs the session by itself.** At start-up it downloads the code archive
  from S3, checks its SHA-256 against the value in the plan, builds the Spark image,
  runs everything, uploads a status file and the logs to S3 every 2 minutes, and shuts
  down (which terminates it) when the run ends or after a time limit. I watched from
  the laptop by reading the status file in S3; the run needed no connection to the
  machine.
- **Spark 4.0 with Iceberg 1.12** in Docker on that machine, one driver with 44 GB of
  memory. The table lives on S3 with the Glue catalog.
- **Athena** (engine version 3) read the same table through its own workgroup, which
  cancels any query that would scan more than 20 GB.
- **The data is generated, not copied.**
  [generator.py](../streaming/lakehouse/generator.py) derives every value from a hash
  of the vehicle, day, trip and step, so the same settings give the same rows. Like
  the real archive, it includes late pings (0.3%), borderline ones (0.1%), API retries
  that arrive twice (0.2%) and invalid rows (0.01%).
- The code is in [streaming/lakehouse/](../streaming/lakehouse/): `layout.py` (the six
  layouts), `queries.py` (the five queries), `features.py`, `wap.py` and `main.py`.

### Sessions

| Session | Date | What happened |
|---|---|---|
| 1 | 2026-12-17 | No capacity for the machine type in us-east-1a (the apply retried for about 50 minutes); moved to us-east-1f. The machine then started, but every command sent to it through Systems Manager was refused with AccessDenied, so the run never started. Torn down. |
| 2 | 2026-12-17 to 18 | A new self-running design, launched from an EC2 Fleet so that several instance types and zones could be tried. The fleet request was rejected twice before any machine started. Torn down. |
| 3 | 2026-12-18 | A plain Spot instance, with up to three pre-approved type and zone candidates. The first candidate (m5.4xlarge in us-east-1f) started first time; the run took 60 minutes, ended with exit code 0 and the machine stopped itself. |

What went wrong in sessions 1 and 2, and what I changed, is in
[the upgrade lessons, entries 13 to 17](upgrade-lessons.md#13-the-apply-waited-50-minutes-for-capacity-that-did-not-exist).

The rest of this section is session 3.

### Six table layouts

The run starts with a deliberately untuned table and changes one thing at a time. The
`change` column is the code's own description of each step:

![The six layout steps: from 10,000 files and 9.38 GB to 114 files and 7.81 GB, with the row count the same at every step](img/upgrade1/upgrade1-steps.png)

- **baseline:** 10,000 files of 0.7 to 1.2 MB, written in the order the pings reached
  Kafka (645 s to generate and write).
- **compact:** the 10,000 files bin-packed into 18 files of up to 512 MB.
- **day:** partitioned by the day the ping was recorded (7 partitions, 14 files).
- **bucket:** also partitioned into 16 buckets by vehicle (112 partitions).
- **sort:** each file sorted by H3 cell and time. The table shrank from 9.39 to 7.80 GB,
  most likely because sorted columns compress better.
- **file_size:** a 64 MB target file size (114 files).

### Query results

The same five questions ran on every layout, on both engines:

| Query | The question |
|---|---|
| `vehicle_window` | one vehicle's pings over two hours |
| `cell_hour` | per-cell statistics for one hour (all cells) |
| `vehicle_trips` | one vehicle's trips on one day (a new trip after a 5-minute gap) |
| `cell_day` | one cell's traffic over one day |
| `daily_totals` | pings, vehicles and average speed per day (the whole table) |

Spark ran each query 3 times and I report the median. "Files read" is how many files
Iceberg decided to open, out of all files in the table:

![Spark: files read and median seconds for each query on each layout; daily_totals falls from 69.833 s on 10,000 files to 4.433 s on 114](img/upgrade1/upgrade1-spark-queries.png)

Athena ran each query once. It reports the bytes it scanned, not files:

![Athena: MB scanned and seconds for each query on each layout; the baseline scanned the least for vehicle_window, cell_hour and vehicle_trips](img/upgrade1/upgrade1-athena-queries.png)

### Why Athena scanned the least on the untuned table

On the 200-million-row run, tuning the table layout made four of the five Spark
queries clearly faster, but Athena read the fewest bytes for three of the five queries on the **untuned** baseline
table. This section sets out what I measured, what the code shows about how the
baseline is laid out, and the explanation I think is most likely. I could not reproduce
the explanation, so it stays labelled as likely.

Each engine is compared only with itself. The two "bytes" figures measure different
things, so they can't be compared across engines:

- Spark's **planned bytes** is the full size of every file Iceberg decided to open.
- Athena's **bytes scanned** is what Athena actually read: it reads only the columns a
  query needs, and can skip parts of a file.

#### What I measured

All numbers come from the run's saved log (2026-12-18, one m5.4xlarge machine).
Spark ran each query 3 times and I report the median. Athena ran each query **once**,
so its times are single measurements of about one to five seconds, and small
differences between them mean little.

**Athena, bytes scanned (MB) and time (s), one run each:**

| Step | vehicle_window | cell_hour | vehicle_trips | cell_day | daily_totals |
|---|---|---|---|---|---|
| baseline | **1.9** (1.76 s) | **13.5** (2.33 s) | **5.7** (1.28 s) | 191.1 (1.79 s) | 535.3 (2.91 s) |
| compact | 106.6 (1.45 s) | 441.4 (3.86 s) | 115.3 (1.97 s) | 673.0 (1.89 s) | 543.2 (2.12 s) |
| day | 35.6 (1.34 s) | 134.1 (2.95 s) | 44.0 (1.28 s) | 190.3 (1.83 s) | 544.8 (3.09 s) |
| bucket | 9.8 (1.20 s) | 143.9 (1.49 s) | 10.2 (0.89 s) | 91.4 (2.05 s) | 474.3 (2.40 s) |
| sort | 9.0 (1.08 s) | 107.3 (2.13 s) | 9.3 (1.09 s) | **48.5** (1.85 s) | **339.5** (4.78 s) |
| file_size | 9.0 (1.12 s) | 107.3 (1.59 s) | 9.3 (1.41 s) | **48.5** (2.41 s) | **339.5** (2.40 s) |

**Spark, files read of all files, and median time (s):**

| Step | vehicle_window | cell_hour | vehicle_trips | cell_day | daily_totals |
|---|---|---|---|---|---|
| baseline | 240 / 10,000 (0.87 s) | 131 / 10,000 (0.69 s) | 1,155 / 10,000 (2.80 s) | 1,443 / 10,000 (4.01 s) | 10,000 / 10,000 (69.83 s) |
| compact | 11 / 18 (0.85 s) | 11 / 18 (0.96 s) | 12 / 18 (0.96 s) | 12 / 18 (1.54 s) | 18 / 18 (5.16 s) |
| day | 2 / 14 (0.79 s) | 2 / 14 (0.83 s) | 2 / 14 (0.60 s) | 2 / 14 (0.86 s) | 14 / 14 (4.85 s) |
| bucket | 1 / 112 (0.43 s) | 16 / 112 (0.72 s) | 1 / 112 (0.44 s) | 16 / 112 (0.73 s) | 112 / 112 (4.61 s) |
| sort | 1 / 108 (0.38 s) | 16 / 112 (0.58 s) | 1 / 108 (0.42 s) | 16 / 112 (0.63 s) | 112 / 112 (4.41 s) |
| file_size | 1 / 114 (0.39 s) | 16 / 114 (0.72 s) | 1 / 114 (0.40 s) | 16 / 114 (0.65 s) | 114 / 114 (4.43 s) |

Every step gave the same answers as the baseline on both engines.

What these numbers show, engine by engine:

- **Spark:** tuning helped four of the five queries clearly. The whole-table
  `daily_totals` went from 69.8 s to 4.4 s, almost all of it from compaction (10,000
  small files down to 18). The one-vehicle queries went from 0.87 s and 2.80 s to
  about 0.4 s, and `cell_day` from 4.0 s to 0.6 s. `cell_hour` did not improve: 0.69 s
  on the baseline, between 0.58 and 0.96 s on the tuned layouts, and 0.72 s at the
  last step. It already read only 131 small files on the baseline.
- **Athena, bytes:** tuning reduced the bytes scanned only for `cell_day` (191 to
  48.5 MB, the query the sort by cell was designed for) and for `daily_totals` (535 to
  340 MB). For `vehicle_window`, `cell_hour` and `vehicle_trips`, the baseline scanned
  the least, and compaction made it much worse before the later steps won part of it
  back.
- **Athena, time:** no consistent trend. With one run per query I don't claim that
  tuning made Athena faster or slower.

#### What the code shows about the baseline

The baseline is called "naive", but it isn't random. `layout.write_baseline`
([layout.py](../streaming/lakehouse/layout.py)) writes it like this:

```python
rows.repartitionByRange(files, "source_partition", "kafka_timestamp")
    .sortWithinPartitions("source_partition", "kafka_timestamp")
```

and the generator ([generator.py](../streaming/lakehouse/generator.py)) sets:

- `source_partition` to a hash of `vehicle_id` over 6 Kafka partitions, so each Kafka
  partition holds about one sixth of the vehicles;
- `kafka_timestamp` to the ping's recorded time plus 0.05 to 1.5 seconds for 99.6% of
  pings (0.4% arrive 50 to 600 seconds late, and retried copies 1 to 30 seconds later).

So each baseline file holds the pings of **one Kafka partition over a short stretch of
time**, sorted by arrival, which is almost the same as sorted by recorded time.
Arithmetic from those numbers: 10,000 files over 6 partitions is about 1,667 files per
partition. The pings cover 7 days of 14 driving hours (98 hours), so each file covers
about 3.5 minutes. The measured file sizes were 0.7 to 1.2 MB, far below Iceberg's
default Parquet row-group size of 128 MB, so each baseline file is a single row group.

Spark's file counts fit this:

- A 2-hour window should touch about 120 / 3.5 × 6 ≈ 210 files by time alone. Spark
  read 240 for `vehicle_window` (late pings widen some files' time ranges).
- A whole day should touch about 14 h / 3.5 min × 6 ≈ 1,440 files. Spark read 1,443 for
  `cell_day`.
- `vehicle_trips` read 1,155 for a whole day, fewer than 1,440. That fits the vehicle
  ID statistics removing some files as well: vehicle 42 is near the bottom of the ID
  range, so files whose lowest vehicle ID is above it can be skipped. I didn't check
  this directly.

In other words, for questions about a time window the baseline is already well
clustered by time, because arrival order is nearly time order.

#### Likely explanation for Athena (not reproduced)

I think three things together explain the Athena numbers:

1. **The baseline's small files skip well by time.** Each file is one row group
   covering about 3.5 minutes. A reader that checks the time range of each row group
   can skip almost all of the table for a 2-hour or 1-hour window.
2. **Athena reads only part of each file it keeps.** For `vehicle_window`, Athena
   scanned 1.9 MB across roughly 240 candidate files: about 8 KB per file, against an
   average file size of 0.94 MB. So it can't have read whole files, or even whole
   columns of all 240. Reading only the needed columns, and skipping row groups that
   can't contain vehicle 42, would explain it. Only about one sixth of the candidate
   files hold vehicle 42's Kafka partition. Athena's engine can also check a column's
   dictionary of values; I don't know which of these Athena used here.
3. **Compaction made each row group cover much more time.** After compaction the
   table was 18 files of up to 549 MB, so each 128 MB row group mixes all six Kafka
   partitions over far more than a few minutes. Athena can then skip much less inside
   a file, which fits the jump from 1.9 to 106.6 MB. Partitioning by day, bucketing by
   vehicle and sorting cut that back to 9.0 MB, but not down to the baseline's 1.9 MB.

Two Athena improvements have simpler explanations:

- **`cell_day` (191 to 48.5 MB):** the sort by `h3_cell` puts one cell's rows together,
  which is what that step was for.
- **`daily_totals` (535 to 340 MB):** the table itself shrank from 9.38 GB to 7.80 GB
  after sorting (measured). The likely reason is that sorted columns compress better.

#### What I didn't establish, and how I'd check it next time

- **The "why" isn't reproduced.** The AWS tables were deleted at teardown, and the
  saved log has file counts and bytes per query but not each file's or row group's
  minimum and maximum values. I tried to rebuild the layouts at small scale on my
  laptop (the same code, one day of the same fleet, 16:00 to 20:00, with the same rows
  per file). The first try ran out of Spark's 2 GB of memory. The second wrote the
  baseline (8,207,807 rows in 406 files) but couldn't read the files back from the
  local S3 emulator (HTTP 403). As planned, I stopped there rather than keep adjusting
  it.
- **Athena's times are single runs.** Next time I'd run each Athena query at least 3
  times, as for Spark.
- **Capture the evidence before teardown.** Next time I'd save each step's per-file
  statistics, and a sample of row-group statistics, while the tables still exist.

**Takeaway:** for this data, writing in arrival order already clusters rows by time, so
for time-window questions a "naive" table of small files can be cheap for Athena. The
tuning paid off clearly for Spark (fewer files to open), and for Athena only on the
query the sort targeted and on whole-table scans, through a smaller table.

### Iceberg features

Each feature is a small experiment on a copy of two days of the data (about 58 million
rows), with checks that must all pass:

![Six Iceberg feature proofs, all passed: schema evolution, time travel, branches and tags, MERGE, partition evolution and row-level delete, 19 checks in all](img/upgrade1/upgrade1-features.png)

A few of the numbers behind those checks, from the same log:

- **Schema evolution:** a column was renamed and one added; the 32 data files were not
  rewritten, and the sum of all speeds was identical before and after.
- **MERGE:** 50 late pings were inserted and 501 existing rows were updated (both
  copies of a retried ping count as matched); the table grew by exactly 50 rows.
- **Partition evolution:** a new day was written under the new partition spec (8 new
  files) while the 32 old files kept the old one, and queries read both.
- **Row-level delete:** one vehicle's 5,521 rows were deleted. An older snapshot still
  held them, and while a tag pointed at that snapshot, 3,892 of them were still in
  files on S3. After the tag was dropped and old snapshots expired, no file held any of
  them and the old snapshot could no longer be read. So "delete a vehicle's data on
  request" needs the delete **and** snapshot expiry, with no tag keeping it alive.

### Write-Audit-Publish and backfill

A curated table, `pings_clean`, holds one row per valid ping. Each day is written to
its own Iceberg branch, checked there, and published to the main branch (the one
readers see) only if every check passes ([wap.py](../streaming/lakehouse/wap.py)):

| Check | Passes when |
|---|---|
| `has_rows` | the day is not empty |
| `all_valid` | no row breaks the API's validation rules |
| `in_service_area` | every position is inside the service area |
| `one_row_per_ping` | no (topic, vehicle, sequence number) appears twice |
| `complete` | there are as many rows as distinct valid pings in the raw data for that day |

The good day was published. The second day was written with a planted bug: the step
that removes the second copy of a retried ping was skipped. The audit caught it twice:
57,576 pings appeared more than once, and the day had 28,879,494 rows where 28,821,918
were expected. Nothing was published; the main branch kept its 28,857,208 rows and
the same snapshot:

![Write-Audit-Publish: the good day passes all 5 checks and is published; the day with the planted bug fails one_row_per_ping and complete, is not published, and main is unchanged; the backfill gives the same rows twice](img/upgrade1/upgrade1-wap.png)

The **backfill** reuses the same publish, day by day, for a date range. Run twice over
the same two days, it gave the same row counts and the same checksum (computed so that
row order doesn't matter), and a day outside the range was not touched. So rerunning a
backfill after a failure is safe.

### One copy of each ping, and why the key includes the topic

[Upgrade lessons, entry 8](upgrade-lessons.md#8-the-batch-job-counts-a-retried-ping-twice)
found that the Spark batch job counted a retried ping twice. Upgrade 1 fixed it: every
batch report now keeps one copy of each ping, the first to reach Kafka, which is the
copy the writer stores (`_first_copy_of_each_ping` in
[batch_analytics.py](../streaming/batch_analytics.py)).

The key that decides "same ping" is (`source_topic`, `vehicle_id`, `sequence_number`),
not just vehicle and sequence number. The reason is the backfill: it writes synthetic
rows under its own topic name, `backfill-<run id>`, and those rows can reuse a real
vehicle's ID and sequence number without being the same ping. Without the topic in the
key, a backfilled row and a real ping would collapse into one and a report would lose
a row.

Two tests in [tests/test_lake_archive.py](../tests/test_lake_archive.py) cover it: one
plants retries (including one that would otherwise look late) next to a backfill row
with the same vehicle and sequence number, and checks all three reports count each
ping once and keep the backfill row; the other checks that the copy kept is the
earliest to reach Kafka, not the lowest offset. The upgrade 2 comparison
([compare_with_batch.py](../analytics/compare_with_batch.py)) now requires the raw
input, duplicates included, to match the dbt model exactly; it did, with 225,518 pings
on both sides, and CI runs it on every push.

### Teardown and cost

The machine stopped itself when the run ended (status `done`, exit code 0). I then
deleted the session's data (10,988 objects), destroyed the stack (25 resources) and ran
the leftover checks:

![Leftover checks after teardown: no instances, volumes, Spot requests, launch templates, VPCs, IAM role, Glue database, Athena workgroup or S3 objects left](img/upgrade1/upgrade1-leftovers.png)

**Estimated cost**, from the Spot prices at launch:

| Session | Machine time | Estimate |
|---|---|---|
| 1 | about 27 minutes (m6i.4xlarge Spot) | about $0.10 |
| 2 | none (no machine started) | about $0 |
| 3 | about 61 minutes (m5.4xlarge Spot at $0.245 an hour) | about $0.25 |

S3, Glue and Athena should add only cents: the data was kept for under two hours, and
Athena scanned 5.3 GB in total across all its queries.

**Billed amounts:** not available yet, so the figures above remain estimates. When I
queried Cost Explorer on December 18 at about 02:30 UTC, December 17 (session 1 and
the start of session 2) had ended only 2.5 hours earlier and was not complete, and
December 18 (the end of session 2, and session 3) had no data yet. They will be
added to [the AWS billed-cost table](aws-results.md#billed-cost) once complete.

### Not done, and what I'd change

- **Systems Manager commands were refused in every session**, and I still don't know
  why ([upgrade lessons, entry 15](upgrade-lessons.md#15-every-systems-manager-command-was-refused)).
  The self-running design means the run no longer depends on it.
- **The dbt models from upgrade 2 have not run against the real lake.** That needs a
  lake session with Athena and dbt together.
- **Athena ran each query once.** Next time, 3 runs each, and per-file statistics
  saved before teardown, as above.

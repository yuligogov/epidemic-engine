# Architecture

Why the engine is built the way it is. The team wrote this during the project;
course-only sections were removed for this repository. "The Bureau" is the
fictional health agency in the class scenario, and its feed was simulated.

## Introduction

The Epidemic Engine turns the Bureau's raw event feed into one outbreak
status per region per hour, with nobody starting a run. Every hour a
CronJob starts a Tekton pipeline that validates the raw events (bad ones go
to quarantine) and routes the good ones, enriched, to one Kafka topic per
event type. Spark Jobs, scheduled one at a time on the course queue, turn the
routed events into three analytics (PostgreSQL and Redis) and into one
feature row per region and hour (PostgreSQL), checking each region-hour's
data quality first. Every day Spark trains a logistic regression on feature
rows labeled with the statuses we trust, and a promotion Job makes a new
version active only if Python scores it exactly like Spark and it does at
least as well as the active one. A Python inference service decides each
region's status as soon as its feature row passes its checks, and stores
the decision and publishes it to Kafka. Monitoring then watches how right
the active version turns out to be and rolls it back when it falls; lag,
freshness and data-quality problems raise alerts the same way, and the
stores are backed up on a schedule.

## Stores

| | Relational | Non-relational |
| --- | --- | --- |
| Product | PostgreSQL 16 | Redis 7 (key-value), append-only persistence |
| Runs as | StatefulSet `postgres` + PVC, Service `postgres:5432` | StatefulSet `redis` + PVC, Service `redis:6379` |
| Credentials | Secret `postgres-credentials` | Secret `redis-credentials` |
| What it keeps | The three analytics as tables, one row per region and hour. From Phase 3: feature rows, model versions, decisions | The current state of each region, and a ranking of regions by bed pressure |
| Query that needs it | "Which regions had the highest admissions per symptom report in the last 24 hours?" (`queries/`) | "Which regions have the fewest available beds right now?" (`queries/`) |

### Why PostgreSQL for the analytics

- **Reruns must not count an event twice.** Every analytics table has a
  primary key (region and hour, plus event type for counts). The Spark job
  writes a run's rows to a staging table and merges them with one
  `INSERT ... ON CONFLICT ... DO UPDATE`, so a rerun replaces rows instead of
  adding to them.
- **The data has a fixed shape and gets joined.** Analytics rows are always
  the same columns. In Phase 3 the "how right were you" query joins decisions
  to statuses by region and hour, which is what SQL does well.
- **Phase 3 needs the same guarantees.** Feature rows for an hour must be
  replaced on a rerun, and the active model is one pointer that must change
  atomically. Both are primary keys and transactions.

### Why Redis for the current state

- **The question is "what is happening right now?"** That is a lookup by
  region (`HGETALL region:Boston`) or a ranking (`ZRANGE bed_pressure 0 -1
  WITHSCORES`). A key-value store answers both directly, without scanning or
  sorting history tables.
- **Writes replace.** Setting a key again overwrites it, so a rerun of the
  Spark job leaves the same state, not double counts.
- **It fits our quota.** Our namespace has 6 CPUs and 8 GiB in total; Kafka
  uses 1 GiB and a Spark pod up to 3 GiB. Redis needs about 256 MiB. Document
  stores such as MongoDB need 1 GiB or more, and we do not need flexible
  documents: every region has the same few fields.
- **It survives a restart.** Append-only persistence on a PersistentVolumeClaim
  keeps the data when the pod is replaced.

Redis keys:

- `region:<name>` (hash): `latest_hour`, `events_last_hour`,
  `admissions_per_report`, `min_beds`, `avg_beds`
- `bed_pressure` (sorted set): member is the region, score is `min_beds` for
  its latest hour; the lowest score is the region under the most pressure

### What we considered and did not choose

**Instead of PostgreSQL:**

- *MySQL.* It would also give primary keys and transactions. We chose
  PostgreSQL for `INSERT ... ON CONFLICT` (our rerun-safe merge), JSONB
  (model coefficients, alert details, data-quality reasons are stored as
  JSON and still queried), and views (`trusted_status`, our label policy, is
  one view every reader shares).
- *Parquet files on a PersistentVolumeClaim, read by Spark.* Cheap for
  batch analytics, but there are no transactions: the active-model pointer
  could not change atomically, a rerun could not replace one hour's rows,
  and the Python inference service would need Spark or a Parquet reader just
  to read one row.

**Instead of Redis:**

- *MongoDB.* A document store would hold the per-region state, but it needs
  1 GiB or more of memory against Redis's 256 MiB, and our regions all have
  the same few fields, so flexible documents buy nothing.
- *Keeping the current state in PostgreSQL too.* It works for one store
  fewer, but "fewest beds right now" would sort the history table on every
  ask; a sorted set answers the ranking directly.
- *A compacted Kafka topic per region.* It keeps the latest value per key,
  but reading "the latest value for Boston" means consuming a topic, and it
  cannot rank regions.

## Analytics

One Spark batch job (`spark/`) reads the six routed topics with Spark's Kafka
source. Before any analytic it applies two rules:

- **Count each event once:** drop duplicates by `event_id`. The feed sends
  some events twice, and an at-least-once retry can route a copy.
- **Trust only correct timestamps:** keep events with `timestamp` at or after
  2026-11-10T00:30:00Z; older events were stamped in batches.

`hour` is the event's `timestamp` truncated to the hour, in UTC.

Each analytic answers a different question: how serious, how much, and can
hospitals cope.

| # | Analytic | Computes | Topics | Table / key | Used by |
| --- | --- | --- | --- | --- | --- |
| 1 | **Severity** (combines two event types) | Hospital admissions, symptom reports, and admissions per symptom report, by region and hour | `hospital_admission`, `symptom_report` | `region_severity_hourly` [region, hour]; `region:<name>` | The severity query; a rising ratio means the illness is turning serious. A Phase 3 feature |
| 2 | **Volume over time** (time window) | Events per region, event type and one-hour window | All six routed topics | `event_counts_hourly` [region, hour, event_type]; `region:<name>` | Surge detection by region; the base of the Phase 3 hourly feature rows |
| 3 | **Bed pressure** | Minimum and average `available_beds`, and how many reports, by region and hour | `clinic_visit`, `symptom_report`, `hospital_admission` | `bed_pressure_hourly` [region, hour]; `bed_pressure` sorted set | The "fewest beds right now" query; capacity is a different question from case volume. A Phase 3 feature |

### Why a rerun is safe

1. The job reads every routed topic from the beginning to the end offsets at
   start, so each run sees the full history up to that point.
2. It drops duplicate `event_id`s before counting, so a copied event counts
   once.
3. It writes each table through a staging table and one
   `INSERT ... ON CONFLICT DO UPDATE`, so a row for the same key is replaced.
4. Redis writes set keys, which replace their old values.

Running the job twice in a row therefore leaves every row with the same
numbers. The second run only changes rows for hours that gained new events.


## Model

**What it reads.** One feature row per region per hour, computed by an hourly
Spark Job from the six routed topics (live hours) and from the history topic
(training), with the same code. Rows are stored in PostgreSQL with primary key
[region, hour], so a rerun replaces them. Each event counts once (deduplicated
by `event_id`). The clock (hour of day, day of week) is never a feature.

**Features**, all per region and hour:

- event counts for each of the six types (from analytic 2)
- admissions per symptom report (analytic 1)
- minimum and average available beds (analytic 3)
- share of symptom reports and admissions with `severity` severe or critical
- share of events naming the Zorbovian Sniffles as `suspected_pathogen`
- emergency incidents transported to hospital

**How it decides.** A Spark MLlib multinomial `LogisticRegression` is trained
daily on feature rows joined to the `outbreak_status` labels that have
arrived, holding out the three most recent labeled days. The model is stored
as numbers in PostgreSQL (coefficients, intercepts, feature order, scaling,
fill values). The Python inference service scores each region's new row and
decides the status with the highest probability: `LOW`, `WATCH` or `ALERT`.
Promotion compares versions on the held-out days using recall on `ALERT`
first (a missed outbreak costs most), then macro F1.

**Labels.** Training, promotion and monitoring all read the
`trusted_status` view, our label policy after change request CR-2026-12:
staff statuses and statuses from before the change at once, AI statuses only
once they are 24 hours old (staff have had a day to correct them).

**Promotion runs by itself.** Training (05:30 UTC) writes a candidate;
the CronJob `phase4-promote` (06:30 UTC) runs the parity check and the
comparison on it every day. Until Phase 4 promotion ran only by hand, and
four candidates piled up unjudged.

## Operations

### Alerts, shared by every capability

Every alert, whatever raises it, is three things written together by one
helper (`app/alerts.py`, `raise_alert`): a row in the PostgreSQL table
`alerts` (the record of truth: kind, subject, value, threshold, message,
JSON details), a message on `events.team02.alerts` keyed by kind, and a JSON
log line. The kinds are fixed by a CHECK constraint: `model_accuracy`,
`rollback`, `consumer_lag`, `freshness`, `data_quality`.

- One helper, not one per capability, so every alert has the same shape and
  none can skip one of the three.
- The row is committed before the message is sent: if Kafka does not
  confirm, the alert is still stored and logged.
- The topic keeps everything (`retention.ms` and `retention.bytes` -1), like
  the decisions topic, because alerts are the Engine's history of what went
  wrong.

### Model monitoring and automatic rollback

The CronJob `phase4-monitor` runs every hour at :40 (clear of the pipeline
at :00 and features at :15).

- **What it measures:** the active version's own decisions joined to
  `trusted_status`, over its last 24 labeled hours (about 120
  region-hours), with promotion's measure: ALERT recall, then macro F1. A
  version is judged on its own decisions only, so a new version starts with
  an empty window and an old version's record cannot hide a new one's.
- **When it judges:** only with at least 50 labeled decisions. Fewer would
  let a handful of hours decide a rollback.
- **Thresholds:** macro F1 below 0.70, or ALERT recall below 0.5. Our first
  version scored about 0.97 on live hours and an always-ALERT version
  scores 0, so 0.70 sits far from both.
- **Guards:** a class counts in macro F1 only with 5 or more labels in the
  window, and ALERT recall only with 3 or more ALERT labels. WATCH and ALERT
  are rare in many windows; without the guards one missed hour could halve
  macro F1 and roll back a good model.
- **Rollback in the same run:** one transaction moves `active_model` to its
  `previous_id`, marks the failed version rejected, then a `rollback` alert
  names the `model_accuracy` alert that caused it. Inference reads the
  pointer every poll, so no restart. A run that alerted but stopped is
  finished by the next run, without a second alert. With no previous
  version the alert stands and the version keeps serving: deciding with a
  weak model is better than deciding nothing.
- **Promotion and rollback move the pointer in opposite directions,** so
  both use `concurrencyPolicy: Forbid`, and the rollback locks the pointer
  row and checks it still names the failed version.

On 2026-12-10 this caught a real drop: the active version was right on 67
of 113 labeled decisions (macro F1 0.568) after statuses shifted toward
WATCH, and the Engine rolled back by itself.

### Data-quality checks

Every live region-hour (one region's routed events in one hour, and its
feature row) is checked inside the hourly features job before it is stored:
required fields on the routed events, values in range on the feature row, and
an event count of at least 25% of the region's median over the previous 24
hours. The verdict goes into `data_quality` in the same transaction as the
feature row. Inference decides only hours that passed; training and promotion
leave out hours that failed; each failure raises a `data_quality` alert. We
check only the low side of volume, because a surge is the outbreak signal.
The rules live in `spark/app/quality.py`, plain Python, so they are tested
without Spark. Risk: a rule that is too strict stops decisions for every
hour; the thresholds are environment variables, and a failed hour can be
recomputed with `features.py --mode hourly --hour <hour>`.

### Consumer-lag and freshness alerts

The CronJob `phase4-lag-check` runs every hour at :30 and checks each stage
in one of two ways.

- **Lag** for the two pipeline consumer groups: how many events each has not
  read yet. The check only looks up offsets and never joins a group, so it
  cannot disturb the pipeline.
- **Freshness** for `features_hourly`, `decisions` and the three analytics
  tables: how old the newest hour is. These stages do not keep a consumer
  group we can measure, so the age of their output shows whether they ran.
  Features writes rows of zeros when nothing was routed, so for
  `features_hourly` only hours with events count.
- **Limits:** 4,000 events and 3 hours. A normal check sees roughly 900 to
  2,700 unread events and tables 1.5 hours old. One late run stays under both
  limits; a stage that has stopped passes them after two to three hours.
- **One alert per outage:** a stage raises one `firing` alert, stays quiet
  while it is still behind, and raises one `resolved` alert when it catches
  up. An alert every hour would teach us to ignore them. The last alert in
  the `alerts` table is the state, so there is no extra table to keep.
- **No automatic fix:** the causes differ too much, so a person decides. The pipeline picks up its own backlog once it runs again.

On 2026-12-14 we stopped the pipeline for about two and a half hours. The
check reported 4,500 unread events and decisions 3.5 hours old, and resolved
both alerts at the first check after we resumed.

### Decision explanations

Each decision stores the three features that moved it most, in the
`top_features` column and in its Kafka message.

- **How they are ranked:** a feature's scaled value times its coefficient for
  the decided status. With logistic regression this is exactly what the
  feature adds to that status's score, so it needs no extra library or
  approximation. We keep the sign, because a feature can also push against
  the decision.
- **Stored with the decision,** not worked out later, so an explanation
  always matches the model version that decided.
- **One function:** `scoring.explain` uses the same scaled values as the
  score itself, so the two cannot drift apart.
- **Checked before promotion:** training stores Spark's own top three for the
  50 parity samples, and a version is rejected if Python's differ. A wrong
  explanation changes no probability, so the old parity check would have
  missed it. In our failure test all 50 explanations were wrong while the
  probabilities still matched, and the version was rejected.
- **Limit:** it explains why the model decided, not what caused the outbreak.

### CI tests

Every pull request, and every push to `main`, runs three GitHub Actions
checks in `.github/workflows/tests.yml`; a failed test turns its check red.

- **Three separate checks:** Python (all of `tests/`, with a throwaway
  PostgreSQL for the accuracy query), Spark (all of `spark/tests/`, PySpark
  3.5.3, `TZ=UTC`) and backup and restore. Separate checks name which part
  broke, and the Python check does not wait for Spark to start.
- **No path filters:** a documentation-only PR still runs every test, so a
  change can never skip them by touching the wrong file.
- **Read-only and off the cluster:** the checks have read-only repository
  permissions and time limits, and never deploy. CI proves the code; the
  cluster is changed only by a person, on purpose.
- **Newer pushes cancel older runs** on the same branch, so a check result
  always belongs to the latest commit.

### Store backup and restore

The CronJob `phase4-backup` runs daily at 03:10 UTC, an hour clear of
training (05:30) and promotion (06:30), and writes to a 5 GiB PVC
`store-backups`.

- **What is saved:** a PostgreSQL `pg_dump` and a Redis RDB copy, the
  expected query results, and SHA-256 checksums for every file. PostgreSQL is
  read in one repeatable-read snapshot, so the dump and the saved results
  match. Redis is copied only if its ranking and region hashes are unchanged
  just before and after the copy.
- **Two complete sets kept:** a set becomes usable only once complete, a
  failed run keeps the earlier ones, and old sets are removed only after a
  new one succeeds. 5 GiB fits our storage quota (about 18 of 30 GiB in all).
- **Restore is rehearsed, not live:** `k8s/backup-verify-job.yaml` restores
  both stores into temporary local instances, compares their query results
  with the saved ones, and records the time. It never touches the live
  Services, because inference reads them every minute; a real cutover is a
  planned outage and a person's decision.
- **Pinned images:** the backup image is pinned by digest, so a restore uses
  the same tools that made the backup.

On 2026-12-14 a manual backup took 6.1 seconds and the restore was verified
in 1.1 seconds with matching queries; the first scheduled run, at 03:10 UTC
on 2026-12-15, completed on its own.

## Risks

| Risk | Section it affects | What we do about it |
| --- | --- | --- |
| WATCH was the model's weak class: after statuses shifted toward WATCH on 2026-12-08, versions trained before the shift had WATCH recall of 0.29 to 0.40 on recent held-out days, and the active version fell to macro F1 0.568 (rolled back 2026-12-10). Training has since caught up: the version promoted on 2026-12-13 has WATCH recall 0.96. The risk is the next shift: a model only learns a new pattern once trusted statuses for it exist, about a day later | Model | Daily training and promotion pick up a shift within about two days; monitoring rolls back a version that falls in between. Not built: class weights or features aimed at WATCH |
| A bad version decides for a day or more before monitoring can judge it: statuses arrive late and AI statuses are trusted only once 24 hours old, so 50 labeled decisions take 30 to 35 hours | Model monitoring and automatic rollback | Promotion's parity check and held-out comparison stop most bad versions before they are active; monitoring catches what gets through |
| A version replaced within about a day and a half (daily promotion) is never judged by monitoring | Model monitoring and automatic rollback | It was judged by promotion on held-out days instead. During the staged failure test promotion is suspended |
| An AI status that staff never correct is trusted after 24 hours even if wrong | Model (labels) | Accepted: the change request gives no other signal. Staff corrections replace AI statuses as they arrive |
| One Spark Job per team at a time: a slow or stuck Job delays features, so decisions come late | Analytics; Model | Schedules are staggered (features :15, analytics :45, training 05:30), every Spark Job has a deadline, and freshness alerts report a stage that falls behind |
| A data-quality rule that is too strict stops decisions for every hour | Data-quality checks | Thresholds are environment variables |
| Nothing checks the lag check: if `phase4-lag-check` itself stops, no alert says so | Consumer-lag and freshness alerts | Accepted for now. `kubectl get cronjob` shows when it last ran |
| One Kafka broker with replication factor 1: losing its volume loses the team topics | Stores; Diagram | The raw topic is kept by course staff, so routed topics can be rebuilt by rerunning the pipeline; PostgreSQL and Redis are backed up |
| The namespace quota (6 CPUs, 8 GiB) is shared by everything; overlapping Jobs could be refused | Resource Requirements | Jobs are staggered in the hour and Spark requests little CPU; see Resource Requirements |

## Diagram

Solid arrows are data. Dashed arrows are scheduling. Topics are named
`events.team02.<name>`; every box runs on the course cluster.

```mermaid
flowchart LR
  feed["the Bureau's feed"] --> raw[("raw")]

  subgraph P1["Phase 1: pipeline (Tekton PipelineRun)"]
    validate["validate Task"]
    route["route-and-enrich Task"]
  end
  cron1["pipeline CronJob, hourly :00"] -.-> P1
  raw --> validate
  validate --> valid[("valid")]
  validate --> quarantine[("quarantine")]
  valid --> route
  route --> routed[("6 routed topics:<br/>general_health_report, clinic_visit,<br/>emergency_incident, vaccination,<br/>symptom_report, hospital_admission")]

  subgraph P2["Phase 2: batch analytics"]
    analytics["Spark analytics Job"]
  end
  routed --> analytics
  analytics --> pg[("PostgreSQL<br/>analytics, features,<br/>model versions, decisions")]
  analytics --> redis[("Redis<br/>current state per region,<br/>bed_pressure ranking")]
  pg --> queries["queries/"]
  redis --> queries

  subgraph P3["Phase 3: model"]
    features["Spark features Job"]
    training["Spark training Job"]
    promotion["promotion Job"]
    inference["inference Deployment (Python)"]
  end
  history[("history")] --> features
  routed --> features
  cron2["features CronJob, hourly :15"] -.-> features
  cron3["training CronJob, daily 05:30"] -.-> training
  features --> pg
  status[("outbreak_status")] --> training
  pg --> training
  training --> pg
  pg --> promotion
  promotion --> pg
  pg --> inference
  inference --> decisions[("decisions")]
  inference --> pg

  cron4["analytics CronJob, hourly :45"] -.-> analytics
  cron5["promotion CronJob, daily 06:30"] -.-> promotion

  subgraph P4["Phase 4: operations"]
    quality["data-quality checks<br/>(inside features Job)"]
    monitor["monitoring + rollback<br/>CronJob, hourly :40"]
    lag["lag and freshness<br/>CronJob, hourly :30"]
    backup["backup CronJob, daily 03:10"]
  end
  features --> quality
  quality --> pg
  pg --> monitor
  monitor -->|"moves active pointer"| pg
  routed --> lag
  pg --> lag
  quality --> alerts[("alerts topic +<br/>alerts table")]
  monitor --> alerts
  lag --> alerts
  pg --> backup
  redis --> backup
  backup --> pvc[("backup PVC")]
```

## Resource Requirements

Our namespace quota is **6 CPUs, 8 GiB of memory and 30 GiB of storage**.
Numbers below are the requests and limits in our manifests; a container
without its own limits gets the cluster default (0.5 CPU, 1 GiB).

**Always running:**

| Workload | CPU request / limit | Memory request / limit | Storage |
| --- | --- | --- | --- |
| Kafka (course-managed) | 0.5 | 1 GiB | 10 GiB |
| PostgreSQL (`postgres-0`) | 250m / 1 | 512 MiB / 1 GiB | 2 GiB PVC |
| Redis (`redis-0`) | 100m / 500m | 128 MiB / 256 MiB | 1 GiB PVC |
| Inference Deployment (1 replica) | 50m / 250m | 128 MiB / 256 MiB | none |
| **Total** | **0.9 / 2.25** | **1.75 / 2.5 GiB** | **13 GiB** |

**Scheduled, each running for minutes:**

| Workload | When (UTC) | CPU request / limit | Memory request / limit |
| --- | --- | --- | --- |
| Pipeline CronJob + Tekton Tasks (validate, then route-and-enrich) | hourly :00 | 10m / 200m, plus each Task step at the default 0.5 | 32 / 128 MiB, plus each Task step at the default 1 GiB |
| Spark features Job (with data-quality checks) | hourly :15 | 100m / 2 | 2 GiB / 2.5 GiB |
| Monitoring + rollback | hourly :40 | 50m / 250m | 128 / 256 MiB |
| Spark Phase 2 analytics Job | hourly :45 | 100m / 2 | 2 GiB / 2.5 GiB |
| Spark training Job | daily 05:30 | 100m / 2 | 2 GiB / 2.5 GiB |
| Promotion | daily 06:30 | 50m / 500m | 128 / 256 MiB |
| Lag and freshness alerts | hourly :30 | 50m / 250m | 64 / 256 MiB |
| Store backup | daily 03:10 | 100m / 1 | 128 / 512 MiB |

**Peak.** The course queue runs one Spark Job per team at a time, so at
most one 2.5 GiB Spark pod exists at once. The worst hour is the always-on
2.25 CPUs and 2.5 GiB, plus one Spark Job (2 CPUs, 2.5 GiB), plus one
Tekton step (0.5 CPU, 1 GiB) and a small Python Job: about **5 CPUs and
6.3 GiB of limits, inside 6 CPUs and 8 GiB**. The schedule keeps them apart
anyway (pipeline :00, features :15, lag check :30, monitoring :40,
analytics :45, backup 03:10).

**Why these sizes.** Spark runs in local mode inside one pod
(`--driver-memory 1500m`) because our data is small (thousands of events an
hour) and a cluster of executors would not fit the quota. Spark requests
only 100m CPU so its pod can be scheduled on a busy cluster (the queue
cancels a Job whose pod cannot be placed within about 5 minutes) but may use
2. The Python services are small because each one reads a few hundred rows.

**Storage.** Kafka 10 GiB, PostgreSQL 2 GiB, Redis 1 GiB: 13 GiB, plus the
backup PVC, leaving more than 10 GiB of the 30 GiB.
PostgreSQL holds feature rows, decisions and statuses for the term (tens of
thousands of rows, well under 1 GiB); every team topic keeps its data with
no limit, so Kafka's volume is the one to watch.

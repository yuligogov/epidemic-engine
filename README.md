# Epidemic Engine

[![Unit tests](https://github.com/yuligogov/epidemic-engine/actions/workflows/tests.yml/badge.svg)](https://github.com/yuligogov/epidemic-engine/actions/workflows/tests.yml) [![Demo](https://github.com/yuligogov/epidemic-engine/actions/workflows/demo.yml/badge.svg)](https://github.com/yuligogov/epidemic-engine/actions/workflows/demo.yml)

**A data pipeline that reads a live stream of health reports, judges the outbreak risk in five cities before the official word arrives, and notices when it breaks.**

It checks every event, routes it through Kafka, builds features and trains a model in Spark, and decides **LOW**, **WATCH** or **ALERT** for each city every hour. Four of us built it as the semester project for DS 551, Boston University's data engineering class, and ran it on a shared Kubernetes cluster in November and December 2026.

![How the engine works](images/pipeline.png)

*The data is fictional. The class ran a generator that played the part of a health agency, with made-up illnesses such as the "Zorbovian Sniffles".*

## What it did on the class cluster

| | |
| --- | --- |
| Events received from the live feed | **1,013,192** by November 30 |
| Bad events caught by then, each saved with its reason | **3,906** |
| Model score on days it had not seen | **92%** correct, and every ALERT hour caught |
| Work started by hand in normal operation | **None.** Eight scheduled jobs ran it |

Four moments show what it could handle:

- **It caught a stale model.** When we switched monitoring on, on December 10, it found that the live model had been right on only 67 of its last 113 decisions. The program raised an alarm and went back to the previous model. [See the log](results/monitor-rollback.log).
- **It replaced a broken model by itself.** We then planted a broken model on December 11. At 02:40 UTC on December 13, once enough true answers had arrived to judge it, the scheduled check [caught it and replaced it](results/planted-bad-model-rolled-back.log) with no one involved.
- **We cut off the data to see what would happen.** Data for one hour dropped from about 350 events per city to between 0 and 2. The quality check [blocked all five decisions](results/data-outage-flagged.log). Once the data was back, the hour was [recomputed and decided](results/data-outage-recovered.log).
- **We restored a backup to prove it worked.** The restored databases gave [the same answers](results/backup-restore-verified.log) as the originals.

## Run it yourself

You need [Docker](https://www.docker.com/products/docker-desktop/) or Podman, with about 6 GB of memory for containers.

```sh
docker compose run --rm demo
```

This starts Kafka, PostgreSQL and Redis, then runs the team's real programs on 17 days of simulated events. The class feed is not public, so [`demo/feed.py`](demo/feed.py) makes events in the same format, including broken ones and duplicates.

The demo takes 6 to 8 minutes after the first download. On the way it breaks the engine twice, with a bad model and a data outage, and shows it recover. Part of what it prints:

```text
A model that answers ALERT every time was made active.
ALARM  right on 2 of 85 decisions, macro F1 0.00 (limit 0.70)
FIXED  rolled back to lr-17d6a7d0 by itself

Only 10 events arrive for 22:00 UTC.
ALARM  NYC: 1 events, normally about 195
Decisions made for that hour: 0. No data, so no guess.
```

[See the full output](demo/sample_output.txt). To clean up, run `docker compose down`.

### Run it on Kubernetes

In class, Kubernetes ran every part and Tekton ran the hourly pipeline. You can do the same on a laptop with [kind](https://kind.sigs.k8s.io/), which runs a small Kubernetes cluster inside Docker or Podman:

```sh
local/kubernetes.sh up
```

It uses the same files we used on the class cluster, in [`k8s/`](k8s), [`tekton/`](tekton) and [`spark/`](spark). It needs `kind`, `kubectl` and about 8 GB of memory, and takes about 12 minutes. [See what it prints](local/sample_output.txt). Remove it with `local/kubernetes.sh down`.

## How it works

1. **Collect and route.** Every event is checked against a [data contract](docs/data-contract.md). Good events go to one Kafka topic per event type. Bad ones go to quarantine with the reason. The pipeline saves its place only after Kafka confirms the output, so a crash can repeat an event but never lose one.
2. **Analyze.** Spark drops the repeats and computes hourly severity, volume and free beds for each city. PostgreSQL keeps the history. Redis answers "right now" questions. Running a job twice gives [the same totals](results/rerun-check-after-run-2.log).
3. **Predict.** Spark turns each city and hour into 12 numbers and trains a logistic regression every day. A new model goes live only if it does at least as well as the current one, and only if the live service scores it exactly as Spark does.
4. **Operate.** Scheduled checks watch data quality, model accuracy and delays. Every alarm is saved, sent to Kafka and logged.

[docs/architecture.md](docs/architecture.md) explains the design choices, what we rejected, and the known risks.

## Who built what

| Team member | Main parts |
| --- | --- |
| **Yulian Gogov** ([yuligogov](https://github.com/yuligogov)) | Data contract, Spark analytics, feature building, model training, the rule for which labels to trust, data-quality checks |
| **Archit Kiran Kumar** ([architkiran](https://github.com/architkiran)) | Architecture, databases, scoring and inference service, model promotion, monitoring and automatic rollback |
| **Kavin Balaji** ([KavinBalajiCode](https://github.com/KavinBalajiCode)) | Event routing, queries, automated tests, backup and restore |
| **Nico** ([SpecialNico](https://github.com/SpecialNico)) | Event validation, database writes, hourly scheduling, delay alerts, decision explanations |

We reviewed each other's work, and used AI coding tools throughout, which the class allowed. Yulian later prepared this repository with AI help: the simulated feed, the two ways to run it, and this page are new. The class's own instructions are not included.

## Where to start

| To see | Open |
| --- | --- |
| The whole engine in one short script | [`demo/run_demo.py`](demo/run_demo.py) |
| How bad data is caught | [`app/contract.py`](app/contract.py), [`app/validate.py`](app/validate.py) |
| The Spark work | [`spark/app/features.py`](spark/app/features.py), [`spark/app/train.py`](spark/app/train.py) |
| The data-quality rules | [`spark/app/quality.py`](spark/app/quality.py) |
| How it fixes itself | [`app/monitor.py`](app/monitor.py) |
| The database tables | [`k8s/schema.sql`](k8s/schema.sql) |
| Logs from the class cluster | [`results/`](results) |
| Tests | [`tests/`](tests), [`spark/tests/`](spark/tests) |

## Limits

- The data is simulated, so the scores say nothing about real outbreaks.
- The demo's results come from our own feed. They are not the class results above.
- Spark rereads all events every hour. That was fine for a million events, but would need to become incremental at a larger scale.
- Events that arrive after their hour is processed reach the analytics, but not the model, unless that hour is recomputed.

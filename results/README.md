# Logs from the class cluster

Saved during the project, unedited. Times are UTC.

| File | What it shows |
| --- | --- |
| `events-per-topic.log` | Events in every Kafka topic on November 30, and how far each reader had got |
| `scheduled-jobs.log` | The first scheduled jobs running on their own, December 7 |
| `rerun-check-after-run-1.log`, `rerun-check-after-run-2.log` | Running the analytics twice gives the same totals |
| `bad-model-rejected.log` | A model whose Spark and Python scores disagree is refused (a planned test) |
| `staff-replaces-ai.log` | A staff correction replaces a label that came from an AI |
| `monitor-rollback.log` | The first monitoring run finds a real drop in accuracy and rolls the model back, December 10 |
| `planted-bad-model-rolled-back.log` | The scheduled check catches a broken model we planted and replaces it, December 13 |
| `data-outage-flagged.log`, `data-outage-recovered.log` | An hour with almost no data is blocked, then recovered (a planned test), December 14 |
| `lag-alerts-resolved.log` | Delay alarms from the same outage, raised and cleared |
| `backup-restore-verified.log` | A restored backup gives the same query results |

# Queries

Each query answers a question from `docs/architecture.md`. Run them from the
repository root with `kubectl` pointed at the cluster.

| File | Store | Question |
| --- | --- | --- |
| `postgres_severity.sql` | PostgreSQL | Which regions had the highest admissions per symptom report in the last 24 hours? |
| `redis_bed_pressure.sh` | Redis | Which regions have the fewest available beds right now? |
| `how_right.sql` | PostgreSQL | How often was each model right for LOW, WATCH and ALERT, using trusted labels, and how many decisions still await labels? |
| `rerun_check.sql` | PostgreSQL | Did a second Spark run count any event twice? (rows and totals before a given time) |

```sh
kubectl exec -i postgres-0 -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < queries/postgres_severity.sql
queries/redis_bed_pressure.sh
```

Run the accuracy report with:

```sh
kubectl exec -i postgres-0 -- sh -c \
  'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < queries/how_right.sql
```

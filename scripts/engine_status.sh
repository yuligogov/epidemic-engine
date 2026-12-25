#!/usr/bin/env bash
# One look at every stage of the Engine, from the raw topic to the backups,
# with the time it was checked (saved output: results/engine-status.log):
#   scripts/engine_status.sh
#
# Each stage shows that it is working with a count, a recent record, or a
# status. Read-only: it changes nothing.
set -uo pipefail

psql() {
  kubectl exec -i postgres-0 -- sh -c 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
}
section() { printf '\n==================== %s\n' "$1"; }

echo "Engine status checked at $(date -u +%Y-%m-%dT%H:%M:%SZ) (UTC)"

section "Scheduled work: every CronJob, when it last ran, whether it is suspended"
kubectl get cronjobs
echo
kubectl get jobs --sort-by=.metadata.creationTimestamp | tail -12

section "Always-on workloads: Kafka, stores, inference"
kubectl get pods | grep -E "NAME|kafka|postgres|redis|inference"

section "1. Pipeline (Phase 1): the latest hourly PipelineRuns"
kubectl get pipelineruns --sort-by=.metadata.creationTimestamp | tail -4

section "1. Pipeline (Phase 1): events per topic, and consumer-group lag"
"$(dirname "$0")/topic_counts.sh"

section "2. Analytics (Phase 2, PostgreSQL): newest hour and rows per table"
psql <<'SQL'
SELECT 'region_severity_hourly' AS analytics_table, max(hour) AS newest_hour, count(*) AS rows FROM region_severity_hourly
UNION ALL SELECT 'event_counts_hourly', max(hour), count(*) FROM event_counts_hourly
UNION ALL SELECT 'bed_pressure_hourly', max(hour), count(*) FROM bed_pressure_hourly;
SQL

section "2. Analytics (Phase 2, Redis): regions by fewest beds, and one region's state"
kubectl exec redis-0 -- redis-cli ZRANGE bed_pressure 0 -1 WITHSCORES
kubectl exec redis-0 -- redis-cli HGETALL region:Boston

section "3. Features and data quality : the last 3 live hours"
psql <<'SQL'
SELECT f.hour, count(*) AS feature_rows,
       count(q.region) AS checked, count(*) FILTER (WHERE q.passed) AS passed
FROM features_hourly f
LEFT JOIN data_quality q ON q.region = f.region AND q.hour = f.hour
WHERE f.source = 'live'
GROUP BY f.hour ORDER BY f.hour DESC LIMIT 3;
SQL

section "4. Statuses (Phase 3): the newest released, and what we trust"
psql <<'SQL'
SELECT max(hour) AS newest_status_hour, max(released_at) AS newest_release,
       count(*) AS statuses FROM outbreak_status;
SELECT count(*) AS trusted_statuses FROM trusted_status;
SQL

section "5. Model and decisions : active version, newest decisions"
psql <<'SQL'
SELECT * FROM active_model;
SELECT version_id, state, created_at FROM model_versions ORDER BY created_at DESC LIMIT 4;
SELECT hour, model_version, count(*) AS regions, min(decided_at) AS decided
FROM decisions GROUP BY hour, model_version ORDER BY hour DESC LIMIT 4;
SQL

section "6. Alerts (Phase 4): count by kind, and the newest"
psql <<'SQL'
SELECT kind, count(*) AS alerts, max(raised_at) AS newest FROM alerts GROUP BY kind ORDER BY kind;
SELECT alert_id, raised_at, kind, subject, message FROM alerts ORDER BY alert_id DESC LIMIT 5;
SQL

section "7. Backups: the backup volume and the newest backup runs"
kubectl get pvc
kubectl get jobs --sort-by=.metadata.creationTimestamp | grep -E "NAME|backup" | tail -3

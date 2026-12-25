#!/usr/bin/env bash
# The data-quality failure test: one look at one UTC
# hour, from the CronJob state to the verdicts, alerts and decisions.
# Read-only: it changes nothing. The outputs from the class cluster are
# results/data-outage-flagged.log and results/data-outage-recovered.log.
#
#   scripts/dq_failure_test.sh 2026-12-13T17:00:00Z
#
# The hour is the hour's start, in UTC, with the Z.
set -uo pipefail

HOUR="${1:?usage: scripts/dq_failure_test.sh <UTC hour, e.g. 2026-12-13T17:00:00Z>}"
case "$HOUR" in
  *T*:00:00Z) ;;
  *) echo "hour must look like 2026-12-13T17:00:00Z" >&2; exit 2 ;;
esac

psql() {
  kubectl exec -i postgres-0 -- sh -c 'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
}
section() { printf '\n==================== %s\n' "$1"; }

echo "Data quality for hour $HOUR, collected $(date -u +%Y-%m-%dT%H:%M:%SZ) (UTC)"

section "The pipeline CronJob (SUSPEND True while the pipeline is stopped)"
kubectl get cronjob phase1-hourly
kubectl get pipelineruns --sort-by=.metadata.creationTimestamp | tail -4

section "The features runs (hourly CronJob and one-hour reruns)"
kubectl get jobs --sort-by=.metadata.creationTimestamp | grep -E "NAME|features" | tail -5

section "Verdicts for the hour: one per region (data_quality)"
psql <<SQL
SELECT region, hour, passed, reasons, measures->>'events' AS events,
       measures->>'baseline_median' AS baseline_median, checked_at
FROM data_quality WHERE hour = '$HOUR' ORDER BY region;
SQL

section "data_quality alerts for the hour (alerts table)"
psql <<SQL
SELECT alert_id, raised_at, kind, subject, value, threshold, message
FROM alerts WHERE kind = 'data_quality' AND subject LIKE '%$HOUR%'
ORDER BY alert_id;
SQL

section "Decisions for the hour (none while it is failed; decided late once it passes)"
psql <<SQL
SELECT d.region, d.hour, d.decision, d.model_version, d.decided_at,
       q.passed, q.checked_at
FROM data_quality q LEFT JOIN decisions d USING (region, hour)
WHERE q.hour = '$HOUR' ORDER BY q.region;
SQL

section "The features job's log lines about the hour"
for job in $(kubectl get jobs --sort-by=.metadata.creationTimestamp -o name | grep features | tail -3); do
  echo "--- $job"
  kubectl logs "$job" 2>/dev/null | grep -E '"msg": "(data quality failed|ALERT|could not publish)' | grep -F "$HOUR" || echo "(no data-quality lines for this hour)"
done

section "data_quality alerts read back from events.team02.alerts (key, then message)"
# A separate pod, never kubectl exec in the Kafka pod.
kubectl run "dq-alerts-$(date -u +%H%M%S)" --rm -i --quiet --restart=Never \
  --image=quay.io/strimzi/kafka:0.51.0-kafka-4.2.0 --env=KAFKA_HEAP_OPTS=-Xmx256m \
  --command -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-team02-kafka-bootstrap:9092 --topic events.team02.alerts \
  --from-beginning --timeout-ms 20000 --formatter-property print.key=true 2>/dev/null \
  | grep -F "$HOUR" | grep '^data_quality' || echo "(no data_quality messages for this hour)"

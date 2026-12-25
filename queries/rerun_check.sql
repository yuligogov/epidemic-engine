-- Shows that rerunning the Spark job does not count any event twice.
--
-- Run it after each of two Spark Jobs, with "before" set to the time the
-- first Job started:
--
--   kubectl exec -i postgres-0 -- sh -c \
--     'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v before="2026-11-29T15:00:00Z"' \
--     < queries/rerun_check.sql
--
-- Hours before the first run were complete in both runs, so their totals
-- must match exactly. A later computed_at shows the second run rewrote those
-- rows rather than adding new ones.

SELECT 'event_counts_hourly' AS analytics_table,
       count(*) AS rows,
       sum(events) AS total,
       max(computed_at) AS last_written
FROM event_counts_hourly
WHERE hour < :'before'
UNION ALL
SELECT 'region_severity_hourly', count(*), sum(admissions + symptom_reports), max(computed_at)
FROM region_severity_hourly
WHERE hour < :'before'
UNION ALL
SELECT 'bed_pressure_hourly', count(*), sum(reports), max(computed_at)
FROM bed_pressure_hourly
WHERE hour < :'before';

-- Severity question from docs/architecture.md (analytic 1, PostgreSQL):
-- "Which regions had the highest admissions per symptom report in the last
-- 24 hours?"
--
-- "Last 24 hours" is measured back from the newest hour in the table, so the
-- query still answers the question when the routed topics have not been
-- refreshed recently.
--
--   kubectl exec -i postgres-0 -- sh -c \
--     'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < queries/postgres_severity.sql

WITH window_end AS (
    SELECT max(hour) AS last_hour FROM region_severity_hourly
)
SELECT region,
       sum(admissions)                                   AS admissions,
       sum(symptom_reports)                              AS symptom_reports,
       round((sum(admissions)::numeric
              / NULLIF(sum(symptom_reports), 0)), 3)     AS admissions_per_report,
       min(hour)                                         AS from_hour,
       max(hour)                                         AS to_hour
FROM region_severity_hourly, window_end
WHERE hour > last_hour - interval '24 hours'
GROUP BY region
ORDER BY admissions_per_report DESC NULLS LAST, region;

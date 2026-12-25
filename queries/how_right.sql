-- How often was each model right, grouped by the Bureau's true status?
-- trusted_status applies CR-2026-12: staff/legacy labels and AI labels at
-- least 24 hours old. Join on BOTH region and hour. Never use our decisions
-- as labels. A staff correction changes this report on the next query.
--
-- Run with psql -v ON_ERROR_STOP=1.
WITH statuses (status) AS (
    VALUES ('LOW'), ('WATCH'), ('ALERT')
), versions AS (
    SELECT DISTINCT model_version FROM decisions
), evaluated AS (
    SELECT d.model_version, s.status,
           COUNT(*) AS labeled_decisions,
           SUM(CASE WHEN d.decision = s.status THEN 1 ELSE 0 END) AS correct
    FROM decisions d
    JOIN trusted_status s ON s.region = d.region AND s.hour = d.hour
    GROUP BY d.model_version, s.status
)
SELECT v.model_version,
       s.status AS actual_status,
       COALESCE(e.labeled_decisions, 0) AS labeled_decisions,
       COALESCE(e.correct, 0) AS correct,
       COALESCE(e.labeled_decisions - e.correct, 0) AS incorrect,
       ROUND(100.0 * e.correct / NULLIF(e.labeled_decisions, 0), 2) AS correct_pct
FROM versions v CROSS JOIN statuses s
LEFT JOIN evaluated e ON e.model_version = v.model_version AND e.status = s.status
ORDER BY v.model_version,
         CASE s.status WHEN 'LOW' THEN 0 WHEN 'WATCH' THEN 1 ELSE 2 END;

-- Coverage: missing or not-yet-trusted labels are NOT wrong predictions.
-- This makes a good score on a small labeled subset visible.
SELECT d.model_version,
       COUNT(*) AS total_decisions,
       COUNT(s.region) AS evaluated_decisions,
       COUNT(*) - COUNT(s.region) AS awaiting_trusted_status,
       MIN(d.hour) AS first_decision_hour,
       MAX(d.hour) AS last_decision_hour,
       MAX(s.released_at) AS latest_evaluated_label_release
FROM decisions d
LEFT JOIN trusted_status s ON s.region = d.region AND s.hour = d.hour
GROUP BY d.model_version
ORDER BY d.model_version;

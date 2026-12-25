-- Staged failure test for model monitoring and automatic rollback.
--
-- Makes a deliberately wrong model version active, as a bad release would:
-- a copy of the active version with its intercepts changed so that ALERT
-- always wins (+100 for ALERT, -100 for the other classes). The active
-- pointer keeps the good version as previous_id, so monitoring has
-- something to roll back to.
--
-- Before running: suspend the promotion CronJob, or a new candidate could
-- replace the broken version before monitoring judges it:
--   kubectl patch cronjob phase4-promote -p '{"spec":{"suspend":true}}'
-- Run:
--   kubectl exec -i postgres-0 -- sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < scripts/staged_bad_model.sql
-- Then wait: monitoring judges the version once it has 50 labeled decisions,
-- roughly 30 to 35 hours later, raises a model_accuracy alert and rolls back.
-- Afterwards resume promotion:
--   kubectl patch cronjob phase4-promote -p '{"spec":{"suspend":false}}'

BEGIN;

INSERT INTO model_versions (
    version_id, model_type, data_window_start, data_window_end, holdout_start,
    classes, feature_names, coefficients, intercepts,
    scaler_mean, scaler_std, fill_values,
    eval_metric, eval_value, eval_details, state, state_changed_at
)
SELECT
    'lr-staged-broken-' || to_char(now() AT TIME ZONE 'UTC', 'YYYYMMDDHH24MI'),
    m.model_type, m.data_window_start, m.data_window_end, m.holdout_start,
    m.classes, m.feature_names, m.coefficients,
    (SELECT jsonb_agg(CASE WHEN c = 'ALERT' THEN 100 ELSE -100 END ORDER BY i)
     FROM jsonb_array_elements_text(m.classes) WITH ORDINALITY AS t(c, i)),
    m.scaler_mean, m.scaler_std, m.fill_values,
    NULL, NULL,
    jsonb_build_object('staged_failure', true, 'copied_from', m.version_id,
                       'change', 'intercepts: ALERT +100, others -100'),
    'active', now()
FROM active_model a
JOIN model_versions m ON m.version_id = a.version_id;

UPDATE model_versions SET state = 'retired', state_changed_at = now()
WHERE version_id = (SELECT version_id FROM active_model);

UPDATE active_model
SET previous_id = version_id,
    version_id = (SELECT version_id FROM model_versions
                  WHERE eval_details ->> 'staged_failure' = 'true'
                  ORDER BY created_at DESC LIMIT 1),
    activated_at = now();

SELECT a.version_id AS now_active, a.previous_id, m.intercepts, m.classes
FROM active_model a JOIN model_versions m ON m.version_id = a.version_id;

COMMIT;

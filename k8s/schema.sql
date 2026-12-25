-- Tables for the Phase 2 analytics (see docs/architecture.md, "Analytics").
-- Safe to run more than once.
--
-- Each table's primary key is what a rerun matches on: the Spark job writes
-- to a staging table, then merges with INSERT ... ON CONFLICT (key) DO UPDATE,
-- so a row for the same key is replaced, never added twice.
--
--   kubectl exec -i postgres-0 -- sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < k8s/schema.sql

-- Analytic 1, severity: combines hospital_admission and symptom_report.
CREATE TABLE IF NOT EXISTS region_severity_hourly (
    region                 TEXT        NOT NULL,
    hour                   TIMESTAMPTZ NOT NULL,  -- start of the hour, UTC
    admissions             INTEGER     NOT NULL,
    symptom_reports        INTEGER     NOT NULL,
    admissions_per_report  DOUBLE PRECISION,      -- NULL when no symptom reports
    computed_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour)
);

-- Analytic 2, volume over time: events per region, hour and type.
CREATE TABLE IF NOT EXISTS event_counts_hourly (
    region       TEXT        NOT NULL,
    hour         TIMESTAMPTZ NOT NULL,
    event_type   TEXT        NOT NULL,
    events       INTEGER     NOT NULL,
    computed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour, event_type)
);

-- Analytic 3, bed pressure: available_beds from clinic_visit,
-- symptom_report and hospital_admission.
CREATE TABLE IF NOT EXISTS bed_pressure_hourly (
    region       TEXT        NOT NULL,
    hour         TIMESTAMPTZ NOT NULL,
    min_beds     INTEGER     NOT NULL,
    avg_beds     DOUBLE PRECISION NOT NULL,
    reports      INTEGER     NOT NULL,
    computed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour)
);

-- ===================== Phase 3: model and decisions =====================
-- Class order everywhere: LOW, WATCH, ALERT.

-- One feature row per region and hour, from the routed topics ('live') or
-- the history topic ('history'), computed by the same Spark code. A rerun for
-- the same hour replaces its row (staging + ON CONFLICT (region, hour)).
CREATE TABLE IF NOT EXISTS features_hourly (
    region                 TEXT        NOT NULL,
    hour                   TIMESTAMPTZ NOT NULL,  -- start of the hour, UTC
    source                 TEXT        NOT NULL CHECK (source IN ('live', 'history')),
    general_health_report  INTEGER     NOT NULL,
    clinic_visit           INTEGER     NOT NULL,
    emergency_incident     INTEGER     NOT NULL,
    vaccination            INTEGER     NOT NULL,
    symptom_report         INTEGER     NOT NULL,
    hospital_admission     INTEGER     NOT NULL,
    admissions_per_report  DOUBLE PRECISION,      -- NULL when no symptom reports
    min_beds               DOUBLE PRECISION,      -- NULL when no bed reports
    avg_beds               DOUBLE PRECISION,
    severe_share           DOUBLE PRECISION,      -- severe/critical share of symptom reports + admissions
    sniffles_share         DOUBLE PRECISION,      -- share naming the Zorbovian Sniffles
    transported            INTEGER     NOT NULL,  -- emergency incidents taken to hospital
    computed_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour)
);

-- True status per region and hour from events.team02.outbreak_status,
-- released about 12 hours late. A repeated record replaces the first.
CREATE TABLE IF NOT EXISTS outbreak_status (
    region       TEXT        NOT NULL,
    hour         TIMESTAMPTZ NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('LOW', 'WATCH', 'ALERT')),
    released_at  TIMESTAMPTZ,
    PRIMARY KEY (region, hour)
);

-- Each training run writes one model version, stored as numbers (not Spark
-- model files), so the Python inference service can score with it.
CREATE TABLE IF NOT EXISTS model_versions (
    version_id         TEXT        PRIMARY KEY,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    model_type         TEXT        NOT NULL DEFAULT 'logistic_regression',
    data_window_start  TIMESTAMPTZ NOT NULL,
    data_window_end    TIMESTAMPTZ NOT NULL,
    holdout_start      TIMESTAMPTZ,           -- first hour of the 3 held-out days
    classes            JSONB       NOT NULL DEFAULT '["LOW", "WATCH", "ALERT"]',
    feature_names      JSONB       NOT NULL,  -- in order
    coefficients       JSONB       NOT NULL,  -- one list per class, in feature order
    intercepts         JSONB       NOT NULL,  -- one per class
    scaler_mean        JSONB       NOT NULL,  -- in feature order
    scaler_std         JSONB       NOT NULL,
    fill_values        JSONB       NOT NULL,  -- value used for a missing feature
    eval_metric        TEXT,
    eval_value         DOUBLE PRECISION,
    eval_details       JSONB,                 -- e.g. recall per class, macro F1
    state              TEXT        NOT NULL DEFAULT 'candidate'
                       CHECK (state IN ('candidate', 'active', 'rejected', 'retired')),
    reject_reason      TEXT,
    state_changed_at   TIMESTAMPTZ
);

-- Spark's probabilities for a fixed set of about 50 history region-hours,
-- written at training time. The parity check recomputes them in Python.
CREATE TABLE IF NOT EXISTS parity_samples (
    version_id  TEXT        NOT NULL REFERENCES model_versions (version_id),
    region      TEXT        NOT NULL,
    hour        TIMESTAMPTZ NOT NULL,
    p_low       DOUBLE PRECISION NOT NULL,
    p_watch     DOUBLE PRECISION NOT NULL,
    p_alert     DOUBLE PRECISION NOT NULL,
    decision    TEXT        NOT NULL,
    PRIMARY KEY (version_id, region, hour)
);

-- The one pointer to the active model version. Promotion and rollback change
-- only this row, in one transaction; inference re-reads it every hour.
CREATE TABLE IF NOT EXISTS active_model (
    id            BOOLEAN     PRIMARY KEY DEFAULT TRUE CHECK (id),  -- at most one row
    version_id    TEXT        NOT NULL REFERENCES model_versions (version_id),
    previous_id   TEXT        REFERENCES model_versions (version_id),
    activated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One decision per region and hour from the inference service, also sent to
-- events.team02.decisions.
CREATE TABLE IF NOT EXISTS decisions (
    region         TEXT        NOT NULL,
    hour           TIMESTAMPTZ NOT NULL,
    decision       TEXT        NOT NULL CHECK (decision IN ('LOW', 'WATCH', 'ALERT')),
    p_low          DOUBLE PRECISION NOT NULL,
    p_watch        DOUBLE PRECISION NOT NULL,
    p_alert        DOUBLE PRECISION NOT NULL,
    model_version  TEXT        NOT NULL REFERENCES model_versions (version_id),
    decided_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour)
);

-- ============== Change request CR-2026-12: AI-sourced statuses ==============
-- New status records carry source 'ai' or 'staff'; older ones have none.
-- An 'ai' status arrives about an hour after its hour; when Bureau staff
-- correct it, they release a 'staff' record for the same region and hour
-- with a later released_at, which replaces it in outbreak_status.
ALTER TABLE outbreak_status
    ADD COLUMN IF NOT EXISTS source TEXT CHECK (source IN ('ai', 'staff'));

-- Every status record ever released, AI and staff, append-only. The
-- outbreak_status table keeps only the latest per region and hour; this log
-- keeps the history, to show a staff status replacing an AI one.
CREATE TABLE IF NOT EXISTS outbreak_status_log (
    region       TEXT        NOT NULL,
    hour         TIMESTAMPTZ NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('LOW', 'WATCH', 'ALERT')),
    released_at  TIMESTAMPTZ NOT NULL,
    source       TEXT        CHECK (source IN ('ai', 'staff')),
    logged_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour, released_at, status)
);

-- Our label policy (docs/architecture.md, "Label policy"): the statuses we trust
-- as ground truth for training, for comparing versions in promotion, and
-- for measuring how right we were.
--   * 'staff' statuses: reviewed by people.
--   * statuses with no source: released before the change, under the
--     original reviewed 12-hour process.
--   * 'ai' statuses only once they are at least 24 hours old: staff have had
--     a day to correct them, and a correction would have replaced them.
-- Unreviewed AI statuses younger than that are left out.
CREATE OR REPLACE VIEW trusted_status AS
SELECT region, hour, status, released_at, source
FROM outbreak_status
WHERE source IS NULL
   OR source = 'staff'
   OR (source = 'ai' AND released_at <= now() - interval '24 hours');

-- ============== Phase 4: alerts shared by every capability ==============
-- One row per alert any part of the Engine raises: model monitoring,
-- automatic rollback, consumer lag, freshness and data quality. The same
-- alert also goes to the events.team02.alerts topic (key = kind) and to the
-- raising program's log. Append-only: an alert is never updated or deleted.
CREATE TABLE IF NOT EXISTS alerts (
    alert_id   BIGSERIAL   PRIMARY KEY,
    raised_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    kind       TEXT        NOT NULL CHECK (kind IN (
                   'model_accuracy', 'rollback', 'consumer_lag',
                   'freshness', 'data_quality')),
    subject    TEXT        NOT NULL,
    value      DOUBLE PRECISION,
    threshold  DOUBLE PRECISION,
    message    TEXT        NOT NULL,
    details    JSONB       NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS alerts_kind_raised_at ON alerts (kind, raised_at DESC);

-- ============== Phase 4: decision explanations ==============
-- Top three features per decision: [{"feature", "contribution"}, ...].
-- parity_samples holds Spark's, for the parity check. NULL on older rows.
ALTER TABLE decisions ADD COLUMN IF NOT EXISTS top_features JSONB;
ALTER TABLE parity_samples ADD COLUMN IF NOT EXISTS top_features JSONB;

-- ============== Phase 4: data-quality checks ==============
-- One verdict per live region-hour, written by the features job in the same
-- transaction as the feature row (spark/app/quality.py). Inference decides
-- only hours that passed; training and promotion leave out hours that
-- failed. A rerun of the features job for an hour replaces its verdict, so a
-- repaired hour can pass and be decided late. Every failure also raises a
-- 'data_quality' alert (alerts table, alerts topic, log line).
CREATE TABLE IF NOT EXISTS data_quality (
    region      TEXT        NOT NULL,
    hour        TIMESTAMPTZ NOT NULL,
    passed      BOOLEAN     NOT NULL,
    reasons     JSONB       NOT NULL DEFAULT '[]'::jsonb,  -- why it failed
    measures    JSONB       NOT NULL DEFAULT '{}'::jsonb,  -- events, baseline, ...
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, hour)
);

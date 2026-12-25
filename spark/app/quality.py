"""Data-quality checks for each live region-hour.

The features job (features.py) calls this module for every live region-hour
it computes, before the feature rows are stored. A region-hour is one batch:
the routed events of one region in one UTC hour and the feature row built
from them. A batch passes only if all three kinds of check pass:

1. REQUIRED FIELDS on the routed events: every bed-reporting event
   (clinic_visit, symptom_report, hospital_admission) has ``available_beds``,
   and every event has an ``age``. Validation already demands both, so a
   failure here means something between validation and features is broken.
2. VALUES IN RANGE on the feature row: counts are present and not negative,
   shares are between 0 and 1, beds are not negative and the minimum is not
   above the average, at most as many transported patients as emergency
   incidents, nothing is NaN, and bed numbers exist whenever bed reports do.
   Ages are 0 to 120, as in the contract.
3. COUNTS IN LINE WITH RECENT HOURS: the batch's event count is at least
   DQ_MIN_VOLUME_RATIO (25%) of the median of the same region's previous
   DQ_BASELINE_HOURS (24) hours. This catches an hour whose events were never
   routed, for example when the pipeline did not run: its feature row would
   be all zeros and the model would confidently decide from nothing. Only
   the low side is checked. A surge in volume is what an outbreak looks like,
   so blocking high counts would block decisions exactly when they matter.
   The check is skipped when there are fewer than DQ_MIN_BASELINE_HOURS (6)
   earlier hours of data, or the median is below DQ_MIN_BASELINE (20) events.

The result of each batch is stored in the ``data_quality`` table (one row per
region and hour: passed, the reasons, and the measured values). The inference
service decides only hours that passed, and training and promotion leave out
hours that failed. Each failed batch also raises a ``data_quality`` alert: a
row in ``alerts``, a message on ``events.team02.alerts``, and a log line.

This module is plain Python with no Spark import, so its rules are unit
tested on their own, without Spark (tests/test_quality.py).
"""

import json
import math
import os
import statistics
from datetime import datetime, timedelta, timezone

COUNT_COLUMNS = (
    "general_health_report",
    "clinic_visit",
    "emergency_incident",
    "vaccination",
    "symptom_report",
    "hospital_admission",
    "transported",
)
BED_EVENT_COLUMNS = ("clinic_visit", "symptom_report", "hospital_admission")
SHARE_COLUMNS = ("severe_share", "sniffles_share")
NUMBER_COLUMNS = ("admissions_per_report", "min_beds", "avg_beds") + SHARE_COLUMNS

MIN_VOLUME_RATIO = float(os.environ.get("DQ_MIN_VOLUME_RATIO", "0.25"))
BASELINE_HOURS = int(os.environ.get("DQ_BASELINE_HOURS", "24"))
MIN_BASELINE_HOURS = int(os.environ.get("DQ_MIN_BASELINE_HOURS", "6"))
MIN_BASELINE = float(os.environ.get("DQ_MIN_BASELINE", "20"))

ALERT_KIND = "data_quality"


# ------------------------------------------------------------------ hours ---

def hour_text(value):
    """An hour as UTC text like 2026-12-10T13:00:00Z."""
    if isinstance(value, str):
        value = parse_hour(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_hour(text):
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


# ----------------------------------------------------------------- checks ---

def _bad_number(value):
    return isinstance(value, float) and (math.isnan(value) or math.isinf(value))


def feature_reasons(row):
    """Reasons a feature row's values are out of range (empty when fine)."""
    reasons = []
    for name in COUNT_COLUMNS:
        value = row.get(name)
        if value is None:
            reasons.append(f"{name} count is missing")
        elif value < 0:
            reasons.append(f"{name} count is negative ({value})")
    for name in NUMBER_COLUMNS:
        if _bad_number(row.get(name)):
            reasons.append(f"{name} is not a finite number")
    for name in SHARE_COLUMNS:
        value = row.get(name)
        if value is not None and not _bad_number(value) and not 0 <= value <= 1:
            reasons.append(f"{name} {value} is outside 0 to 1")
    ratio = row.get("admissions_per_report")
    if ratio is not None and not _bad_number(ratio) and ratio < 0:
        reasons.append(f"admissions_per_report {ratio} is negative")

    min_beds, avg_beds = row.get("min_beds"), row.get("avg_beds")
    for name, value in (("min_beds", min_beds), ("avg_beds", avg_beds)):
        if value is not None and not _bad_number(value) and value < 0:
            reasons.append(f"{name} {value} is negative")
    if (min_beds is not None and avg_beds is not None
            and not _bad_number(min_beds) and not _bad_number(avg_beds)
            and min_beds > avg_beds + 1e-9):
        reasons.append(f"min_beds {min_beds} is above avg_beds {avg_beds}")
    bed_reports = sum(row.get(name) or 0 for name in BED_EVENT_COLUMNS)
    if bed_reports > 0 and (min_beds is None or avg_beds is None):
        reasons.append(f"{bed_reports} bed reports but no bed numbers")

    transported, incidents = row.get("transported"), row.get("emergency_incident")
    if transported is not None and incidents is not None and transported > incidents:
        reasons.append(
            f"transported {transported} is above emergency incidents {incidents}"
        )
    return reasons


def event_reasons(stats):
    """Reasons from the routed events of one region-hour (empty when fine).

    ``stats`` has ``missing_beds`` (bed-reporting events without
    available_beds) and ``bad_age`` (events whose age is missing or outside
    0 to 120); a missing ``stats`` means the hour had no events at all.
    """
    if not stats:
        return []
    reasons = []
    if stats.get("missing_beds"):
        reasons.append(
            f"{stats['missing_beds']} bed-reporting events have no available_beds"
        )
    if stats.get("bad_age"):
        reasons.append(f"{stats['bad_age']} events have an age missing or outside 0 to 120")
    return reasons


def volume_check(events, earlier_totals):
    """(reason or None, measures) for the batch's event count.

    ``earlier_totals`` holds the region's event counts for its previous
    hours, oldest first, with 0 for an hour that had none.
    """
    measures = {"events": events, "baseline_hours": len(earlier_totals)}
    if len(earlier_totals) < MIN_BASELINE_HOURS:
        measures["volume_check"] = "skipped: not enough earlier hours"
        return None, measures
    baseline = statistics.median(earlier_totals)
    floor = MIN_VOLUME_RATIO * baseline
    measures.update({"baseline_median": baseline, "minimum_events": floor})
    if baseline < MIN_BASELINE:
        measures["volume_check"] = "skipped: baseline too small"
        return None, measures
    if events < floor:
        return (
            f"{events} events is below {MIN_VOLUME_RATIO:.0%} of the median "
            f"{baseline:g} of the previous {len(earlier_totals)} hours "
            f"(minimum {floor:g})"
        ), measures
    return None, measures


# --------------------------------------------------------------- evaluate ---

def evaluate(feature_rows, event_stats):
    """Check every feature row. Returns one verdict dict per row.

    Args:
        feature_rows: dicts with ``region``, ``hour`` (UTC text) and the
            feature columns, one per region-hour to check.
        event_stats: dicts with ``region``, ``hour`` (UTC text), ``events``,
            ``missing_beds`` and ``bad_age``, one per region-hour that had
            events. They should cover at least the BASELINE_HOURS before the
            first checked hour, so the volume check has its history.

    Returns:
        dicts with ``region``, ``hour``, ``passed``, ``reasons`` (a list)
        and ``measures`` (a dict), in the order of ``feature_rows``.
    """
    stats = {(s["region"], hour_text(s["hour"])): s for s in event_stats}
    hours_seen = [parse_hour(hour) for _, hour in stats]
    first_hour = min(hours_seen) if hours_seen else None

    verdicts = []
    for row in feature_rows:
        region, hour = row["region"], hour_text(row["hour"])
        this_hour = parse_hour(hour)
        batch = stats.get((region, hour))

        earlier = []
        for back in range(BASELINE_HOURS, 0, -1):
            earlier_hour = this_hour - timedelta(hours=back)
            if first_hour is None or earlier_hour < first_hour:
                continue  # before any routed data: not a quiet hour
            earlier_stats = stats.get((region, hour_text(earlier_hour)))
            earlier.append(earlier_stats["events"] if earlier_stats else 0)

        events = batch["events"] if batch else 0
        reasons = feature_reasons(row) + event_reasons(batch)
        volume_reason, measures = volume_check(events, earlier)
        if volume_reason:
            reasons.append(volume_reason)
        if batch:
            measures.update(
                {"missing_beds": batch.get("missing_beds", 0),
                 "bad_age": batch.get("bad_age", 0)}
            )
        verdicts.append({
            "region": region,
            "hour": hour,
            "passed": not reasons,
            "reasons": reasons,
            "measures": measures,
        })
    return verdicts


# ----------------------------------------------------------------- storage ---

UPSERT_SQL = """
    INSERT INTO data_quality (region, hour, passed, reasons, measures, checked_at)
    VALUES %s
    ON CONFLICT (region, hour) DO UPDATE SET
        passed = EXCLUDED.passed,
        reasons = EXCLUDED.reasons,
        measures = EXCLUDED.measures,
        checked_at = EXCLUDED.checked_at
"""
UPSERT_TEMPLATE = "(%s, %s::timestamptz, %s, %s::jsonb, %s::jsonb, now())"


def upsert_values(verdicts):
    """Rows for UPSERT_SQL, one per verdict."""
    return [
        (v["region"], v["hour"], v["passed"],
         json.dumps(v["reasons"]), json.dumps(v["measures"], default=str))
        for v in verdicts
    ]


# ------------------------------------------------------------------ alerts ---

def log(msg, /, **fields):
    record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "msg": msg, **fields}
    print(json.dumps(record, default=str), flush=True)


def alert_for(verdict):
    """(subject, message, value, threshold, details) for a failed verdict."""
    measures = verdict["measures"]
    return (
        f"features {verdict['region']} {verdict['hour']}",
        f"{verdict['region']} {verdict['hour']} kept out of decisions and "
        f"training: " + "; ".join(verdict["reasons"]),
        measures.get("events"),
        measures.get("minimum_events"),
        {"region": verdict["region"], "hour": verdict["hour"],
         "reasons": verdict["reasons"], "measures": measures},
    )


def raise_alerts(conn, publish, verdicts):
    """Raise one data_quality alert for each failed verdict.

    The same three parts as app/alerts.py: each row is committed to the
    ``alerts`` table first (the record of truth), then every alert is
    published to the alerts topic through ``publish``, a function that takes
    a list of (key, JSON value) pairs, then each is logged. The Spark image
    has no confluent_kafka, so features.py publishes with Spark's Kafka
    writer instead of app/alerts.py's producer. Returns the alerts.
    """
    raised = []
    for verdict in verdicts:
        if verdict["passed"]:
            continue
        subject, message, value, threshold, details = alert_for(verdict)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO alerts (kind, subject, value, threshold, message, details)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING alert_id, raised_at
                """,
                (ALERT_KIND, subject, value, threshold, message,
                 json.dumps(details, default=str)),
            )
            alert_id, raised_at = cur.fetchone()
        conn.commit()
        raised.append({
            "alert_id": alert_id,
            "raised_at": raised_at.isoformat()
            if hasattr(raised_at, "isoformat") else str(raised_at),
            "kind": ALERT_KIND,
            "subject": subject,
            "value": value,
            "threshold": threshold,
            "message": message,
            "details": details,
        })

    if raised:
        try:
            publish([(a["kind"], json.dumps(a, default=str)) for a in raised])
        except Exception as exc:  # the table already holds every alert
            log("could not publish data_quality alerts; they are stored in the "
                "alerts table", error=repr(exc),
                alert_ids=[a["alert_id"] for a in raised])
    for alert in raised:
        log("ALERT", **alert)
    return raised

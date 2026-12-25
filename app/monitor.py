"""Model monitoring and automatic rollback.

Runs every hour as the CronJob ``phase4-monitor`` (k8s/monitor-cronjob.yaml)
from the team image. Each run:

1. MEASURES how right the active model version has been, from its own stored
   decisions joined to the statuses we trust (the ``trusted_status`` view,
   our label policy). The window is the last WINDOW_HOURS (24) labeled hours
   of that version's decisions, about 120 region-hours. Decisions made by an
   earlier version never count, so a newly activated version starts with an
   empty window.
2. JUDGES the window only when it holds at least MIN_LABELED (50) labeled
   decisions; otherwise it logs "not enough statuses" and stops.
   The measure is the one promotion uses (promote.py): ALERT recall first,
   then macro F1. Two guards keep a single rare hour from rolling back a
   good model:
     * a class counts in macro F1 only with at least MIN_CLASS_LABELS (5)
       labels in the window;
     * ALERT recall is judged only with at least MIN_ALERT_LABELS (3) ALERT
       labels in the window (live hours have had none so far).
   The version fails when macro F1 < MACRO_F1_THRESHOLD (0.70) or, when it is
   judged, ALERT recall < ALERT_RECALL_THRESHOLD (0.5).
3. ALERTS once per version (kind 'model_accuracy', subject = the version),
   through alerts.raise_alert: a row in ``alerts``, a message on
   ``events.team02.alerts``, and a log line.
4. ROLLS BACK with no person involved: the active pointer moves to
   ``previous_id``, the failed version is marked 'rejected' with the alert's
   id in its reason, and a 'rollback' alert records both versions and the
   alert that caused it. The inference service reads the pointer every poll,
   so the previous version decides from its next hour.

If a run raised the alert but stopped before rolling back, the next run sees
the alert for the still-active version and finishes the rollback. With no
previous version to go back to, the alert stands and the version keeps
serving (logged).

Statuses arrive late and AI statuses are trusted only once 24 hours old, so
the alert comes roughly 30 to 35 hours after a bad version starts deciding.

Environment (defaults in brackets): WINDOW_HOURS [24], MIN_LABELED [50],
MIN_CLASS_LABELS [5], MIN_ALERT_LABELS [3], MACRO_F1_THRESHOLD [0.70],
ALERT_RECALL_THRESHOLD [0.5], plus the POSTGRES_* and Kafka settings.

Exit status: 0 when the run finished (judged, skipped, alerted or rolled
back), 1 on an error.
"""

import json
import os
import sys
from datetime import datetime, timezone

import alerts
import db

CLASSES = ("LOW", "WATCH", "ALERT")

WINDOW_HOURS = int(os.environ.get("WINDOW_HOURS", "24"))
MIN_LABELED = int(os.environ.get("MIN_LABELED", "50"))
MIN_CLASS_LABELS = int(os.environ.get("MIN_CLASS_LABELS", "5"))
MIN_ALERT_LABELS = int(os.environ.get("MIN_ALERT_LABELS", "3"))
MACRO_F1_THRESHOLD = float(os.environ.get("MACRO_F1_THRESHOLD", "0.70"))
ALERT_RECALL_THRESHOLD = float(os.environ.get("ALERT_RECALL_THRESHOLD", "0.5"))


def log(msg, /, **fields):
    record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "msg": msg, **fields}
    print(json.dumps(record, default=str), flush=True)


# --------------------------------------------------------------- measure ---

def window_metrics(pairs, min_class_labels=MIN_CLASS_LABELS,
                   min_alert_labels=MIN_ALERT_LABELS):
    """Measures for (decision, actual status) pairs.

    macro_f1 averages F1 over the classes with at least min_class_labels
    actual labels; alert_recall is None unless ALERT has at least
    min_alert_labels actual labels.
    """
    counts = {c: {"tp": 0, "fp": 0, "fn": 0, "labels": 0} for c in CLASSES}
    for predicted, actual in pairs:
        counts[actual]["labels"] += 1
        if predicted == actual:
            counts[actual]["tp"] += 1
        else:
            counts[predicted]["fp"] += 1
            counts[actual]["fn"] += 1

    f1, recall = {}, {}
    for c in CLASSES:
        tp, fp, fn = counts[c]["tp"], counts[c]["fp"], counts[c]["fn"]
        recall[c] = tp / (tp + fn) if tp + fn else None
        precision = tp / (tp + fp) if tp + fp else 0.0
        r = recall[c] or 0.0
        f1[c] = 2 * precision * r / (precision + r) if precision + r else 0.0

    judged = [c for c in CLASSES if counts[c]["labels"] >= min_class_labels]
    macro_f1 = sum(f1[c] for c in judged) / len(judged) if judged else None
    alert_recall = (recall["ALERT"]
                    if counts["ALERT"]["labels"] >= min_alert_labels else None)
    correct = sum(counts[c]["tp"] for c in CLASSES)
    return {
        "labeled": len(pairs),
        "correct": correct,
        "labels": {c: counts[c]["labels"] for c in CLASSES},
        "f1": f1,
        "classes_in_macro_f1": judged,
        "macro_f1": macro_f1,
        "alert_recall": alert_recall,
    }


def breach(metrics):
    """(measure, value, threshold) for the first failed measure, or None.

    ALERT recall comes first, as in promotion.
    """
    if (metrics["alert_recall"] is not None
            and metrics["alert_recall"] < ALERT_RECALL_THRESHOLD):
        return "alert_recall", metrics["alert_recall"], ALERT_RECALL_THRESHOLD
    if metrics["macro_f1"] is not None and metrics["macro_f1"] < MACRO_F1_THRESHOLD:
        return "macro_f1", metrics["macro_f1"], MACRO_F1_THRESHOLD
    return None


# ------------------------------------------------------------- database ---

def window_pairs(cur, version_id):
    """The version's decisions in its last WINDOW_HOURS labeled hours."""
    cur.execute(
        """
        WITH labeled AS (
            SELECT d.region, d.hour, d.decision, s.status
            FROM decisions d
            JOIN trusted_status s ON s.region = d.region AND s.hour = d.hour
            WHERE d.model_version = %s
        ),
        last_hours AS (
            SELECT DISTINCT hour FROM labeled ORDER BY hour DESC LIMIT %s
        )
        SELECT l.region, l.hour, l.decision, l.status
        FROM labeled l JOIN last_hours h ON h.hour = l.hour
        ORDER BY l.hour, l.region
        """,
        (version_id, WINDOW_HOURS),
    )
    return cur.fetchall()


def earlier_alert(cur, version_id):
    """The model_accuracy alert already raised for this version, if any."""
    cur.execute(
        """SELECT alert_id FROM alerts
           WHERE kind = 'model_accuracy' AND subject = %s
           ORDER BY alert_id LIMIT 1""",
        (version_id,),
    )
    row = cur.fetchone()
    return row["alert_id"] if row else None


def roll_back(conn, producer, bad_version, cause_alert_id):
    """Move the pointer from bad_version to its previous version.

    Returns the version now active, or None when there was nothing to do.
    """
    with conn, conn.cursor() as cur:  # one transaction
        cur.execute("SELECT version_id, previous_id FROM active_model FOR UPDATE")
        pointer = cur.fetchone()
        if pointer is None or pointer["version_id"] != bad_version:
            log("pointer already moved; no rollback", version=bad_version,
                pointer=pointer)
            return None
        previous = pointer["previous_id"]
        if previous is None:
            log("no previous version to roll back to; the active version keeps "
                "serving", version=bad_version, alert_id=cause_alert_id)
            return None
        cur.execute(
            """UPDATE active_model SET version_id = %s, previous_id = NULL,
                      activated_at = now()""",
            (previous,),
        )
        cur.execute(
            """UPDATE model_versions SET state = 'active', reject_reason = NULL,
                      state_changed_at = now() WHERE version_id = %s""",
            (previous,),
        )
        cur.execute(
            """UPDATE model_versions SET state = 'rejected', reject_reason = %s,
                      state_changed_at = now() WHERE version_id = %s""",
            (f"rolled back by monitoring after alert {cause_alert_id}", bad_version),
        )
    log("rolled back", from_version=bad_version, to_version=previous,
        alert_id=cause_alert_id)
    alerts.raise_alert(
        conn, producer, "rollback", bad_version,
        f"rolled back {bad_version} to {previous} after model_accuracy "
        f"alert {cause_alert_id}",
        details={"from_version": bad_version, "to_version": previous,
                 "cause_alert_id": cause_alert_id},
    )
    return previous


# ------------------------------------------------------------------ run ---

def run(conn, producer):
    with conn, conn.cursor() as cur:
        active = db.active_model_row(cur)
        if active is None:
            log("no active model version; nothing to monitor")
            return "no_active"
        version = active["version_id"]
        alert_id = earlier_alert(cur, version)
        rows = [] if alert_id else window_pairs(cur, version)

    if alert_id:
        # Alerted in an earlier run but still active: finish the rollback.
        log("alert already raised for the active version; rolling back",
            version=version, alert_id=alert_id)
        return "rolled_back" if roll_back(conn, producer, version, alert_id) else "alerted"

    metrics = window_metrics([(r["decision"], r["status"]) for r in rows])
    hours = sorted({r["hour"] for r in rows})
    window = [hours[0], hours[-1]] if hours else None
    if metrics["labeled"] < MIN_LABELED:
        log("not enough statuses to judge", version=version, window=window,
            labeled=metrics["labeled"], needed=MIN_LABELED)
        return "skipped"

    failed = breach(metrics)
    log("judged", version=version, window=window, failed=failed, **metrics)
    if failed is None:
        return "ok"

    measure, value, threshold = failed
    alert = alerts.raise_alert(
        conn, producer, "model_accuracy", version,
        f"{version} {measure} {value:.3f} is below {threshold} over its last "
        f"{len(hours)} labeled hours ({metrics['labeled']} decisions)",
        value=value, threshold=threshold,
        details={"measure": measure, "window": window, **metrics},
    )
    return "rolled_back" if roll_back(conn, producer, version, alert["alert_id"]) else "alerted"


def main():
    conn = db.connect()
    try:
        outcome = run(conn, alerts.make_producer())
        log("monitor run finished", outcome=outcome)
    except Exception as exc:  # the CronJob shows the failure; next hour retries
        log("monitor run failed", error=repr(exc))
        return 1
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

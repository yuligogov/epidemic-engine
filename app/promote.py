"""Promotion Job: make a model version active only when it has earned it.

Runs as a Kubernetes Job from the team image (k8s/promote-job.yaml), after
each training run, or by hand. For one candidate model version it:

1. runs the PARITY CHECK: for every row in ``parity_samples`` (Spark's
   probabilities for about 50 fixed region-hours, written at training time),
   it scores the same feature row in Python with ``scoring.score``, the code
   the inference service runs. It passes only if every probability is within
   PARITY_TOLERANCE (0.000001) of Spark's, every decision is the same, and
   the top features match Spark's;
2. EVALUATES the candidate and the active version on the candidate's three
   held-out days (feature rows joined to the trusted statuses that have
   arrived, see the trusted_status view),
   both scored in Python;
3. PROMOTES it only if parity passed and it does at least as well as the
   active version: higher recall on ALERT, or the same ALERT recall and a
   macro F1 at least as high. A missed outbreak is the costliest mistake, so
   ALERT recall comes first; macro F1 breaks ties so a model cannot win by
   calling everything ALERT. The first version is promoted when it passes
   parity, since there is nothing to compare with.

Promotion changes one row, ``active_model``, in the same transaction that
marks the versions active and retired. The inference service reads that
pointer every poll, so the new version is used from its next hour without a
restart. A version that fails stays in ``model_versions`` with state
'rejected' and the reason; the active version keeps serving.

Usage (inside the Job, or ``python app/promote.py`` with the POSTGRES_*
variables set):
    promote.py                     # newest 'candidate' version
    promote.py --version <id>      # a specific version
    promote.py --rollback          # point back to the previous active version

``BREAK_FEATURE_ORDER=1`` (read by scoring.py) makes the parity check fail on
purpose, to produce a rejected version for the evidence.

Exit status: 0 when the decision was made and recorded (promoted or rejected),
1 on an error.
"""

import argparse
import json
import sys
from datetime import timedelta, timezone

import db
import scoring

PARITY_TOLERANCE = 1e-6
HOLDOUT_DAYS = 3


def log(message, **fields):
    print(json.dumps({"msg": message, **fields}, default=str), flush=True)


# ---------------------------------------------------------------- parity ---

def parity_check(cur, model):
    """Compare Python scoring with Spark's stored probabilities.

    Returns:
        (passed, report) where report has the sample count, the number that
        differ, the largest probability difference and a few examples.
    """
    cur.execute(
        """
        SELECT p.region, p.hour, p.p_low, p.p_watch, p.p_alert, p.decision,
               p.top_features AS spark_top_features, f.*
        FROM parity_samples p
        LEFT JOIN features_hourly f ON f.region = p.region AND f.hour = p.hour
        WHERE p.version_id = %s
        ORDER BY p.hour, p.region
        """,
        (model.version_id,),
    )
    samples = cur.fetchall()
    report = {"samples": len(samples), "mismatches": 0, "max_difference": 0.0,
              "explanation_mismatches": 0, "examples": []}
    if not samples:
        report["error"] = "no parity samples stored for this version"
        return False, report

    for s in samples:
        if s.get("computed_at") is None:  # the LEFT JOIN found no feature row
            report["mismatches"] += 1
            report["examples"].append({"region": s["region"], "hour": s["hour"],
                                       "problem": "no feature row"})
            continue
        decision, probs = scoring.score(model, s)
        spark = {"LOW": s["p_low"], "WATCH": s["p_watch"], "ALERT": s["p_alert"]}
        diff = max(abs(probs[c] - spark[c]) for c in spark)
        report["max_difference"] = max(report["max_difference"], diff)

        python_top = scoring.explain(model, s, decision)
        spark_top = s["spark_top_features"]
        # Versions trained before explanations existed have no explanations stored.
        same_top = spark_top is None or explanations_match(python_top, spark_top)
        if not same_top:
            report["explanation_mismatches"] += 1

        if diff > PARITY_TOLERANCE or decision != s["decision"] or not same_top:
            report["mismatches"] += 1
            if len(report["examples"]) < 3:
                report["examples"].append({
                    "region": s["region"], "hour": s["hour"],
                    "python": {"decision": decision, **probs, "top_features": python_top},
                    "spark": {"decision": s["decision"], **spark, "top_features": spark_top},
                })
    return report["mismatches"] == 0, report


def explanations_match(python_top, spark_top):
    """Same features in the same order, each contribution within tolerance."""
    if [f["feature"] for f in python_top] != [f["feature"] for f in spark_top]:
        return False
    return all(abs(p["contribution"] - s["contribution"]) <= PARITY_TOLERANCE
               for p, s in zip(python_top, spark_top))


# ------------------------------------------------------------ evaluation ---

def holdout_window(row):
    """[start, end) of the candidate's held-out hours."""
    end = row["data_window_end"]
    start = row.get("holdout_start") or end - timedelta(days=HOLDOUT_DAYS)
    return start, end


def holdout_rows(cur, start, end):
    """Feature rows in the window that have a trusted status, in a fixed order.

    Statuses come from the trusted_status view (our label policy, change
    request CR-2026-12), the same labels training uses. Region-hours that
    failed their data-quality checks are left out, as in training.
    """
    cur.execute(
        """
        SELECT f.*, s.status
        FROM features_hourly f
        JOIN trusted_status s ON s.region = f.region AND s.hour = f.hour
        WHERE f.hour >= %s AND f.hour < %s
          AND NOT EXISTS (
              SELECT 1 FROM data_quality q
              WHERE q.region = f.region AND q.hour = f.hour AND NOT q.passed
          )
        ORDER BY f.hour, f.region
        """,
        (start, end),
    )
    return cur.fetchall()


def evaluate(model, rows):
    """Recall per class, ALERT recall and macro F1 of a model on labeled rows."""
    classes = model.classes
    counts = {c: {"tp": 0, "fp": 0, "fn": 0} for c in classes}
    correct = 0
    for row in rows:
        predicted, _ = scoring.score(model, row)
        actual = row["status"]
        if predicted == actual:
            counts[actual]["tp"] += 1
            correct += 1
        else:
            counts[predicted]["fp"] += 1
            if actual in counts:
                counts[actual]["fn"] += 1

    recall, f1 = {}, {}
    for c in classes:
        tp, fp, fn = counts[c]["tp"], counts[c]["fp"], counts[c]["fn"]
        recall[c] = tp / (tp + fn) if tp + fn else None  # None: class absent
        precision = tp / (tp + fp) if tp + fp else 0.0
        r = recall[c] or 0.0
        f1[c] = 2 * precision * r / (precision + r) if precision + r else 0.0
    present = [c for c in classes if recall[c] is not None]
    macro_f1 = sum(f1[c] for c in present) / len(present) if present else 0.0
    return {
        "rows": len(rows),
        "accuracy": correct / len(rows) if rows else None,
        "alert_recall": recall.get("ALERT"),
        "macro_f1": macro_f1,
        "recall": recall,
    }


def at_least_as_good(candidate, active):
    """The promotion rule: ALERT recall first, then macro F1."""
    cand_recall = candidate["alert_recall"]
    act_recall = active["alert_recall"]
    if cand_recall is not None and act_recall is not None and cand_recall != act_recall:
        return cand_recall > act_recall
    return candidate["macro_f1"] >= active["macro_f1"]


# ------------------------------------------------------------- recording ---

def reject(cur, version_id, reason):
    cur.execute(
        """UPDATE model_versions
           SET state = 'rejected', reject_reason = %s, state_changed_at = now()
           WHERE version_id = %s""",
        (reason, version_id),
    )
    log("rejected", version=version_id, reason=reason)


def activate(cur, version_id, previous_id):
    """Move the pointer and the states in one transaction (the caller's)."""
    cur.execute(
        """
        INSERT INTO active_model (id, version_id, previous_id, activated_at)
        VALUES (TRUE, %s, %s, now())
        ON CONFLICT (id) DO UPDATE
        SET version_id = EXCLUDED.version_id,
            previous_id = EXCLUDED.previous_id,
            activated_at = EXCLUDED.activated_at
        """,
        (version_id, previous_id),
    )
    cur.execute(
        """UPDATE model_versions SET state = 'active', reject_reason = NULL,
                  state_changed_at = now() WHERE version_id = %s""",
        (version_id,),
    )
    if previous_id and previous_id != version_id:
        cur.execute(
            """UPDATE model_versions SET state = 'retired', state_changed_at = now()
               WHERE version_id = %s AND state = 'active'""",
            (previous_id,),
        )
    log("promoted", version=version_id, previous=previous_id)


# ------------------------------------------------------------------ main ---

def choose_candidate(cur, version_id):
    if version_id:
        cur.execute("SELECT * FROM model_versions WHERE version_id = %s", (version_id,))
    else:
        cur.execute("""SELECT * FROM model_versions WHERE state = 'candidate'
                       ORDER BY created_at DESC LIMIT 1""")
    return cur.fetchone()


def promote(conn, version_id=None):
    with conn, conn.cursor() as cur:  # one transaction for the whole decision
        row = choose_candidate(cur, version_id)
        if row is None:
            log("no candidate model version to consider", requested=version_id)
            return
        candidate = scoring.model_from_row(row)
        active_row = db.active_model_row(cur)
        log("considering", version=candidate.version_id,
            active=active_row["version_id"] if active_row else None)

        if active_row and active_row["version_id"] == candidate.version_id:
            log("already active; nothing to do", version=candidate.version_id)
            return

        passed, report = parity_check(cur, candidate)
        log("parity check", version=candidate.version_id, passed=passed, **report)
        if not passed:
            reject(cur, candidate.version_id,
                   f"parity check failed: {report['mismatches']} of {report['samples']} "
                   f"samples differ (max probability difference "
                   f"{report['max_difference']:.3g}, tolerance {PARITY_TOLERANCE}; "
                   f"{report['explanation_mismatches']} with different top features)")
            return

        start, end = holdout_window(row)
        rows = holdout_rows(cur, start, end)
        cand_eval = evaluate(candidate, rows)
        log("evaluation", version=candidate.version_id, window=[start, end], **cand_eval)

        if active_row is None:
            log("no active version yet; promoting because parity passed")
            activate(cur, candidate.version_id, None)
            return

        active = scoring.model_from_row(active_row)
        act_eval = evaluate(active, rows)
        log("evaluation", version=active.version_id, window=[start, end], **act_eval)

        if at_least_as_good(cand_eval, act_eval):
            activate(cur, candidate.version_id, active.version_id)
        else:
            reject(cur, candidate.version_id,
                   f"worse than active {active.version_id} on held-out days "
                   f"{start.astimezone(timezone.utc):%Y-%m-%d %H:%M} to "
                   f"{end.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC: "
                   f"ALERT recall {cand_eval['alert_recall']} vs {act_eval['alert_recall']}, "
                   f"macro F1 {cand_eval['macro_f1']:.4f} vs {act_eval['macro_f1']:.4f}")


def rollback(conn):
    """Point back to the previous active version."""
    with conn, conn.cursor() as cur:
        cur.execute("SELECT version_id, previous_id FROM active_model")
        pointer = cur.fetchone()
        if pointer is None or pointer["previous_id"] is None:
            log("nothing to roll back to", pointer=pointer)
            return
        bad, previous = pointer["version_id"], pointer["previous_id"]
        cur.execute(
            """UPDATE active_model SET version_id = %s, previous_id = NULL,
                      activated_at = now()""",
            (previous,),
        )
        cur.execute("""UPDATE model_versions SET state = 'active', state_changed_at = now()
                       WHERE version_id = %s""", (previous,))
        cur.execute("""UPDATE model_versions SET state = 'retired', state_changed_at = now()
                       WHERE version_id = %s""", (bad,))
        log("rolled back", from_version=bad, to_version=previous)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", help="model version to consider (default: newest candidate)")
    parser.add_argument("--rollback", action="store_true",
                        help="point back to the previous active version")
    args = parser.parse_args()

    conn = db.connect()
    try:
        if args.rollback:
            rollback(conn)
        else:
            promote(conn, args.version)
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log("promotion failed", error=repr(exc))
        sys.exit(1)

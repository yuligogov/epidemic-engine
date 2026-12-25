"""The inference service: one LOW / WATCH / ALERT decision per region and hour.

Runs forever as a Deployment (k8s/inference.yaml). Every POLL_SECONDS it:

1. reads the active model version (the ``active_model`` pointer), fresh each
   time, so a promotion is used from the next hour without a restart;
2. finds live feature rows (``features_hourly``, source 'live') that have no
   decision yet and passed their data-quality checks (``data_quality``),
   oldest first, from the last LOOKBACK_HOURS. That covers the hour that just ended and any hours missed while the service was down, so no
   good hour is left without a decision;
3. scores each row with ``scoring.score``, the same code the parity check uses,
   and gets its top features with ``scoring.explain``;
4. stores the decision in the ``decisions`` table, once per region and hour
   (``ON CONFLICT DO NOTHING``), and only then sends it to
   ``events.team02.decisions`` with the region as key.

If no model is active yet, it waits and logs that. If the store or Kafka is
down, it logs the error and tries again on the next poll; an hour is never
skipped, only decided late.

Environment:
    POSTGRES_*: from the postgres-credentials Secret (see db.py).
    KAFKA_BOOTSTRAP_SERVERS: optional, see kafka_config.py.
    POLL_SECONDS: seconds between checks (default 60).
    LOOKBACK_HOURS: how far back to look for undecided hours (default 48).
"""

import json
import os
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

import db
import kafka_config
import scoring
import topics

POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "60"))
LOOKBACK_HOURS = int(os.environ.get("LOOKBACK_HOURS", "48"))


def log(message, **fields):
    record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "msg": message, **fields}
    print(json.dumps(record, default=str), flush=True)


def undecided_rows(cur):
    """Live feature rows from the last LOOKBACK_HOURS that have no decision.

    Only rows whose data-quality verdict passed (the data_quality
    table) are decided. A failed or not-yet-checked hour waits; if the
    features job is rerun for it and it passes, it is decided late, as long
    as it is still within LOOKBACK_HOURS.
    """
    cur.execute(
        """
        SELECT f.*
        FROM features_hourly f
        JOIN data_quality q
          ON q.region = f.region AND q.hour = f.hour AND q.passed
        LEFT JOIN decisions d ON d.region = f.region AND d.hour = f.hour
        WHERE f.source = 'live'
          AND f.hour >= now() - make_interval(hours => %s)
          AND d.region IS NULL
        ORDER BY f.hour, f.region
        """,
        (LOOKBACK_HOURS,),
    )
    return cur.fetchall()


def decision_record(row, model, decision, probs, top_features):
    """The decision as stored and as sent to Kafka."""
    return {
        "region": row["region"],
        "hour": row["hour"].astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "decision": decision,
        "p_low": probs["LOW"],
        "p_watch": probs["WATCH"],
        "p_alert": probs["ALERT"],
        "model_version": model.version_id,
        "top_features": top_features,
        "decided_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds")
                      .replace("+00:00", "Z"),
    }


def insert_decision(cur, record):
    """Store one decision. Returns False if this region-hour already had one."""
    cur.execute(
        """
        INSERT INTO decisions (region, hour, decision, p_low, p_watch, p_alert,
                               model_version, top_features, decided_at)
        VALUES (%(region)s, %(hour)s, %(decision)s, %(p_low)s, %(p_watch)s,
                %(p_alert)s, %(model_version)s, %(top_features)s, %(decided_at)s)
        ON CONFLICT (region, hour) DO NOTHING
        """,
        {**record, "top_features": json.dumps(record["top_features"])},
    )
    return cur.rowcount == 1


def run_once(conn, producer):
    """Decide every undecided live hour. Returns the number of decisions made."""
    with conn.cursor() as cur:
        model_row = db.active_model_row(cur)
        if model_row is None:
            log("no active model version yet; waiting")
            conn.rollback()
            return 0
        model = scoring.model_from_row(model_row)
        rows = undecided_rows(cur)
    conn.rollback()  # end the read transaction

    made = 0
    for row in rows:
        decision, probs = scoring.score(model, row)
        top_features = scoring.explain(model, row, decision)
        record = decision_record(row, model, decision, probs, top_features)
        with conn:  # one transaction per decision
            with conn.cursor() as cur:
                inserted = insert_decision(cur, record)
        if not inserted:
            continue
        producer.produce(topics.DECISIONS_TOPIC, key=record["region"],
                         value=json.dumps(record))
        made += 1
        log("decided", **record)

    if made:
        remaining = producer.flush(30)
        if remaining:
            # Stored but not yet confirmed by Kafka; the table is the record of
            # truth and staff can see it, so log loudly rather than retry.
            log("kafka did not confirm every decision", unconfirmed=remaining)
    return made


def main():
    producer = Producer({**kafka_config.connection(), "acks": "all",
                         "enable.idempotence": True})
    conn = None
    log("inference service started", poll_seconds=POLL_SECONDS,
        lookback_hours=LOOKBACK_HOURS)
    while True:
        try:
            if conn is None or conn.closed:
                conn = db.connect()
            run_once(conn, producer)
        except Exception as exc:  # keep serving; the next poll retries
            log("error; will retry", error=repr(exc))
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass
            conn = None
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)

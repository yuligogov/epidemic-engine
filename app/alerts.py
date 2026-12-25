"""Raise an alert the same way from every part of the Engine.

An alert is three things, always together (docs/architecture.md, Phase 4):
  1. a row in the PostgreSQL ``alerts`` table (the record of truth),
  2. a message on ``events.team02.alerts``, keyed by kind,
  3. a JSON log line from the program that raised it.

Usage:
    import alerts, db
    conn = db.connect()
    producer = alerts.make_producer()
    alerts.raise_alert(conn, producer, "consumer_lag", "team02-validate",
                       "validate is 12000 events behind",
                       value=12000, threshold=5000)
"""

import json
from datetime import datetime, timezone

from confluent_kafka import Producer

import kafka_config
import topics

# Must match the CHECK constraint on alerts.kind in k8s/schema.sql.
KINDS = ("model_accuracy", "rollback", "consumer_lag", "freshness", "data_quality")


def log(msg, /, **fields):
    # msg is positional-only, so an alert's own "message" field can be logged.
    record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "msg": msg, **fields}
    print(json.dumps(record, default=str), flush=True)


def make_producer():
    """A producer that waits for the broker to confirm each alert."""
    return Producer({**kafka_config.connection(), "acks": "all",
                     "enable.idempotence": True})


def raise_alert(conn, producer, kind, subject, message,
                value=None, threshold=None, details=None):
    """Store, publish and log one alert. Returns the alert as a dict.

    The row is committed before the message is sent, so an alert Kafka never
    confirms is still in the table and still logged.
    """
    if kind not in KINDS:
        raise ValueError(f"unknown alert kind {kind!r}; expected one of {KINDS}")
    details = details or {}

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO alerts (kind, subject, value, threshold, message, details)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING alert_id, raised_at
            """,
            (kind, subject, value, threshold, message, json.dumps(details, default=str)),
        )
        row = cur.fetchone()
    conn.commit()

    alert = {
        "alert_id": row["alert_id"],
        "raised_at": row["raised_at"].isoformat()
        if hasattr(row["raised_at"], "isoformat") else str(row["raised_at"]),
        "kind": kind,
        "subject": subject,
        "value": value,
        "threshold": threshold,
        "message": message,
        "details": details,
    }

    producer.produce(topics.ALERTS_TOPIC, key=kind, value=json.dumps(alert, default=str))
    unconfirmed = producer.flush(30)

    log("ALERT", **alert)
    if unconfirmed:
        log("kafka did not confirm the alert; it is stored in the alerts table",
            alert_id=alert["alert_id"])
    return alert

"""Consumer-lag and freshness alerts.

Runs hourly at :30 (k8s/lag-check-cronjob.yaml). For each stage it measures
how far behind it is:

  - consumer lag of team02-validate on raw and team02-route-enrich on valid
  - hours since the newest hour in features_hourly, decisions and the three
    Phase 2 analytics tables

A stage over its limit raises one 'firing' alert. Later runs don't repeat it
while the stage is still behind, and raise a 'resolved' alert once it's back
under the limit.

Environment: LAG_LIMIT (events, default 4000), FRESHNESS_LIMIT_HOURS
(default 3), plus the POSTGRES_* and Kafka settings.
"""

import os
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer, TopicPartition

import alerts
import db
import kafka_config
import topics

LAG_LIMIT = int(os.environ.get("LAG_LIMIT", "4000"))
FRESHNESS_LIMIT_HOURS = float(os.environ.get("FRESHNESS_LIMIT_HOURS", "3"))

CONSUMER_GROUPS = {
    f"{topics.TEAM}-validate": topics.RAW_TOPIC,
    f"{topics.TEAM}-route-enrich": topics.VALID_TOPIC,
}

# Features get a row every hour even when nothing was routed (all zeros),
# so only hours with events count.
FRESHNESS_TABLES = {
    "features_hourly": """
        SELECT max(hour) FROM features_hourly
        WHERE source = 'live'
          AND general_health_report + clinic_visit + emergency_incident
              + vaccination + symptom_report + hospital_admission > 0
    """,
    "decisions": "SELECT max(hour) FROM decisions",
    "event_counts_hourly": "SELECT max(hour) FROM event_counts_hourly",
    "region_severity_hourly": "SELECT max(hour) FROM region_severity_hourly",
    "bed_pressure_hourly": "SELECT max(hour) FROM bed_pressure_hourly",
}


def partition_lag(committed, low, high):
    # No committed offset means the group would start from the beginning.
    if committed is None or committed < 0:
        return high - low
    return max(high - committed, 0)


def consumer_lag(group, topic):
    """Total lag and lag per partition. Only reads offsets, never joins the group."""
    consumer = Consumer({**kafka_config.connection(), "group.id": group,
                         "enable.auto.commit": False})
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        lags = {}
        for tp in consumer.committed([TopicPartition(topic, p) for p in partitions],
                                     timeout=10):
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            lags[tp.partition] = partition_lag(tp.offset, low, high)
    finally:
        consumer.close()
    return sum(lags.values()), lags


def last_state(conn, kind, subject):
    with conn.cursor() as cur:
        cur.execute(
            """SELECT details->>'state' AS state FROM alerts
               WHERE kind = %s AND subject = %s
               ORDER BY alert_id DESC LIMIT 1""",
            (kind, subject),
        )
        row = cur.fetchone()
    conn.rollback()
    return row["state"] if row else None


def next_action(behind, state):
    if behind and state != "firing":
        return "fire"
    if not behind and state == "firing":
        return "resolve"
    return None


def report(conn, producer, kind, subject, value, limit, behind, message, details):
    action = next_action(behind, last_state(conn, kind, subject))
    alerts.log("checked", kind=kind, subject=subject, value=value, limit=limit,
               behind=behind, action=action)
    if action == "fire":
        alerts.raise_alert(conn, producer, kind, subject, message, value=value,
                           threshold=limit, details={"state": "firing", **details})
    elif action == "resolve":
        alerts.raise_alert(conn, producer, kind, subject,
                           f"{subject} is back under its limit", value=value,
                           threshold=limit, details={"state": "resolved", **details})


def check_lag(conn, producer):
    for group, topic in CONSUMER_GROUPS.items():
        lag, per_partition = consumer_lag(group, topic)
        report(conn, producer, "consumer_lag", group, lag, LAG_LIMIT,
               behind=lag > LAG_LIMIT,
               message=f"{group} is {lag} events behind on {topic} (limit {LAG_LIMIT})",
               details={"topic": topic, "per_partition": per_partition})


def check_freshness(conn, producer, now):
    for table, query in FRESHNESS_TABLES.items():
        with conn.cursor() as cur:
            cur.execute(query)
            newest = next(iter(cur.fetchone().values()))
        conn.rollback()

        if newest is None:  # an empty table is as stale as it gets
            age, behind, shown = None, True, "no rows"
        else:
            age = round((now - newest).total_seconds() / 3600, 2)
            behind, shown = age > FRESHNESS_LIMIT_HOURS, f"{age:.1f} hours old"
        report(conn, producer, "freshness", table, age, FRESHNESS_LIMIT_HOURS,
               behind=behind,
               message=f"newest hour in {table} is {shown} "
                       f"(limit {FRESHNESS_LIMIT_HOURS:g} hours)",
               details={"newest_hour": newest})


def main():
    conn = db.connect()
    producer = alerts.make_producer()
    ok = True
    # Run both checks even if one fails.
    for check in (lambda: check_lag(conn, producer),
                  lambda: check_freshness(conn, producer, datetime.now(timezone.utc))):
        try:
            check()
        except Exception as exc:
            ok = False
            conn.rollback()
            alerts.log("check failed", error=repr(exc))
    conn.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

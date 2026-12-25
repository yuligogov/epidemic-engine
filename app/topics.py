"""Topic names and settings for the team's pipeline, in one place.

Every program imports its topic names from here, so a rename is one edit.
Keep this file and the "Topics" section of docs/data-contract.md in agreement.

Environment:
    TEAM: Team name used in every topic name (default ``team02``).
"""

import os

TEAM = os.environ.get("TEAM", "team02")

# Written by the course event generator. Staff created it; it keeps every
# event for the whole term.
RAW_TOPIC = f"events.{TEAM}.raw"

# Valid events from the validate Task, read by the route-and-enrich Task.
VALID_TOPIC = f"events.{TEAM}.valid"

# Events that break the contract, with the reason and the original event.
QUARANTINE_TOPIC = f"events.{TEAM}.quarantine"

# The six event types in docs/data-contract.md, each routed to its own topic.
EVENT_TYPES = (
    "general_health_report",
    "clinic_visit",
    "emergency_incident",
    "vaccination",
    "symptom_report",
    "hospital_admission",
)
TYPE_TOPICS = {event_type: f"events.{TEAM}.{event_type}" for event_type in EVENT_TYPES}

PARTITIONS = 3

# retention.ms values. -1 keeps data with no time limit.
KEEP_FOREVER = "-1"
SEVEN_DAYS = str(7 * 24 * 60 * 60 * 1000)

# retention.bytes for every team topic: no size limit, so only retention.ms
# decides when data is deleted.
NO_SIZE_LIMIT = "-1"

# Phase 3: one decision per region and hour from the inference service.
DECISIONS_TOPIC = f"events.{TEAM}.decisions"

# Phase 4: every alert the Engine raises (model accuracy, rollback, consumer
# lag, freshness, data quality), keyed by kind. Each alert is also a row in
# the PostgreSQL alerts table.
ALERTS_TOPIC = f"events.{TEAM}.alerts"

# Every topic the team creates, with its retention.ms. Later phases read the
# routed and quarantine topics, so they keep everything. The valid topic only
# carries events between the two Tasks, so a week is plenty.
CREATED_TOPICS = {
    VALID_TOPIC: SEVEN_DAYS,
    QUARANTINE_TOPIC: KEEP_FOREVER,
    DECISIONS_TOPIC: KEEP_FOREVER,
    ALERTS_TOPIC: KEEP_FOREVER,
    **{topic: KEEP_FOREVER for topic in TYPE_TOPICS.values()},
}

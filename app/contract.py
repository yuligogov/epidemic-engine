"""The event contract in code: validation, identity, enrichment, and quarantine.

Keep this file and docs/data-contract.md in agreement. The event fields and validation
rules are ported from the team's A03 contract.

Public functions:
    validate(event): The list of ways an event breaks the contract.
    identity(event): The string that identifies one valid event.
    enrich(event, pipeline_run): Add the Phase 1 enrichment fields.
    quarantine_record(...): Keep an invalid original with its reasons/source.

The required fields of each event type are in ``_EVENT_FIELDS``, and the
fields that identify an event in ``_IDENTITY_FIELDS``. Unknown extra fields
are accepted (the compatibility rule in docs/data-contract.md).

Change request CR-2026-12: every ``1.x`` schema version is accepted (a minor
version only adds optional fields), and symptom reports may carry the
optional ``symptom_report_id`` (schema 1.1), which then identifies them.
"""

import json
import math
import re
from datetime import datetime, timezone


_COMMON_FIELDS = {
    "event_type": "string",
    "timestamp": "string",
    "schema_version": "string",
    "source": "string",
}

_EVENT_FIELDS = {
    "general_health_report": {
        **_COMMON_FIELDS,
        "report_id": "string",
        "patient_id": "string",
        "age": "integer",
        "region": "string",
        "bounce_index": "number",
        "wobble_pressure_high": "integer",
        "wobble_pressure_low": "integer",
        "hops_per_minute": "integer",
        "glitter_level": "integer",
        "kazoo_habit": "string",
        "sprinkle_sensitivity": "string",
        "overall_health_score": "integer",
        "last_checkup_days_ago": "integer",
    },
    "clinic_visit": {
        **_COMMON_FIELDS,
        "visit_id": "string",
        "patient_id": "string",
        "age": "integer",
        "clinic_id": "string",
        "region": "string",
        "visit_type": "string",
        "primary_complaint": "string",
        "toastiness_level": "number",
        "diagnosis_code": "string",
        "prescribed_medication": "boolean",
        "follow_up_required": "boolean",
        "available_beds": "integer",
    },
    "emergency_incident": {
        **_COMMON_FIELDS,
        "incident_id": "string",
        "patient_id": "string",
        "age": "integer",
        "region": "string",
        "incident_type": "string",
        "severity": "string",
        "response_time_minutes": "number",
        "triage_level": "integer",
        "transported_to_hospital": "boolean",
        "hospital_id": "nullable_string",
        "outcome": "string",
    },
    "vaccination": {
        **_COMMON_FIELDS,
        "vaccination_id": "string",
        "patient_id": "string",
        "age": "integer",
        "region": "string",
        "vaccine_type": "string",
        "dose_number": "integer",
        "administered_at": "string",
        "healthcare_provider_id": "string",
        "lot_number": "string",
        "adverse_reaction": "boolean",
        "adverse_reaction_type": "nullable_string",
    },
    "symptom_report": {
        **_COMMON_FIELDS,
        "patient_id": "string",
        "age": "integer",
        "region": "string",
        "symptoms": "string_array",
        "duration_days": "integer",
        "severity": "nullable_string",
        "suspected_pathogen": "string",
        "available_beds": "integer",
        "reported_via": "string",
    },
    "hospital_admission": {
        **_COMMON_FIELDS,
        "admission_id": "string",
        "patient_id": "string",
        "age": "integer",
        "region": "string",
        "hospital_id": "string",
        "admission_reason": "string",
        "suspected_pathogen": "string",
        "severity": "string",
        "expected_los_days": "integer",
        "fizz_level": "number",
        "toastiness_level": "number",
        "available_beds": "integer",
    },
}

# Optional fields: may be absent; when present they must have this type.
_OPTIONAL_FIELDS = {
    "symptom_report": {"symptom_report_id": "string"},  # schema 1.1 (CR-2026-12)
}

# Accepted schema versions: major version 1, any minor version.
_SCHEMA_VERSION = re.compile(r"1\.[0-9]+")

_IDENTITY_FIELDS = {
    "general_health_report": ("report_id",),
    "clinic_visit": ("visit_id",),
    "emergency_incident": ("incident_id",),
    "vaccination": ("vaccination_id",),
    "symptom_report": ("patient_id", "timestamp"),
    "hospital_admission": ("admission_id",),
}


def _matches_type(value, field_type):
    """Check one field value against a contract type name.

    Args:
        value: The field's value from the parsed event.
        field_type: One of ``"string"``, ``"nullable_string"``,
            ``"integer"``, ``"number"``, ``"boolean"`` or ``"string_array"``.
            Strings must be non-empty, and booleans do not count as numbers.

    Returns:
        True if the value has that type, otherwise False.

    Raises:
        ValueError: If ``field_type`` is not a known type name.
    """
    if field_type == "string":
        return isinstance(value, str) and bool(value.strip())
    if field_type == "nullable_string":
        return value is None or (isinstance(value, str) and bool(value.strip()))
    if field_type == "integer":
        return type(value) is int
    if field_type == "number":
        return type(value) is int or (
            type(value) is float and math.isfinite(value)
        )
    if field_type == "boolean":
        return type(value) is bool
    if field_type == "string_array":
        return (
            type(value) is list
            and bool(value)
            and all(isinstance(item, str) and bool(item.strip()) for item in value)
        )
    raise ValueError(f"Unknown contract field type: {field_type}")


def validate(event):
    """Check one event against the contract.

    Checks the event type, every required field and its type, and the value
    rules: ``schema_version`` is ``"1.x"``, ``timestamp`` is ISO 8601 with a
    UTC offset, ``age`` is 0 to 120, ``overall_health_score`` is 0 to 10.

    Args:
        event: The parsed JSON value of one raw message.

    Returns:
        A list of problem strings. An empty list means the event is valid.
        An unsupported event type returns that single problem, since its
        fields cannot be checked.
    """
    if not isinstance(event, dict):
        return ["event must be a JSON object"]

    event_type = event.get("event_type")
    if not isinstance(event_type, str) or event_type not in _EVENT_FIELDS:
        return [f"unsupported event_type: {event_type!r}"]

    problems = []
    for field, field_type in _EVENT_FIELDS[event_type].items():
        if field not in event:
            problems.append(f"missing required field: {field}")
            continue
        value = event[field]
        if not _matches_type(value, field_type):
            problems.append(f"{field} must be {field_type.replace('_', ' ')}")
            continue
        if field == "schema_version" and not _SCHEMA_VERSION.fullmatch(value):
            problems.append("schema_version must be '1.x'")
        elif field == "timestamp":
            try:
                parsed_timestamp = datetime.fromisoformat(
                    value.replace("Z", "+00:00")
                )
            except ValueError:
                problems.append("timestamp must be an ISO 8601 datetime")
            else:
                if (
                    parsed_timestamp.tzinfo is None
                    or parsed_timestamp.utcoffset() is None
                ):
                    problems.append("timestamp must include a UTC offset")
        elif field == "age" and not 0 <= value <= 120:
            problems.append("age must be between 0 and 120")
        elif field == "overall_health_score" and not 0 <= value <= 10:
            problems.append("overall_health_score must be between 0 and 10")

    for field, field_type in _OPTIONAL_FIELDS.get(event_type, {}).items():
        if field in event and not _matches_type(event[field], field_type):
            problems.append(f"{field} must be {field_type.replace('_', ' ')} when present")

    return problems


def identity(event):
    """Return the string that identifies one event, for duplicate checks.

    Two events with the same identity are the same event. The identity is
    the event type plus its identity fields (see "Event Identity" in
    docs/data-contract.md), encoded as a compact JSON array so that IDs containing
    punctuation cannot run together.

    Args:
        event: A parsed event. Call ``validate`` first: only a valid event
            is guaranteed to have its identity fields.

    Returns:
        A string such as ``'["clinic_visit","V628866"]'``.

    Raises:
        ValueError: If the event type is unsupported or an identity field is
            missing or empty.
    """
    if not isinstance(event, dict):
        raise ValueError("event identity requires a JSON object")

    event_type = event.get("event_type")
    if not isinstance(event_type, str):
        raise ValueError(f"unsupported event_type: {event_type!r}")
    identity_fields = _IDENTITY_FIELDS.get(event_type)
    if identity_fields is None:
        raise ValueError(f"unsupported event_type: {event_type!r}")
    report_id = event.get("symptom_report_id")
    if event_type == "symptom_report" and isinstance(report_id, str) and report_id.strip():
        # Schema 1.1 symptom reports carry their own ID; a resent report repeats it.
        identity_fields = ("symptom_report_id",)

    values = [event_type]
    for field in identity_fields:
        value = event.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"event identity requires a non-empty {field}")
        values.append(value)
    return json.dumps(values, separators=(",", ":"), ensure_ascii=False)


def enrich(event, pipeline_run):
    """Return a valid event with the Phase 1 enrichment fields added.

    The three reserved fields are overwritten so an input record cannot
    supply a misleading pipeline run, processing timestamp, or event ID.
    """
    problems = validate(event)
    if problems:
        raise ValueError("cannot enrich invalid event: " + "; ".join(problems))
    if not isinstance(pipeline_run, str) or not pipeline_run.strip():
        raise ValueError("pipeline_run must be a non-empty string")

    enriched = dict(event)
    enriched.update(
        {
            "event_id": identity(event),
            "pipeline_run": pipeline_run,
            "processed_at": (
                datetime.now(timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            ),
        }
    )
    return enriched


def quarantine_record(original_event, reasons, source_topic, partition, offset):
    """Build the documented quarantine envelope for one invalid raw record.

    ``original_event`` is the parsed JSON value when parsing succeeded, or
    the original text when the raw value was not valid JSON.
    """
    if not isinstance(reasons, list) or not reasons or any(
        not isinstance(reason, str) or not reason.strip() for reason in reasons
    ):
        raise ValueError("reasons must be a non-empty list of strings")
    if not isinstance(source_topic, str) or not source_topic.strip():
        raise ValueError("source_topic must be a non-empty string")
    if type(partition) is not int or partition < 0:
        raise ValueError("partition must be a non-negative integer")
    if type(offset) is not int or offset < 0:
        raise ValueError("offset must be a non-negative integer")

    return {
        "reasons": list(reasons),
        "original_event": original_event,
        "source": {
            "topic": source_topic,
            "partition": partition,
            "offset": offset,
        },
        "quarantined_at": (
            datetime.now(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        ),
    }

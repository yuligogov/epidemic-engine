# Event Contract

This contract describes the raw events and the records produced by the Phase 1
pipeline. Field names are case-sensitive. Unless noted otherwise, fields in
the event-type table are required. Strings must be non-empty, numbers finite,
and JSON booleans are not integers.

## Event Types and Fields

Every raw event is a JSON object with these common fields:

| Field | Type and rule |
| --- | --- |
| `event_type` | String; one of the six event types below. |
| `timestamp` | ISO 8601 datetime string with a UTC offset. |
| `schema_version` | String; any `"1.x"`, such as `"1.0"` or `"1.1"`. |
| `source` | Non-empty string identifying the event source. |

`integer` means a JSON integer, not a boolean. `number` means a finite JSON
integer or decimal. `string[]` means a non-empty array of non-empty strings.
All `age` values are integers from 0 through 120, inclusive.

| `event_type` | Additional required fields |
| --- | --- |
| `general_health_report` | `report_id` string; `patient_id` string; `age` integer; `region` string; `bounce_index` number; `wobble_pressure_high` integer; `wobble_pressure_low` integer; `hops_per_minute` integer; `glitter_level` integer; `kazoo_habit` string; `sprinkle_sensitivity` string; `overall_health_score` integer from 0 through 10; `last_checkup_days_ago` integer. |
| `clinic_visit` | `visit_id` string; `patient_id` string; `age` integer; `clinic_id` string; `region` string; `visit_type` string; `primary_complaint` string; `toastiness_level` number; `diagnosis_code` string; `prescribed_medication` boolean; `follow_up_required` boolean; `available_beds` integer. |
| `emergency_incident` | `incident_id` string; `patient_id` string; `age` integer; `region` string; `incident_type` string; `severity` string; `response_time_minutes` number; `triage_level` integer; `transported_to_hospital` boolean; `hospital_id` nullable string; `outcome` string. |
| `vaccination` | `vaccination_id` string; `patient_id` string; `age` integer; `region` string; `vaccine_type` string; `dose_number` integer; `administered_at` string; `healthcare_provider_id` string; `lot_number` string; `adverse_reaction` boolean; `adverse_reaction_type` nullable string. |
| `symptom_report` | `patient_id` string; `age` integer; `region` string; `symptoms` string[]; `duration_days` integer; `severity` nullable string; `suspected_pathogen` string; `available_beds` integer; `reported_via` string. |
| `hospital_admission` | `admission_id` string; `patient_id` string; `age` integer; `region` string; `hospital_id` string; `admission_reason` string; `suspected_pathogen` string; `severity` string; `expected_los_days` integer; `fizz_level` number; `toastiness_level` number; `available_beds` integer. |

The validator rejects a non-object JSON value, an unsupported or missing
`event_type`, missing required fields, fields with the wrong type, a timestamp
without a UTC offset, a schema version other than `"1.x"`, an age outside
0–120, or an `overall_health_score` outside 0–10. Unknown additional fields
are accepted and preserved. These rules are implemented in
`app/contract.py`.

## Version and Compatibility

The pipeline accepts every schema version `"1.x"` (major version 1, any
minor version), such as `"1.0"` and `"1.1"`. A minor version only adds
optional fields, so a `1.x` event is validated by the same rules. A missing
version, a different major version (such as `"2.0"`), or any other value is
invalid. (Phase 1 accepted only `"1.0"`; change request CR-2026-12 widened
this.)

**Schema 1.1, `symptom_report_id`.** A `symptom_report` may carry an optional
`symptom_report_id`, a non-empty string such as `"SR100000"`, right after
`timestamp`. Reports that carry it have `schema_version` `"1.1"`; reports
without it, and every event on the history topic, stay `"1.0"`. When the ID
is present it identifies the report (see "Event Identity and Duplicates"),
because the feed repeats the same ID when it resends a report.

Adding an optional field is backward-compatible: for example, an
optional `care_team` string on a `general_health_report` is accepted,
preserved, and does not change event identity. Removing a required field or
changing its type or meaning is breaking; for example, making `patient_id`
nullable is not compatible with this contract and requires a newly supported
schema version.

The enrichment names `event_id`, `pipeline_run`, and `processed_at` are
reserved. The pipeline overwrites those values on routed events with its own
enrichment, rather than trusting values supplied on raw input.

## Enrichment Fields

The route-and-enrich Task adds these fields to every valid event before
publishing it to its event-type topic:

| Field | Type and meaning |
| --- | --- |
| `event_id` | String containing the canonical event identity defined below. It is stable across PipelineRuns and is suitable for downstream duplicate detection. |
| `pipeline_run` | Non-empty string containing the Tekton PipelineRun name that processed this event. |
| `processed_at` | ISO 8601 UTC timestamp with `Z`, recording when the route-and-enrich Task processed the event. |

The original event fields are otherwise preserved.

## Event Identity and Duplicates

Identity is scoped by event type and uses these source fields:

| Event type | Identity field(s) |
| --- | --- |
| `general_health_report` | `report_id` |
| `clinic_visit` | `visit_id` |
| `emergency_incident` | `incident_id` |
| `vaccination` | `vaccination_id` |
| `symptom_report` | `symptom_report_id` when present (schema 1.1); otherwise `patient_id` and `timestamp` together |
| `hospital_admission` | `admission_id` |

`event_id` is the event type and identity values encoded as a compact JSON
array. This avoids ambiguous identities when an ID contains punctuation.
Invalid events do not receive `event_id`, because their identity fields may be
missing or invalid.

Two valid events with the same `event_id` are duplicates. Phase 1 preserves
and routes every valid raw record, including duplicate occurrences; it does
not silently discard records or require a separate deduplication state store.
The same identity therefore produces the same `event_id`. Consumer-group
offsets prevent normal reruns from rereading committed raw offsets, but a
failed run may deliver an event again if it wrote the output before committing
its input offset. This is at-least-once processing, so downstream consumers
can use `event_id` to detect repeats.

## Topics

All topic names use team `team02`. Team-created topics have three partitions.
The raw topic is created and retained by course staff. Its broker metadata,
checked on the course cluster, is 1 partition, replication factor 1,
`retention.ms=-1`, `retention.bytes=-1` and `cleanup.policy=delete`. The
course generator sends every raw event with a null key. The valid and quarantine topics preserve the input Kafka key, which may
be null. Routed events use the UTF-8 encoded `patient_id` field as their key.
Valid events require a non-empty `patient_id`, so routed keys are never null.

`retention.ms = -1` means no time-based expiration. Every team-created topic
also has `retention.bytes = -1`, so no size limit deletes data either. The valid topic is an
intermediate handoff between Tasks and retains seven days of data.

| Topic | Partitions | Key | Retention | Contents |
| --- | ---: | --- | --- | --- |
| `events.team02.raw` | 1 (course-managed) | Null; the course generator sets no key | Course-managed; raw events are kept for the whole term | Original events written by the course event generator. |
| `events.team02.valid` | 3 | Preserved raw key, possibly null | 604800000 ms (7 days) | Validated original events waiting for route-and-enrich. |
| `events.team02.quarantine` | 3 | Preserved raw Kafka key, possibly null | `-1` (no time-based expiration) | Quarantine envelopes for invalid records. |
| `events.team02.general_health_report` | 3 | `patient_id` encoded as UTF-8 | `-1` (no time-based expiration) | Enriched `general_health_report` events. |
| `events.team02.clinic_visit` | 3 | `patient_id` encoded as UTF-8 | `-1` (no time-based expiration) | Enriched `clinic_visit` events. |
| `events.team02.emergency_incident` | 3 | `patient_id` encoded as UTF-8 | `-1` (no time-based expiration) | Enriched `emergency_incident` events. |
| `events.team02.vaccination` | 3 | `patient_id` encoded as UTF-8 | `-1` (no time-based expiration) | Enriched `vaccination` events. |
| `events.team02.symptom_report` | 3 | `patient_id` encoded as UTF-8 | `-1` (no time-based expiration) | Enriched `symptom_report` events. |
| `events.team02.hospital_admission` | 3 | `patient_id` encoded as UTF-8 | `-1` (no time-based expiration) | Enriched `hospital_admission` events. |

## Quarantine Records

The validate Task writes one JSON envelope to `events.team02.quarantine` for
each invalid raw record. It preserves the input Kafka key and uses this value
shape:

```json
{
  "reasons": ["age must be between 0 and 120"],
  "original_event": {"event_type": "general_health_report", "age": 150},
  "source": {
    "topic": "events.team02.raw",
    "partition": 0,
    "offset": 42
  },
  "quarantined_at": "2026-11-11T16:00:00.000Z"
}
```

`reasons` is a non-empty array of validation messages. `original_event` is the
parsed JSON value when parsing succeeds, or the original UTF-8 text when the
raw value is not valid JSON. `source` identifies the raw Kafka record, and
`quarantined_at` is the UTC time the pipeline created the envelope. The
`app/contract.py` helper `quarantine_record` builds this structure.

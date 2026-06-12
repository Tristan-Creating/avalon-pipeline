"""Pure functions shared by the producer and the consumer.

No Kafka or database imports here: everything in this module is unit-testable
without infrastructure (see /tests).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

EVENT_TYPE = "enrollment.created"
SCHEMA_VERSION = 1

#: field name -> (type, validator or None)
REQUIRED_FIELDS: dict[str, type] = {
    "event_id": str,
    "event_type": str,
    "schema_version": int,
    "occurred_at": str,
    "student_id": int,
    "course_id": int,
    "academic_year": int,
}


def make_enrollment_event(
    student_id: int,
    course_id: int,
    academic_year: int,
    occurred_at: Optional[datetime] = None,
    source: str = "intranet",
) -> dict[str, Any]:
    """Build a well-formed enrollment event."""
    ts = occurred_at or datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": EVENT_TYPE,
        "schema_version": SCHEMA_VERSION,
        "occurred_at": ts.isoformat(),
        "student_id": student_id,
        "course_id": course_id,
        "academic_year": academic_year,
        "source": source,
    }


def parse_event(raw: bytes) -> dict[str, Any]:
    """Decode a Kafka message value into a dict. Raises ValueError on garbage."""
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"not valid JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise ValueError("event must be a JSON object")
    return obj


def validate_event(event: dict[str, Any]) -> Optional[str]:
    """Return None if the event is valid, else a human-readable reason.

    Validation is structural and semantic; referential integrity against the
    database is enforced later by dbt tests (relationships), not per event.
    """
    for field, expected in REQUIRED_FIELDS.items():
        if field not in event:
            return f"missing field: {field}"
        value = event[field]
        # bool is an int subclass — reject explicitly
        if isinstance(value, bool) or not isinstance(value, expected):
            return f"bad type for {field}: expected {expected.__name__}, got {type(value).__name__}"

    if event["event_type"] != EVENT_TYPE:
        return f"unsupported event_type: {event['event_type']}"
    if event["schema_version"] != SCHEMA_VERSION:
        return f"unsupported schema_version: {event['schema_version']}"

    try:
        uuid.UUID(event["event_id"])
    except ValueError:
        return "event_id is not a valid UUID"

    try:
        occurred = datetime.fromisoformat(event["occurred_at"])
    except ValueError:
        return "occurred_at is not ISO-8601"
    if occurred.tzinfo is None:
        return "occurred_at must be timezone-aware"

    if event["student_id"] <= 0:
        return "student_id must be positive"
    if event["course_id"] <= 0:
        return "course_id must be positive"
    if not 2000 <= event["academic_year"] <= 2100:
        return "academic_year out of range"

    return None


def to_staging_row(event: dict[str, Any]) -> tuple:
    """Map a validated event to the staging.raw_enrollment_events row layout."""
    return (
        event["event_id"],
        event["event_type"],
        event["occurred_at"],
        event["student_id"],
        event["course_id"],
        event["academic_year"],
        event.get("source", "unknown"),
        json.dumps(event, separators=(",", ":"), sort_keys=True),
    )

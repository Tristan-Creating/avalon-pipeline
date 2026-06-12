"""Unit tests for the shared event functions — no infrastructure required."""

import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))

from pipeline_lib import (  # noqa: E402
    EVENT_TYPE,
    make_enrollment_event,
    parse_event,
    to_staging_row,
    validate_event,
)


def valid_event(**overrides):
    event = make_enrollment_event(student_id=42, course_id=7, academic_year=2025)
    event.update(overrides)
    return event


class TestMakeEvent:
    def test_well_formed(self):
        event = valid_event()
        assert validate_event(event) is None

    def test_event_id_is_uuid(self):
        uuid.UUID(valid_event()["event_id"])  # raises if not

    def test_occurred_at_is_tz_aware_iso(self):
        ts = datetime.fromisoformat(valid_event()["occurred_at"])
        assert ts.tzinfo is not None

    def test_explicit_timestamp_respected(self):
        ts = datetime(2025, 9, 1, 8, 30, tzinfo=timezone.utc)
        assert valid_event(occurred_at=ts.isoformat())["occurred_at"] == ts.isoformat()


class TestParseEvent:
    def test_roundtrip(self):
        event = valid_event()
        assert parse_event(json.dumps(event).encode()) == event

    @pytest.mark.parametrize("raw", [b"not json", b"\xff\xfe", b"[1,2,3]", b'"a string"'])
    def test_garbage_rejected(self, raw):
        with pytest.raises(ValueError):
            parse_event(raw)


class TestValidateEvent:
    @pytest.mark.parametrize("field", ["event_id", "student_id", "course_id", "academic_year", "occurred_at"])
    def test_missing_field(self, field):
        event = valid_event()
        del event[field]
        assert f"missing field: {field}" in validate_event(event)

    def test_wrong_type(self):
        assert "bad type for student_id" in validate_event(valid_event(student_id="42"))

    def test_bool_is_not_int(self):
        assert "bad type for student_id" in validate_event(valid_event(student_id=True))

    def test_bad_uuid(self):
        assert "UUID" in validate_event(valid_event(event_id="not-a-uuid"))

    def test_bad_timestamp(self):
        assert "ISO-8601" in validate_event(valid_event(occurred_at="yesterday"))

    def test_naive_timestamp_rejected(self):
        naive = datetime(2025, 9, 1, 8, 30).isoformat()
        assert "timezone-aware" in validate_event(valid_event(occurred_at=naive))

    def test_unknown_event_type(self):
        assert "event_type" in validate_event(valid_event(event_type="course.deleted"))

    def test_year_out_of_range(self):
        assert "academic_year" in validate_event(valid_event(academic_year=1789))

    @pytest.mark.parametrize("field", ["student_id", "course_id"])
    def test_non_positive_ids(self, field):
        assert "positive" in validate_event(valid_event(**{field: 0}))


class TestToStagingRow:
    def test_layout_matches_insert(self):
        event = valid_event()
        row = to_staging_row(event)
        assert len(row) == 8
        assert row[0] == event["event_id"]
        assert row[4] == event["course_id"]
        # payload column is canonical JSON of the full event
        assert json.loads(row[7]) == event

    def test_event_type_constant(self):
        assert valid_event()["event_type"] == EVENT_TYPE

import json
from streaming_analytics.validation import parse_and_validate

VALID = {"event_id":"e1", "event_type":"Purchase", "event_timestamp":"2026-01-01T12:00:00Z", "region":"north east", "amount":"12.50"}


def test_valid_event_is_normalized():
    valid, rejected = parse_and_validate(json.dumps(VALID))
    assert rejected is None
    assert valid["event_type"] == "purchase"
    assert valid["region"] == "NORTH_EAST"
    assert valid["amount"] == 12.5


def test_missing_required_field_is_rejected():
    event = dict(VALID); event.pop("region")
    valid, rejected = parse_and_validate(json.dumps(event))
    assert valid is None
    assert "missing_required_fields: region" == rejected["error_reason"]


def test_timezone_is_required():
    event = dict(VALID, event_timestamp="2026-01-01T12:00:00")
    assert "invalid_event_timestamp" in parse_and_validate(json.dumps(event))[1]["error_reason"]


def test_negative_amount_is_rejected():
    event = dict(VALID, amount=-1)
    assert "invalid_amount" in parse_and_validate(json.dumps(event))[1]["error_reason"]


def test_malformed_json_is_rejected():
    assert parse_and_validate("{")[0] is None

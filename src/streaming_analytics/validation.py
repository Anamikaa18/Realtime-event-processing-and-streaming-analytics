"""Parsing, validation, and normalization for incoming JSON events."""
from __future__ import annotations

import json
import logging
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

LOGGER = logging.getLogger(__name__)
REQUIRED_FIELDS = ("event_id", "event_type", "event_timestamp", "region", "amount")


def parse_and_validate(raw: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Return (valid_event, rejected_record); exactly one item is non-None."""
    try:
        event = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as exc:
        return None, {"raw_record": raw, "error_reason": f"invalid_json: {exc.msg if isinstance(exc, json.JSONDecodeError) else str(exc)}"}

    if not isinstance(event, dict):
        return None, {"raw_record": raw, "error_reason": "record_must_be_json_object"}

    missing = [field for field in REQUIRED_FIELDS if field not in event or event[field] is None]
    if missing:
        return None, {"raw_record": raw, "error_reason": f"missing_required_fields: {','.join(missing)}"}

    event_id = str(event["event_id"]).strip()
    event_type = str(event["event_type"]).strip().lower().replace(" ", "_").replace("-", "_")
    region = str(event["region"]).strip().upper().replace(" ", "_").replace("-", "_")
    if not event_id:
        return None, {"raw_record": raw, "error_reason": "event_id_must_not_be_empty"}
    if not event_type:
        return None, {"raw_record": raw, "error_reason": "event_type_must_not_be_empty"}
    if not region:
        return None, {"raw_record": raw, "error_reason": "region_must_not_be_empty"}

    try:
        timestamp_text = str(event["event_timestamp"])
        parsed_timestamp = datetime.fromisoformat(timestamp_text.replace("Z", "+00:00"))
        if parsed_timestamp.tzinfo is None or parsed_timestamp.utcoffset() is None:
            raise ValueError("timezone offset is required")
    except (ValueError, TypeError) as exc:
        return None, {"raw_record": raw, "error_reason": f"invalid_event_timestamp: {exc}"}

    try:
        amount = Decimal(str(event["amount"]))
        if not amount.is_finite() or amount < 0:
            raise ValueError("amount must be a finite non-negative number")
    except (InvalidOperation, ValueError, TypeError) as exc:
        return None, {"raw_record": raw, "error_reason": f"invalid_amount: {exc}"}

    normalized = {
        "event_id": event_id,
        "event_type": event_type,
        "event_timestamp": parsed_timestamp.isoformat(),
        "region": region,
        "amount": float(amount),
        "currency": str(event.get("currency", "USD")).upper(),
        "user_id": str(event["user_id"]) if event.get("user_id") is not None else None,
        "source": str(event.get("source", "synthetic")),
    }
    return normalized, None

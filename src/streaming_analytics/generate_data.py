"""Create a deterministic, realistic JSONL event sample for local testing."""
from __future__ import annotations
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path


def generate(path: str = "data/events.jsonl") -> int:
    base = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=1)
    rows = []
    specs = [
        ("purchase", "north", 120.50), ("purchase", "north", 49.99),
        ("refund", "south", 20.00), ("login", "west", 0),
        ("purchase", "south", 75.25), ("purchase", "east", 199.00),
        ("refund", "north", 15.00), ("login", "north", 0),
        ("purchase", "west", 310.10), ("refund", "east", 12.50),
        ("purchase", "north", 80.00), ("login", "south", 0),
    ]
    for index, (event_type, region, amount) in enumerate(specs):
        # Deliberately non-monotonic timestamps to demonstrate event-time semantics.
        minute = [0, 1, 4, 2, 5, 6, 3, 8, 9, 7, 11, 12][index]
        event = {
            "event_id": f"evt-{index + 1:03d}", "event_type": event_type,
            "event_timestamp": (base + timedelta(minutes=minute, seconds=index * 3)).isoformat().replace("+00:00", "Z"),
            "region": region, "amount": amount, "currency": "USD",
            "user_id": f"user-{(index % 5) + 1:03d}", "source": "web-checkout",
        }
        rows.append(event)
    rows.append(dict(rows[0]))  # duplicate event ID
    rows.append({"event_id": "bad-001", "event_type": "purchase", "event_timestamp": "2026-01-15T10:00:00", "region": "north", "amount": 10})  # no timezone
    rows.append({"event_id": "bad-002", "event_type": "purchase", "event_timestamp": "2026-01-15T10:00:00Z", "region": "north", "amount": "NaN"})
    rows.append("{not valid json")
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as handle:
        for row in rows:
            # The final string is deliberately a raw malformed JSON line.
            handle.write((row if isinstance(row, str) else json.dumps(row)) + "\n")
    return len(rows)


if __name__ == "__main__":
    print(f"Wrote {generate()} records to data/events.jsonl")

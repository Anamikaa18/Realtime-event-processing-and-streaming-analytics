import json
from pathlib import Path

from streaming_analytics.generate_data import generate
from streaming_analytics.pipeline import run


def read_jsonl(path: Path):
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    ]


def test_local_pipeline_routes_deduplicates_and_aggregates(tmp_path):
    source = tmp_path / "events.jsonl"
    generate(str(source))

    output = tmp_path / "out"
    run(str(source), str(output))

    print("OUTPUT DIRECTORY EXISTS:", output.exists())
    print("OUTPUT FILES:", sorted(p.name for p in output.glob("*")))

    valid = read_jsonl(output / "valid_events.jsonl")
    rejected = read_jsonl(output / "dead_letter.jsonl")
    aggregates = read_jsonl(output / "windowed_analytics.jsonl")

    assert len(valid) == 12
    assert len({row["event_id"] for row in valid}) == len(valid)

    assert len(rejected) == 3
    assert any("invalid_event_timestamp" in row["error_reason"] for row in rejected)
    assert any("invalid_amount" in row["error_reason"] for row in rejected)
    assert any("invalid_json" in row["error_reason"] for row in rejected)

    assert aggregates
    assert sum(row["event_count"] for row in aggregates) == 12
    assert all(row["event_count"] > 0 for row in aggregates)

    print("AGGREGATE TIMESTAMPS:", [
        (row["window_start"], row["window_end"])
        for row in aggregates
    ])

    assert all(
        row["window_start"].endswith("Z")
        and row["window_end"].endswith("Z")
        for row in aggregates
    )

    assert all(
        row["window_start"] != row["window_end"]
        for row in aggregates
    )


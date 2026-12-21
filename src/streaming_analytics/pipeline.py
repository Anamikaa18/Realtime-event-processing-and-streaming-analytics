"""Local DirectRunner pipeline; Pub/Sub/Dataflow deployment is documented separately."""
from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime
from pathlib import Path

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.window import FixedWindows
from apache_beam.runners.direct.direct_runner import BundleBasedDirectRunner

from .transforms import AggregateEvents, FormatWindowedAggregate, KeepFirstPerEventId, ParseValidate, event_to_keyed, to_json_line

LOGGER = logging.getLogger(__name__)


def event_timestamp_seconds(event: dict) -> float:
    """Convert the validated ISO-8601 event timestamp to Beam epoch seconds."""
    return datetime.fromisoformat(event["event_timestamp"].replace("Z", "+00:00")).timestamp()


def run(input_path: str, output_dir: str, allowed_lateness: int = 600) -> None:
    """Run the reproducible bounded local demo and write three JSONL outputs."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    options = PipelineOptions(flags=[], save_main_session=True)
    with beam.Pipeline(
    runner=BundleBasedDirectRunner(),
    options=options ) as pipeline:
        parsed = (
            pipeline
            | "ReadJSONL" >> beam.io.ReadFromText(input_path)
            | "ParseAndValidate" >> beam.ParDo(ParseValidate()).with_outputs(ParseValidate.VALID, ParseValidate.REJECTED)
        )
        valid = parsed.valid
        rejected = parsed.rejected

       
        # Assign event timestamps before applying event-time windows.
        timestamped = valid | "AssignEventTimestamps" >> beam.Map(
            lambda event: beam.window.TimestampedValue(
                event,
                event_timestamp_seconds(event),
            )
        )

        # Apply five-minute event-time windows before deduplication.
        windowed = timestamped | "FiveMinuteEventTimeWindows" >> beam.WindowInto(
            FixedWindows(300), allowed_lateness=allowed_lateness
        )

        # Deduplicate events within each event-time window.
        deduplicated = (
            windowed
            | "KeyByEventId" >> beam.Map(lambda event: (event["event_id"], event))
            | "GroupDuplicateIds" >> beam.GroupByKey()
            | "KeepFirstEvent" >> beam.ParDo(KeepFirstPerEventId())
        )

        # Aggregate the deduplicated events.
        
        # Aggregate the deduplicated events.
        aggregates = (
            deduplicated
            | "KeyByTypeAndRegion" >> beam.Map(event_to_keyed)
            | "CombineWithinWindow" >> beam.CombinePerKey(AggregateEvents())
            | "BuildWindowAggregate" >> beam.ParDo(FormatWindowedAggregate())
        )

        # Write all three outputs.
        _ = (
            deduplicated
            | "WriteValidEvents" >> beam.Map(to_json_line)
            | "ValidJSONL" >> beam.io.WriteToText(
                str(out / "valid_events.jsonl"),
                shard_name_template=""
            )
        )

        _ = (
            rejected
            | "WriteRejectedEvents" >> beam.Map(to_json_line)
            | "RejectedJSONL" >> beam.io.WriteToText(
                str(out / "dead_letter.jsonl"),
                shard_name_template=""
            )
        )

        _ = (
            aggregates
            | "WriteAggregates" >> beam.Map(to_json_line)
            | "AggregateJSONL" >> beam.io.WriteToText(
                str(out / "windowed_analytics.jsonl"),
                shard_name_template=""
            )
        )

        """Local DirectRunner pipeline; Pub/Sub/Dataflow deployment is documented separately."""
from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime
from pathlib import Path

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.window import FixedWindows
from apache_beam.runners.direct.direct_runner import BundleBasedDirectRunner

from .transforms import AggregateEvents, FormatWindowedAggregate, KeepFirstPerEventId, ParseValidate, event_to_keyed, to_json_line

LOGGER = logging.getLogger(__name__)


def event_timestamp_seconds(event: dict) -> float:
    """Convert the validated ISO-8601 event timestamp to Beam epoch seconds."""
    return datetime.fromisoformat(event["event_timestamp"].replace("Z", "+00:00")).timestamp()


def run(input_path: str, output_dir: str, allowed_lateness: int = 600) -> None:
    """Run the reproducible bounded local demo and write three JSONL outputs."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    options = PipelineOptions(flags=[], save_main_session=True)
    with beam.Pipeline(
    runner=BundleBasedDirectRunner(),
    options=options ) as pipeline:
        parsed = (
            pipeline
            | "ReadJSONL" >> beam.io.ReadFromText(input_path)
            | "ParseAndValidate" >> beam.ParDo(ParseValidate()).with_outputs(ParseValidate.VALID, ParseValidate.REJECTED)
        )
        valid = parsed.valid
        rejected = parsed.rejected

       
        # Assign event timestamps before applying event-time windows.
        timestamped = valid | "AssignEventTimestamps" >> beam.Map(
            lambda event: beam.window.TimestampedValue(
                event,
                event_timestamp_seconds(event),
            )
        )

        # Apply five-minute event-time windows before deduplication.
        windowed = timestamped | "FiveMinuteEventTimeWindows" >> beam.WindowInto(
            FixedWindows(300), allowed_lateness=allowed_lateness
        )

        # Deduplicate events within each event-time window.
        deduplicated = (
            windowed
            | "KeyByEventId" >> beam.Map(lambda event: (event["event_id"], event))
            | "GroupDuplicateIds" >> beam.GroupByKey()
            | "KeepFirstEvent" >> beam.ParDo(KeepFirstPerEventId())
        )

        # Aggregate the deduplicated events.
        aggregates = (
            deduplicated
            | "KeyByTypeAndRegion" >> beam.Map(event_to_keyed)
            | "CombineWithinWindow" >> beam.CombinePerKey(AggregateEvents())
            | "BuildWindowAggregate" >> beam.ParDo(FormatWindowedAggregate())
        )
        _ = (
            deduplicated
            | "WriteValidEvents" >> beam.Map(to_json_line)
            | "ValidJSONL" >> beam.io.WriteToText(
                str(out / "valid_events.jsonl"),
                shard_name_template=""
            )
        )

        _ = (
            rejected
            | "WriteRejectedEvents" >> beam.Map(to_json_line)
            | "RejectedJSONL" >> beam.io.WriteToText(
                str(out / "dead_letter.jsonl"),
                shard_name_template=""
            )
        )

        _ = (
            aggregates
            | "WriteAggregates" >> beam.Map(to_json_line)
            | "AggregateJSONL" >> beam.io.WriteToText(
                str(out / "windowed_analytics.jsonl"),
                shard_name_template=""
            )
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=os.getenv("INPUT_PATH", "data/events.jsonl"), help="Input JSONL file")
    parser.add_argument("--output-dir", default=os.getenv("OUTPUT_DIR", "outputs"), help="Directory for JSONL outputs")
    parser.add_argument("--allowed-lateness-seconds", type=int, default=int(os.getenv("ALLOWED_LATENESS_SECONDS", "600")))
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    run(args.input, args.output_dir, args.allowed_lateness_seconds)
    LOGGER.info("Local pipeline completed. Outputs: %s", Path(args.output_dir).resolve())


if __name__ == "__main__":
    main()



def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=os.getenv("INPUT_PATH", "data/events.jsonl"), help="Input JSONL file")
    parser.add_argument("--output-dir", default=os.getenv("OUTPUT_DIR", "outputs"), help="Directory for JSONL outputs")
    parser.add_argument("--allowed-lateness-seconds", type=int, default=int(os.getenv("ALLOWED_LATENESS_SECONDS", "600")))
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    run(args.input, args.output_dir, args.allowed_lateness_seconds)
    LOGGER.info("Local pipeline completed. Outputs: %s", Path(args.output_dir).resolve())


if __name__ == "__main__":
    main()

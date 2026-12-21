"""Apache Beam transforms shared by the local bounded pipeline."""
from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

import apache_beam as beam
from apache_beam import pvalue

from .validation import parse_and_validate

LOGGER = logging.getLogger(__name__)


class ParseValidate(beam.DoFn):
    VALID = "valid"
    REJECTED = "rejected"

    def process(self, raw: str):
        valid, rejected = parse_and_validate(raw)
        if valid is not None:
            yield pvalue.TaggedOutput(self.VALID, valid)
        else:
            LOGGER.warning("Rejected event: %s", rejected["error_reason"])
            yield pvalue.TaggedOutput(self.REJECTED, rejected)


class KeepFirstPerEventId(beam.DoFn):
    """Bounded-demo deduplication: retain one record per event ID.

    GroupByKey does not promise a business-defined winner for conflicting payloads.
    """
    def process(self, item: tuple[str, Iterable[dict[str, Any]]]):
        event_id, records = item
        iterator = iter(records)
        first = next(iterator, None)
        if first is not None:
            yield first


def to_json_line(record: dict[str, Any]) -> str:
    return json.dumps(record, sort_keys=True, separators=(",", ":"))


def event_to_keyed(event: dict[str, Any]) -> tuple[tuple[str, str, str], dict[str, Any]]:
    return (event["event_type"], event["region"], event.get("currency", "USD")), event


class AggregateEvents(beam.CombineFn):
    """Incremental aggregation avoids materializing every event in a window/key."""
    def create_accumulator(self):
        return 0, Decimal("0")

    def add_input(self, accumulator, event):
        count, total = accumulator
        return count + 1, total + Decimal(str(event["amount"]))

    def merge_accumulators(self, accumulators):
        count, total = 0, Decimal("0")
        for partial_count, partial_total in accumulators:
            count += partial_count
            total += partial_total
        return count, total

    def extract_output(self, accumulator):
        count, total = accumulator
        return {"event_count": count, "transaction_amount": float(total.quantize(Decimal("0.01")))}



class FormatWindowedAggregate(beam.DoFn):
    def process(self, item, window=beam.DoFn.WindowParam):
        (event_type, region, currency), metrics = item

        yield {
            "window_start": window.start.to_utc_datetime().strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "window_end": window.end.to_utc_datetime().strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            "event_type": event_type,
            "region": region,
            "event_count": metrics["event_count"],
            "transaction_amount": metrics["transaction_amount"],
            "currency": currency,
        }


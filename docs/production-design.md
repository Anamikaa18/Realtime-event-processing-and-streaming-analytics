# Production design notes

## Before connecting an unbounded Pub/Sub source

The local bounded demonstration uses a global `GroupByKey` to identify duplicate event IDs. Do not copy that transform unchanged into an unbounded pipeline. A production implementation needs a keyed stateful deduplicator with a documented retention horizon and expiry timer, or a durable idempotency service. State must be scoped and expired; the business must define duplicate behavior after expiry and how conflicting payloads are resolved.

## Streaming window policy

The local pipeline uses five-minute fixed event-time windows and 600 seconds of allowed lateness. Production must choose early/on-time/late triggers, accumulation mode, allowed lateness, and behavior for data beyond allowed lateness. Late-pane updates can create multiple aggregate revisions; sinks must upsert by a stable aggregate key such as `(window_start, window_end, event_type, region)` rather than blindly append if consumers expect one current row.

## Delivery and sink semantics

Pub/Sub and Dataflow retries can cause reprocessing. Treat event-level writes and aggregate updates as potentially repeated. Stage data and use BigQuery `MERGE` keyed by `event_id` for canonical events and by the aggregate key for window summaries. Define retention, replay, schema evolution, and backfill policies.

## Observability

Capture input count, accepted count, rejected count by reason, duplicate count, late-event count, watermark lag, system lag, processing latency, worker failures, and sink retry/error count. Alert on changes in rejection/duplicate/late rates, not only absolute counts.

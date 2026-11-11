# Real-Time Event Processing & Streaming Analytics Engine

A portfolio-grade reference implementation of an event-driven analytics pipeline built with Python and Apache Beam. The repository focuses on event validation, duplicate handling, event-time windows, late-data semantics, dead-letter routing, and BigQuery-ready outputs.

> **Implementation status:** the Python pipeline and test suite are implemented for a bounded local demonstration using Beam's DirectRunner. This workspace could not download Apache Beam because package-index network access is unavailable, so Beam execution and the full integration test are **not verified in this environment**. The pure-Python validation tests and static checks are run separately and reported without implying that a Beam pipeline ran. No GCP resources have been deployed.

## Business problem

An online marketplace receives purchase, refund, and login events from distributed services. Events can be malformed, duplicated, arrive out of order, or arrive well after the action occurred. A batch-only workflow can obscure the time at which activity actually happened and delays operational visibility.

This project models a streaming architecture that validates incoming events, isolates bad records, canonicalizes duplicates in the local bounded demo, computes five-minute event-time aggregates, and produces separate event, dead-letter, and analytics datasets suitable for BigQuery ingestion.

## Architecture

```mermaid
flowchart LR
    A[Event Producers] -->|JSON events| B[Google Cloud Pub/Sub]
    B --> C[Apache Beam on Dataflow]
    C --> D[Parse and Validate]
    D -->|Invalid| DLQ[Dead-letter output]
    D -->|Valid| E[Deduplicate by event_id]
    E --> F[Event-time timestamps]
    F --> G[5-minute fixed windows]
    G --> H[Late-data handling / allowed lateness]
    H --> I[Aggregate by event_type and region]
    E --> J[Valid event sink]
    I --> K[Windowed analytics sink]
    DLQ --> L[(BigQuery dead_letter_events)]
    J --> M[(BigQuery valid_events)]
    K --> N[(BigQuery windowed_analytics)]
    M --> O[Analytics SQL / dashboards]
    N --> O
```

The editable Mermaid source is in [`architecture.mmd`](architecture.mmd).

## Technology choices

| Component | Role | Implemented here? |
|---|---|---|
| Python | Event parsing, validation, orchestration | Yes |
| Apache Beam | Portable transforms and event-time windows | Yes, local bounded pipeline code |
| DirectRunner | Local pipeline execution | Configured; execution unverified here |
| Pub/Sub | Managed event ingestion | Architecture/deployment target; not connected |
| Dataflow | Managed Beam runner | Deployment target; not deployed |
| BigQuery | Analytical storage | Schemas and SQL supplied; not deployed |
| pytest | Unit and integration tests | Tests supplied; validation tests executable here |

## Data flow and processing logic

1. Read newline-delimited JSON event records from `data/events.jsonl`.
2. Parse JSON and validate required fields (`event_id`, `event_type`, `event_timestamp`, `region`, `amount`).
3. Require an ISO-8601 timestamp with an explicit timezone offset. Normalize event types to lowercase snake-like tokens, regions to uppercase underscore-separated tokens, and currency to uppercase.
4. Reject negative, non-finite, or non-numeric amounts. Invalid JSON and malformed objects are routed to `dead_letter.jsonl` with an `error_reason` and the raw record.
5. Deduplicate by `event_id` in the bounded demo. The first record yielded for an ID is retained; the ordering of values within a distributed `GroupByKey` is not a production-grade conflict-resolution contract. If duplicate payloads conflict, production should define a deterministic winner (for example, producer sequence/version or trusted ingestion timestamp).
6. Assign Beam event timestamps from `event_timestamp`, then apply five-minute fixed event-time windows with 600 seconds of allowed lateness by default.
7. Combine incrementally by `(event_type, region, currency)` inside each window and calculate event count and transaction amount. Keeping currency in the key prevents unlike currencies from being summed together.
8. Write canonical valid events, rejected events, and windowed aggregates as independent JSONL files.

## Deduplication: bounded demo versus production

The local pipeline uses `GroupByKey` over the bounded input and keeps one record per event ID. This is intentionally easy to inspect and test, but it is **not an appropriate unbounded-stream deduplication strategy**: an unbounded global grouping can retain state indefinitely and may not emit useful results without windowing and triggers.

For a production Pub/Sub stream, use a keyed stateful Beam `DoFn` (or a managed deduplication store) with a defined retention horizon and expiry timer, or use a producer-generated idempotency key plus a downstream idempotent sink. State retention must exceed the expected replay/duplicate horizon but be bounded to control state cost. Document what happens when a duplicate arrives after expiry. BigQuery writes should be idempotent/upsertable (for example, stage then `MERGE` on `event_id`) if at-least-once delivery is possible. Pub/Sub acknowledgement and Beam runner retries do not, by themselves, provide end-to-end exactly-once business semantics.

## Event time, windows, watermarks, and late data

- **Event time** is when the business event occurred, taken from the timezone-aware source timestamp.
- **Processing time** is when the pipeline processes the record. It can differ due to network delays, retries, and backfills.
- **Fixed windows** divide the event-time timeline into non-overlapping 300-second intervals. Events at 10:04:59 and 10:05:00 belong to different windows.
- A **watermark** is Beam's estimate that data earlier than a point in event time is unlikely to arrive. It is an estimate, not proof that no earlier event will ever arrive.
- **Allowed lateness** (600 seconds by default) allows late elements to update a window after the watermark passes its end. The runner's trigger/accumulation configuration controls when panes are emitted. This bounded sample uses the default trigger and is intended to demonstrate timestamp assignment and window grouping, not to certify a production late-pane policy.
- Data arriving beyond allowed lateness is dropped from that window unless a separate late-data route is designed. Production should explicitly choose a trigger, accumulation mode, allowed-lateness horizon, and late-data sink, then test them against the target runner.

## Repository layout

```text
realtime-event-processing-streaming-analytics/
├── README.md
├── requirements.txt
├── .gitignore
├── architecture.mmd
├── data/events.jsonl
├── src/streaming_analytics/
│   ├── __init__.py
│   ├── validation.py
│   ├── transforms.py
│   ├── pipeline.py
│   └── generate_data.py
├── tests/
│   ├── test_validation.py
│   └── test_pipeline.py
├── sql/
│   ├── 01_create_tables.sql
│   └── 02_analytics.sql
├── config/example.env
├── docs/production-design.md
└── .github/workflows/ci.yml
```

## Setup and local execution (Windows PowerShell)

Use Python 3.11 for the reproducible CI environment (the current Beam SDK also supports Python 3.13). Apache Beam 2.77.0 is pinned; the GCP extras are intentionally omitted because this local implementation does not yet instantiate Pub/Sub or BigQuery connectors. Add the matching `apache-beam[gcp]` extra when implementing those sinks/sources.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
$env:PYTHONPATH = "src"
```

Generate the deterministic sample (optional; the checked-in sample is already present):

```powershell
python -m streaming_analytics.generate_data
```

Run the local pipeline:

```powershell
python -m streaming_analytics.pipeline --input data/events.jsonl --output-dir outputs
```

Expected output files:

- `outputs/valid_events.jsonl` — valid, deduplicated canonical events.
- `outputs/dead_letter.jsonl` — invalid input records and rejection reasons.
- `outputs/windowed_analytics.jsonl` — five-minute aggregates by event type and region.

The sample includes 16 input records: 12 unique valid events, one duplicate valid event, and three invalid records. Thus, the expected local output is 12 canonical valid records and 3 dead-letter records. Aggregate values depend on the sample's event-time windows and can be inspected in the output file.

## Tests

```powershell
$env:PYTHONPATH = "src"
python -m pytest -q
```

`test_validation.py` covers normalization, missing fields, timezone enforcement, numeric validation, and malformed JSON. `test_pipeline.py` is an integration test: it runs the DirectRunner pipeline and checks output routing, duplicate removal, and window metadata. The integration test requires Apache Beam to be installed and is not considered passed unless the DirectRunner execution succeeds. See [`docs/verification.md`](docs/verification.md) for the actual execution record from the build environment.

## BigQuery integration

The SQL in `sql/01_create_tables.sql` creates three target tables (replace `PROJECT_ID` with your GCP project ID). Event tables are partitioned by event date and clustered by `region` and `event_type`; dead-letter records are partitioned by ingestion date. This supports common regional/type filters and time-bounded scans.

`sql/02_analytics.sql` includes regional event volume, transaction totals, event-type mix, five-minute trends, duplicate checks, null/negative-value checks, and dead-letter reason counts.

The current local pipeline writes JSONL files. It does **not** create BigQuery tables or write to BigQuery. For cloud operation, add Beam `WriteToBigQuery` sinks with explicit schemas and write dispositions, or stage JSONL/Avro/Parquet in Cloud Storage and load/merge into BigQuery. Prefer staging plus `MERGE` for idempotent event-level writes.

## Pub/Sub and Dataflow deployment path

1. Create a Pub/Sub topic and subscription, a Dataflow staging/temp bucket, and a BigQuery dataset in your own GCP project.
2. Configure Application Default Credentials locally (`gcloud auth application-default login`) or use a least-privilege service account/workload identity in CI. Never commit keys.
3. Implement a streaming entry point using `beam.io.ReadFromPubSub(subscription=...)`, parse the Pub/Sub payload bytes, and preserve the event timestamp in the event body (or use Pub/Sub attributes where appropriate).
4. Replace bounded `GroupByKey` deduplication with keyed state + expiry or another bounded-retention idempotency design before enabling an unbounded stream.
5. Configure `PipelineOptions` with `runner="DataflowRunner"`, project, region, temp location, staging location, job name, and streaming mode. Add `WriteToBigQuery` sinks with schema, retry/dead-letter policy, and idempotency design.
6. Deploy from a pinned Beam SDK environment, monitor Dataflow system lag, watermark lag, backlog, worker errors, dead-letter volume, and BigQuery write failures.
7. Validate with a controlled test stream containing malformed, duplicate, out-of-order, late, and replayed events. Compare output counts and aggregates to a known expected result.

No GCP project, topic, Dataflow job, BigQuery dataset, or cloud credential is included in this repository. No cloud deployment is claimed.

## Reliability and scale considerations

- Pub/Sub decouples producers and consumers and absorbs bursts; configure retention, retry, dead-letter topic, and subscription throughput deliberately.
- Beam runners parallelize transforms, but hot keys (for example, one dominant region/type) can cause skew. Monitor key distribution and consider sharding hot aggregates before combining.
- Keep validation deterministic and side-effect-free so retries are safe.
- Make the dead-letter output durable and observable; alert on both absolute count and rejection rate.
- Track event-time lag, watermark progress, late-data rate, duplicate rate, processing latency, and sink errors.
- Use schema evolution rules (versioned event contracts, backward-compatible optional fields) and test producer/consumer compatibility.
- Choose allowed lateness and dedup retention from measured business delay/replay distributions, not arbitrary defaults.

## Limitations and next steps

- The delivered pipeline is a bounded local DirectRunner demo, not a live Pub/Sub streaming deployment.
- A production stateful streaming deduplicator and explicit late-pane/too-late side output remain design work before connecting an unbounded source.
- BigQuery schemas and analytical SQL are supplied, but sinks and GCP infrastructure are not deployed.
- Add schema versioning, contract tests, structured metrics, Dataflow templates, Terraform, and load/replay tests as the next iteration.

## Reviewer notes

This repository demonstrates an event-processing design and runnable local Beam pipeline code, not production operations experience. Reviewers should inspect the validation contract, event timestamp assignment, bounded deduplication boundary, window aggregation, output separation, and tests. The project intentionally labels cloud components as deployment targets rather than claiming unverified cloud work.

-- Run in the target BigQuery project/dataset after replacing identifiers.
CREATE TABLE IF NOT EXISTS `PROJECT_ID.streaming_analytics.valid_events` (
  event_id STRING NOT NULL,
  event_type STRING NOT NULL,
  event_timestamp TIMESTAMP NOT NULL,
  region STRING NOT NULL,
  amount NUMERIC NOT NULL,
  currency STRING,
  user_id STRING,
  source STRING
)
PARTITION BY DATE(event_timestamp)
CLUSTER BY region, event_type;

CREATE TABLE IF NOT EXISTS `PROJECT_ID.streaming_analytics.dead_letter_events` (
  raw_record STRING,
  error_reason STRING,
  ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(ingestion_timestamp);

CREATE TABLE IF NOT EXISTS `PROJECT_ID.streaming_analytics.windowed_analytics` (
  window_start TIMESTAMP NOT NULL,
  window_end TIMESTAMP NOT NULL,
  event_type STRING NOT NULL,
  region STRING NOT NULL,
  event_count INT64 NOT NULL,
  transaction_amount NUMERIC NOT NULL,
  currency STRING
)
PARTITION BY DATE(window_start)
CLUSTER BY region, event_type;

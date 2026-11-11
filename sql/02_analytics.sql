-- Event volume by region
SELECT region, COUNT(*) AS event_count
FROM `PROJECT_ID.streaming_analytics.valid_events`
WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY region ORDER BY event_count DESC;

-- Transaction amount by region and event type (exclude non-monetary login events)
SELECT region, event_type, currency, COUNT(*) AS events,
       SUM(amount) AS total_amount, AVG(amount) AS average_amount
FROM `PROJECT_ID.streaming_analytics.valid_events`
WHERE event_type IN ('purchase', 'refund')
GROUP BY region, event_type, currency
ORDER BY total_amount DESC;

-- Event-type mix
SELECT event_type, COUNT(*) AS event_count,
       SAFE_DIVIDE(COUNT(*), SUM(COUNT(*)) OVER ()) AS event_share
FROM `PROJECT_ID.streaming_analytics.valid_events`
GROUP BY event_type ORDER BY event_count DESC;

-- Five-minute trend by region and event type
SELECT window_start, region, event_type,
       SUM(event_count) AS event_count,
       SUM(transaction_amount) AS transaction_amount
FROM `PROJECT_ID.streaming_analytics.windowed_analytics`
WHERE window_start >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
GROUP BY window_start, region, event_type
ORDER BY window_start, region, event_type;

-- Data quality: duplicate event IDs (should return zero rows after canonicalization)
SELECT event_id, COUNT(*) AS copies
FROM `PROJECT_ID.streaming_analytics.valid_events`
GROUP BY event_id HAVING COUNT(*) > 1;

-- Data quality: invalid amount or missing dimensions
SELECT COUNTIF(amount < 0) AS negative_amounts,
       COUNTIF(event_id IS NULL OR region IS NULL OR event_type IS NULL) AS missing_dimensions
FROM `PROJECT_ID.streaming_analytics.valid_events`;

-- Dead-letter volume by rejection reason
SELECT error_reason, COUNT(*) AS rejected_records
FROM `PROJECT_ID.streaming_analytics.dead_letter_events`
GROUP BY error_reason ORDER BY rejected_records DESC;

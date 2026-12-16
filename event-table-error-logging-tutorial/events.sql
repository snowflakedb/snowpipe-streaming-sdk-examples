-- Snowpipe Streaming event-table queries for the satellite tracker demo.
-- Events land in the account's event table (SNOWFLAKE.TELEMETRY.EVENTS by default;
-- check with SHOW PARAMETERS LIKE 'EVENT_TABLE' IN ACCOUNT). Telemetry can lag ~1 minute.

SET (DB, SCH, TBL) = ('SATELLITE_DEMO', 'TRACKER', 'SATELLITE_POSITIONS');

-- 1. Event overview: one row per event type and channel.
SELECT record:"name"::STRING                  AS event_name,
       record:"severity_text"::STRING         AS severity,
       value:"channel_name"::STRING           AS channel,
       COUNT(*)                               AS events,
       MAX(timestamp)                         AS last_seen
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE scope:"name"::STRING = 'snow.snowpipe.streaming'
  AND record_type = 'EVENT'
  AND resource_attributes:"snow.database.name"::STRING = $DB
  AND resource_attributes:"snow.schema.name"::STRING = $SCH
  AND resource_attributes:"snow.table.name"::STRING = $TBL
  AND timestamp > DATEADD('minute', -30, CURRENT_TIMESTAMP())
GROUP BY 1, 2, 3
ORDER BY 1, 3;

-- 2. Throughput and error rate per channel (from commit events).
SELECT value:"channel_name"::STRING                   AS channel,
       SUM(value:"row_count"::NUMBER)                 AS rows_ingested,
       SUM(value:"rows_parsed"::NUMBER)               AS rows_parsed,
       SUM(value:"error_count"::NUMBER)               AS rows_rejected,
       ROUND(SUM(value:"error_count"::NUMBER)
             / NULLIF(SUM(value:"rows_parsed"::NUMBER), 0), 5) AS error_rate
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE scope:"name"::STRING = 'snow.snowpipe.streaming'
  AND record_type = 'EVENT'
  AND record:"name"::STRING = 'commit'
  AND resource_attributes:"snow.database.name"::STRING = $DB
  AND resource_attributes:"snow.schema.name"::STRING = $SCH
  AND resource_attributes:"snow.table.name"::STRING = $TBL
  AND timestamp > DATEADD('minute', -30, CURRENT_TIMESTAMP())
GROUP BY 1
ORDER BY rows_rejected DESC;

-- 3. Server-side processing latency per minute and channel.
SELECT DATE_TRUNC('minute', timestamp)                              AS minute,
       value:"channel_name"::STRING                                 AS channel,
       ROUND(AVG(value:"total_latency_ms"::NUMBER))                 AS avg_ms,
       APPROX_PERCENTILE(value:"total_latency_ms"::NUMBER, 0.95)    AS p95_ms,
       MAX(value:"total_latency_ms"::NUMBER)                        AS max_ms
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE scope:"name"::STRING = 'snow.snowpipe.streaming'
  AND record_type = 'EVENT'
  AND record:"name"::STRING = 'latency'
  AND resource_attributes:"snow.database.name"::STRING = $DB
  AND resource_attributes:"snow.schema.name"::STRING = $SCH
  AND resource_attributes:"snow.table.name"::STRING = $TBL
  AND timestamp > DATEADD('minute', -30, CURRENT_TIMESTAMP())
GROUP BY 1, 2
ORDER BY 1 DESC, 2;

-- 4. The glitches: which channel, why, and which offset to replay from.
SELECT timestamp,
       record:"name"::STRING           AS event_name,
       value:"channel_name"::STRING    AS channel,
       value:"error_code"::STRING      AS error_code,
       value:"error_message"::STRING   AS error_message,
       value:"error_offset"::STRING    AS error_offset,
       value:"error_type"::STRING      AS error_type
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE scope:"name"::STRING = 'snow.snowpipe.streaming'
  AND record_type = 'EVENT'
  AND record:"name"::STRING IN ('row_error', 'channel_error')
  AND resource_attributes:"snow.database.name"::STRING = $DB
  AND resource_attributes:"snow.schema.name"::STRING = $SCH
  AND resource_attributes:"snow.table.name"::STRING = $TBL
  AND timestamp > DATEADD('minute', -30, CURRENT_TIMESTAMP())
ORDER BY timestamp DESC;

-- 5. Channel lifecycle: OPEN on start, DROP with --drop-channels-on-exit.
SELECT timestamp,
       value:"channel_name"::STRING    AS channel,
       value:"event_type"::STRING      AS event_type,
       value:"channel_mode"::STRING    AS channel_mode,
       value:"client_version"::STRING  AS client_version
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE scope:"name"::STRING = 'snow.snowpipe.streaming'
  AND record_type = 'EVENT'
  AND record:"name"::STRING = 'channel_lifecycle'
  AND resource_attributes:"snow.database.name"::STRING = $DB
  AND resource_attributes:"snow.schema.name"::STRING = $SCH
  AND resource_attributes:"snow.table.name"::STRING = $TBL
  AND timestamp > DATEADD('minute', -30, CURRENT_TIMESTAMP())
ORDER BY timestamp DESC;

-- 6. The data itself: latest position of each crewed station.
SELECT satellite_name, event_ts, latitude, longitude, altitude_km, velocity_kms
FROM SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS
WHERE constellation IN ('ISS', 'TIANGONG')
QUALIFY ROW_NUMBER() OVER (PARTITION BY norad_id ORDER BY event_ts DESC) = 1;

-- 7. Error table: the rejected rows themselves, with the failing column and original payload.
--    Requires ERROR_LOGGING = TRUE (setup.sql). Only the table owner can read it.
SELECT timestamp,
       error_code,
       error_metadata:details:channel_name::STRING             AS channel,
       error_metadata:error_source::STRING                     AS failing_column,
       error_metadata:error_message::STRING                    AS error_message,
       error_metadata:details:offset_token_lower_bound::STRING AS offset_lo,
       error_metadata:details:offset_token_upper_bound::STRING AS offset_hi,
       PARSE_JSON(error_data:"$1")                             AS original_row
FROM ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS)
WHERE error_metadata:service = 'snowpipe_streaming'
  AND timestamp > DATEADD('minute', -30, CURRENT_TIMESTAMP())
ORDER BY timestamp DESC;

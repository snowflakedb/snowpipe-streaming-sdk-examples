# Tutorial SQL

Every statement used in the lessons, labelled by lesson. Run them **one at a time** and show each
with its result.

Substitute the customer's names if they changed `SATELLITE_DEMO` / `TRACKER`. Replace `<start>`
with the run start in UTC (`YYYY-MM-DD HH:MM:SS`), recorded in Lesson 5. Before any query that
needs compute (6A onward), run `USE WAREHOUSE <warehouse>;` in the **same session** (see the
runbook).

## Lesson 2 · Database, schema and table

2a. Reset. Drops the table and its error table, and resets channel offsets:
```sql
DROP TABLE IF EXISTS SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS;
```
2b.
```sql
CREATE DATABASE IF NOT EXISTS SATELLITE_DEMO;
```
2c.
```sql
CREATE SCHEMA IF NOT EXISTS SATELLITE_DEMO.TRACKER;
```
2d.
```sql
CREATE TABLE IF NOT EXISTS SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS (
  NORAD_ID        NUMBER        NOT NULL COMMENT 'NORAD catalog number (25544 = ISS, 48274 = Tiangong)',
  SATELLITE_NAME  VARCHAR       NOT NULL,
  CONSTELLATION   VARCHAR       NOT NULL COMMENT 'ISS, TIANGONG or STARLINK; matches the channel suffix',
  EVENT_TS        TIMESTAMP_LTZ NOT NULL COMMENT 'Time the SGP4 position was computed for',
  LATITUDE        FLOAT,
  LONGITUDE       FLOAT,
  ALTITUDE_KM     FLOAT,
  VELOCITY_KMS    FLOAT,
  GLITCH_TYPE     VARCHAR       COMMENT 'Set only on intentionally injected bad rows'
);
```
Then:
```sql
DESC TABLE SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS;
```

## Lesson 3 · Event table

3a. The account's active event table:
```sql
SHOW PARAMETERS LIKE 'EVENT_TABLE' IN ACCOUNT;
```
If it isn't `SNOWFLAKE.TELEMETRY.EVENTS`, use the account's table in every query below, and set
`SAT_EVENT_TABLE` for the dashboard.

3b.
```sql
ALTER SCHEMA SATELLITE_DEMO.TRACKER SET LOG_EVENT_LEVEL = INFO;
```
3c.
```sql
SHOW PARAMETERS LIKE 'LOG_EVENT_LEVEL' IN SCHEMA SATELLITE_DEMO.TRACKER;
```

## Lesson 4 · Error logging

4-pre. Before error logging is on. Expected to **fail**, because the table has no error table
yet. That failure is the lesson: rows rejected now would be lost.
```sql
SELECT COUNT(*) AS error_rows FROM ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS);
```
4a.
```sql
ALTER TABLE SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS SET ERROR_LOGGING = TRUE;
```
4b. Readable and empty. `SHOW PARAMETERS ... IN TABLE` may return no row even when error logging
is on, so this query succeeding is the proof:
```sql
SELECT COUNT(*) AS error_rows FROM ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS);
```

## Lesson 5 · Stream data

5a. Rows are landing:
```sql
SELECT constellation, COUNT(*) AS rows_landed
FROM SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS
GROUP BY 1 ORDER BY 1;
```

## Event-table filter

Queries 6A, 6B and 8C share this `WHERE` clause, written `<filter>` below:
```sql
scope:"name"::STRING = 'snow.snowpipe.streaming' AND record_type = 'EVENT'
AND resource_attributes:"snow.database.name"::STRING = 'SATELLITE_DEMO'
AND resource_attributes:"snow.schema.name"::STRING  = 'TRACKER'
AND resource_attributes:"snow.table.name"::STRING   = 'SATELLITE_POSITIONS'
AND timestamp >= '<start>'::TIMESTAMP_NTZ
```
The event table's `timestamp` is TIMESTAMP_NTZ in UTC. Compare it with a UTC `TIMESTAMP_NTZ`
literal, or with `SYSDATE()`. Never use `CURRENT_TIMESTAMP()` or an LTZ literal: the session time
zone shifts the window, and earlier runs leak into the counts.

## Lesson 6 · Watch it in the event table

6A. Rows and rejected rows per channel, from `commit` events:
```sql
SELECT value:"channel_name"::STRING     AS channel,
       SUM(value:"row_count"::NUMBER)   AS rows_ingested,
       SUM(value:"error_count"::NUMBER) AS rejected_rows,
       ROUND(SUM(value:"row_count"::NUMBER)
             / NULLIF(DATEDIFF('second', MIN(timestamp), MAX(timestamp)), 0), 1) AS rows_per_sec
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE <filter> AND record:"name"::STRING = 'commit'
GROUP BY 1 ORDER BY 1;
```
6B. Active channels, meaning channels that committed in the last 2 minutes:
```sql
SELECT COUNT(DISTINCT value:"channel_name"::STRING) AS active_channels
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE <filter> AND record:"name"::STRING = 'commit'
  AND timestamp > DATEADD('minute', -2, SYSDATE());
```

### The event table is just a table: queries the dashboard doesn't run

The dashboard is one client of the event table. These queries show what else you can do with
plain SQL. Each reads the same rows the dashboard reads.

6C. Throughput per minute, per channel:
```sql
SELECT DATE_TRUNC('minute', timestamp)  AS minute_utc,
       value:"channel_name"::STRING     AS channel,
       SUM(value:"row_count"::NUMBER)   AS rows_committed
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE <filter> AND record:"name"::STRING = 'commit'
GROUP BY 1, 2 ORDER BY 1, 2;
```
6D. Latency percentiles per channel, from `latency` events:
```sql
SELECT value:"channel_name"::STRING                                AS channel,
       COUNT(*)                                                    AS batches,
       APPROX_PERCENTILE(value:"total_latency_ms"::NUMBER, 0.5)    AS p50_ms,
       APPROX_PERCENTILE(value:"total_latency_ms"::NUMBER, 0.95)   AS p95_ms,
       MAX(value:"total_latency_ms"::NUMBER)                       AS max_ms
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE <filter> AND record:"name"::STRING = 'latency'
GROUP BY 1 ORDER BY 1;
```
6E. Channel inventory: when each channel opened, which client and SDK version opened it, its
last commit and offset, and how stale it is. This combines `channel_lifecycle` and `commit`
events:
```sql
SELECT value:"channel_name"::STRING AS channel,
       MIN(IFF(record:"name"::STRING = 'channel_lifecycle'
               AND value:"event_type"::STRING = 'OPEN', timestamp, NULL))       AS opened_utc,
       MAX(IFF(record:"name"::STRING = 'channel_lifecycle',
               value:"tracking_label"::STRING, NULL))                           AS client,
       MAX(IFF(record:"name"::STRING = 'commit', timestamp, NULL))              AS last_commit_utc,
       MAX(IFF(record:"name"::STRING = 'commit', value:"offset_end"::NUMBER, NULL)) AS last_offset,
       DATEDIFF('second', MAX(IFF(record:"name"::STRING = 'commit', timestamp, NULL)),
                SYSDATE())                                                       AS seconds_since_commit
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE <filter>
GROUP BY 1 ORDER BY 1;
```
6F. Reconcile telemetry against the data itself, by joining the event table to the target table.
The small gap is rows committed but not yet reported, because telemetry lags about a minute:
```sql
WITH ev AS (
  SELECT REPLACE(value:"channel_name"::STRING, 'SAT_') AS constellation,
         SUM(value:"row_count"::NUMBER)               AS committed_per_event_table
  FROM SNOWFLAKE.TELEMETRY.EVENTS
  WHERE <filter> AND record:"name"::STRING = 'commit'
  GROUP BY 1),
tb AS (
  SELECT constellation, COUNT(*) AS rows_in_table
  FROM SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS
  GROUP BY 1)
SELECT tb.constellation, ev.committed_per_event_table, tb.rows_in_table,
       tb.rows_in_table - ev.committed_per_event_table AS not_yet_in_telemetry
FROM tb JOIN ev USING (constellation)
ORDER BY 1;
```

## Lesson 8 · Find the rejections

8C. Row-error events, with the offset to replay from:
```sql
SELECT timestamp,
       value:"channel_name"::STRING  AS channel,
       value:"error_code"::STRING    AS error_code,
       value:"error_message"::STRING AS error_message,
       value:"error_offset"::STRING  AS replay_offset
FROM SNOWFLAKE.TELEMETRY.EVENTS
WHERE <filter> AND record:"name"::STRING IN ('row_error', 'channel_error')
ORDER BY timestamp, channel;
```

## Lesson 9 · The error table

The error table's `timestamp` is TIMESTAMP_LTZ, so give the start time an explicit `+0000`
offset. It displays in the session's time zone, so the same moment can print differently from
the event table's UTC times. Only the role that owns the table can read it.

Query `ERROR_TABLE(t)` on its own. In this tutorial, a query that read `ERROR_TABLE(t)` inside a
`WITH` clause and joined it to the base table `t` failed with "Error Table of 't' does not exist
or not authorized", while the same `ERROR_TABLE(t)` worked alone. That's observed behavior, not
documented. To compare rejected rows with rows in the base table, run two queries.

9D. Raw:
```sql
SELECT timestamp, error_code, error_data
FROM ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS)
WHERE error_metadata:service = 'snowpipe_streaming'
  AND timestamp >= '<start> +0000'::TIMESTAMP_TZ
ORDER BY timestamp;
```
9E. Parsed:
```sql
SELECT timestamp, error_code,
       error_metadata:details:channel_name::STRING             AS channel,
       error_metadata:error_source::STRING                     AS failing_column,
       error_metadata:error_message::STRING                    AS error_message,
       error_metadata:details:offset_token_lower_bound::STRING AS offset_lo,
       error_metadata:details:offset_token_upper_bound::STRING AS offset_hi,
       PARSE_JSON(error_data:"$1")                             AS original_row
FROM ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS)
WHERE error_metadata:service = 'snowpipe_streaming'
  AND timestamp >= '<start> +0000'::TIMESTAMP_TZ
ORDER BY channel, timestamp;
```

-- Satellite tracker demo: target table + Snowpipe Streaming event collection.
-- Events go to the account's configured event table (default SNOWFLAKE.TELEMETRY.EVENTS);
-- collection is enabled only on this schema so nothing else in the account changes.

CREATE DATABASE IF NOT EXISTS SATELLITE_DEMO;
CREATE SCHEMA IF NOT EXISTS SATELLITE_DEMO.TRACKER;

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

-- INFO records commit, latency, row_error, channel_lifecycle and channel_error events.
ALTER SCHEMA SATELLITE_DEMO.TRACKER SET LOG_EVENT_LEVEL = INFO;

-- Keep the original payload of every rejected row; query it with ERROR_TABLE(SATELLITE_POSITIONS).
-- Note: setting this back to FALSE drops the error table and its data.
ALTER TABLE SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS SET ERROR_LOGGING = TRUE;

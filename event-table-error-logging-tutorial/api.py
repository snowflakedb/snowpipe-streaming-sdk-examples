"""
JSON API behind the React dashboard (dashboard-ui/).

Holds the Snowflake connection server-side so credentials never reach the browser, and
returns the raw Snowpipe Streaming events and latest satellite positions. Aggregation
(KPIs, per-minute throughput, channel health) happens in the frontend.

Run locally:  ./dashboard.sh   (or: .venv/bin/python -m uvicorn api:app --port 8501)
"""

import math
import os
import re
import threading
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.primitives import serialization
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

DATABASE = os.environ.get("SAT_DATABASE", "SATELLITE_DEMO")
SCHEMA = os.environ.get("SAT_SCHEMA", "TRACKER")
TABLE = os.environ.get("SAT_TABLE", "SATELLITE_POSITIONS")
EVENT_TABLE = os.environ.get("SAT_EVENT_TABLE", "SNOWFLAKE.TELEMETRY.EVENTS")
# Optional run start (UTC, "YYYY-MM-DD HH:MM:SS"). When set, only events and positions from this
# time on are shown, so earlier runs don't clutter the dashboard.
SINCE = os.environ.get("SAT_SINCE", "").strip()
if SINCE and not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", SINCE):
    raise SystemExit("SAT_SINCE must look like 'YYYY-MM-DD HH:MM:SS' (UTC)")
WINDOWS = {15, 60, 360, 1440}
CACHE_TTL_S = 10
QUERY_TIMEOUT_S = int(os.environ.get("SAT_QUERY_TIMEOUT_S", "60"))
UI_DIST = Path(__file__).parent / "dashboard-ui" / "dist"


# =============================================================================
# Connection
# =============================================================================


def load_private_key_der(path):
    """Read a PKCS#8 key (with or without PEM header) and return DER bytes for the connector."""
    text = Path(path).expanduser().read_text().strip()
    if "-----BEGIN" not in text:
        body = "\n".join(line.strip() for line in text.splitlines() if line.strip())
        text = f"-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----"
    key = serialization.load_pem_private_key(text.encode(), password=None)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def connect():
    """Key-pair connection when SAT_PRIVATE_KEY_FILE is set, else a named connections.toml entry."""
    key_file = os.environ.get("SAT_PRIVATE_KEY_FILE")
    if key_file:
        return snowflake.connector.connect(
            account=os.environ["SAT_ACCOUNT"],
            host=os.environ.get("SAT_HOST"),
            user=os.environ["SAT_USER"],
            role=os.environ.get("SAT_ROLE"),
            warehouse=os.environ.get("SAT_WAREHOUSE"),
            authenticator="SNOWFLAKE_JWT",
            private_key=load_private_key_der(key_file),
            paramstyle="qmark",
            network_timeout=QUERY_TIMEOUT_S,
            client_session_keep_alive=True,
        )
    return snowflake.connector.connect(
        connection_name=os.environ.get("SNOWFLAKE_DEFAULT_CONNECTION_NAME"),
        paramstyle="qmark",
        network_timeout=QUERY_TIMEOUT_S,
        client_session_keep_alive=True,
    )


_conn = None
_conn_lock = threading.Lock()
_cache = {}
_key_locks = {}


def get_conn(reset=False):
    global _conn
    with _conn_lock:
        if reset or _conn is None or _conn.is_closed():
            _conn = connect()
        return _conn


def run_query(sql, params=()):
    """Run a query (reconnecting once if the connection went stale), cached for 10s.

    Each distinct query has its own lock so a slow events query can't block positions, and
    every query has a timeout so a hung statement can't stall the API indefinitely.
    """
    key = (sql, tuple(params))
    with _conn_lock:
        key_lock = _key_locks.setdefault(key, threading.Lock())
    with key_lock:
        hit = _cache.get(key)
        if hit and time.monotonic() - hit[0] < CACHE_TTL_S:
            return hit[1]
        for attempt in range(2):
            try:
                cur = get_conn(reset=attempt > 0).cursor(snowflake.connector.DictCursor)
                cur.execute(sql, params, timeout=QUERY_TIMEOUT_S)
                rows = [{k.lower(): to_json(v) for k, v in r.items()} for r in cur]
                break
            except snowflake.connector.errors.Error:
                if attempt:
                    raise
        _cache[key] = (time.monotonic(), rows)
        return rows


def to_json(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, datetime):
        return v.isoformat()
    return v


EVENTS_QUERY = f"""
SELECT
  timestamp                                  AS ts,
  record:"name"::STRING                      AS event_name,
  record:"severity_text"::STRING             AS severity,
  value:"channel_name"::STRING               AS channel,
  value:"row_count"::NUMBER                  AS row_count,
  value:"rows_parsed"::NUMBER                AS rows_parsed,
  value:"error_count"::NUMBER                AS error_count,
  value:"total_latency_ms"::NUMBER           AS latency_ms,
  value:"offset_end"::STRING                 AS offset_end,
  value:"error_code"::STRING                 AS error_code,
  value:"error_message"::STRING              AS error_message,
  value:"error_offset"::STRING               AS error_offset,
  value:"error_type"::STRING                 AS error_type,
  value:"event_type"::STRING                 AS lifecycle_type,
  value:"client_version"::STRING             AS client_version
FROM {EVENT_TABLE}
WHERE scope:"name"::STRING = 'snow.snowpipe.streaming'
  AND record_type = 'EVENT'
  AND resource_attributes:"snow.database.name"::STRING = ?
  AND resource_attributes:"snow.schema.name"::STRING = ?
  AND (resource_attributes:"snow.table.name"::STRING = ? OR record:"name"::STRING = 'channel_error')
  AND {{TIME_FILTER}}
ORDER BY ts
"""
EVENTS_QUERY_WINDOW = EVENTS_QUERY.replace("{TIME_FILTER}", "timestamp > DATEADD('minute', -?, SYSDATE())")
EVENTS_QUERY_SINCE = EVENTS_QUERY.replace("{TIME_FILTER}", "timestamp >= ?::TIMESTAMP_NTZ")

POS_FILTER = ("event_ts >= TO_TIMESTAMP_TZ('" + SINCE + " +0000')"
              if SINCE else "event_ts > DATEADD('minute', -10, CURRENT_TIMESTAMP())")
POSITIONS_QUERY = f"""
SELECT norad_id, satellite_name, constellation, event_ts, latitude, longitude, altitude_km, velocity_kms
FROM {DATABASE}.{SCHEMA}.{TABLE}
WHERE {POS_FILTER}
QUALIFY ROW_NUMBER() OVER (PARTITION BY norad_id ORDER BY event_ts DESC) = 1
"""


# =============================================================================
# Routes
# =============================================================================

app = FastAPI(title="Snowpipe Streaming monitor API")


@app.get("/api/config")
def config():
    return {"database": DATABASE, "schema": SCHEMA, "table": TABLE, "event_table": EVENT_TABLE, "since": SINCE or None}


@app.get("/api/events")
def events(minutes: int = Query(60)):
    if minutes not in WINDOWS:
        raise HTTPException(400, f"minutes must be one of {sorted(WINDOWS)}")
    try:
        if SINCE:
            rows = run_query(EVENTS_QUERY_SINCE, (DATABASE, SCHEMA, TABLE, SINCE))
        else:
            rows = run_query(EVENTS_QUERY_WINDOW, (DATABASE, SCHEMA, TABLE, minutes))
    except Exception as e:
        raise HTTPException(502, f"Snowflake query failed: {e}")
    for r in rows:
        r["channel"] = r["channel"] or "(no channel)"
    return rows


@app.get("/api/positions")
def positions():
    try:
        return run_query(POSITIONS_QUERY)
    except Exception as e:
        raise HTTPException(502, f"Snowflake query failed: {e}")


# Serve the built React app (npm run build) from the same origin when present.
if UI_DIST.is_dir():
    app.mount("/assets", StaticFiles(directory=UI_DIST / "assets"), name="assets")

    @app.get("/{path:path}", include_in_schema=False)
    def spa(path: str):
        return FileResponse(UI_DIST / "index.html")

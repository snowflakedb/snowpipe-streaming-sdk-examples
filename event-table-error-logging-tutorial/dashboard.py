"""
Snowpipe Streaming event-table dashboard for the satellite tracker demo.

Reads the ingestion telemetry Snowflake writes to the account event table
(commit, latency, row_error, channel_error, channel_lifecycle) and shows it next to
the live satellite positions that the same pipeline is streaming.

Run locally:  ./dashboard.sh   (or: .venv/bin/python -m streamlit run dashboard.py)
"""

import os
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from cryptography.hazmat.primitives import serialization

st.set_page_config(
    page_title="Snowpipe Streaming monitor",
    page_icon=":material/satellite_alt:",
    layout="wide",
)

DATABASE = os.environ.get("SAT_DATABASE", "SATELLITE_DEMO")
SCHEMA = os.environ.get("SAT_SCHEMA", "TRACKER")
TABLE = os.environ.get("SAT_TABLE", "SATELLITE_POSITIONS")
EVENT_TABLE = os.environ.get("SAT_EVENT_TABLE", "SNOWFLAKE.TELEMETRY.EVENTS")
WINDOWS = {"15 min": 15, "1 hour": 60, "6 hours": 360, "24 hours": 1440}
CHANNEL_COLORS = alt.Scale(domain=["SAT_ISS", "SAT_TIANGONG", "SAT_STARLINK"],
                           range=["#29B5E8", "#FF9F36", "#7D44CF"])


# =============================================================================
# Connection and data loading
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


def get_connection():
    """Key-pair connection when SAT_PRIVATE_KEY_FILE is set, else a named connections.toml entry."""
    try:
        key_file = os.environ.get("SAT_PRIVATE_KEY_FILE")
        if key_file:
            return st.connection(
                "satellite_demo",
                type="snowflake",
                account=os.environ["SAT_ACCOUNT"],
                host=os.environ.get("SAT_HOST"),
                user=os.environ["SAT_USER"],
                role=os.environ.get("SAT_ROLE"),
                warehouse=os.environ.get("SAT_WAREHOUSE"),
                authenticator="SNOWFLAKE_JWT",
                private_key=load_private_key_der(key_file),
            )
        return st.connection("snowflake")
    except Exception as e:
        st.error(f"Failed to connect to Snowflake: {e}")
        st.info("Set SAT_ACCOUNT, SAT_USER and SAT_PRIVATE_KEY_FILE (see dashboard.sh), "
                "or SNOWFLAKE_DEFAULT_CONNECTION_NAME for a connections.toml entry.")
        st.stop()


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
  AND timestamp > DATEADD('minute', -?, SYSDATE())
ORDER BY ts
"""

POSITIONS_QUERY = f"""
SELECT norad_id, satellite_name, constellation, event_ts, latitude, longitude, altitude_km, velocity_kms
FROM {DATABASE}.{SCHEMA}.{TABLE}
WHERE event_ts > DATEADD('minute', -10, CURRENT_TIMESTAMP())
QUALIFY ROW_NUMBER() OVER (PARTITION BY norad_id ORDER BY event_ts DESC) = 1
"""


@st.cache_data(ttl=10, show_spinner=False)
def load_events(minutes):
    df = get_connection().query(EVENTS_QUERY, params=[DATABASE, SCHEMA, TABLE, minutes], ttl=0)
    df.columns = df.columns.str.lower()
    df["ts"] = pd.to_datetime(df["ts"])
    df["channel"] = df["channel"].fillna("(no channel)")
    # NUMBER columns arrive as Decimal objects; convert so pandas aggregations work.
    for col in ("row_count", "rows_parsed", "error_count", "latency_ms"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


@st.cache_data(ttl=10, show_spinner=False)
def load_positions():
    df = get_connection().query(POSITIONS_QUERY, ttl=0)
    df.columns = df.columns.str.lower()
    for col in ("norad_id", "latitude", "longitude", "altitude_km", "velocity_kms"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


# =============================================================================
# Page
# =============================================================================

with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
    st.markdown("# :material/satellite_alt: Snowpipe Streaming monitor")
    with st.container(horizontal=True, width="content", vertical_alignment="center"):
        window_label = st.segmented_control(
            "Window", options=list(WINDOWS), default="1 hour", key="window",
            label_visibility="collapsed",
        )
        live = st.toggle("Live (10s)", value=True, key="live")

st.caption(
    f":material/table: `{DATABASE}.{SCHEMA}.{TABLE}` · :material/receipt_long: events from `{EVENT_TABLE}` "
    "· telemetry usually lands within about a minute"
)

minutes = WINDOWS[window_label or "1 hour"]


@st.fragment(run_every="10s" if live else None)
def render_dashboard():
    events = load_events(minutes)
    if events.empty:
        st.info(
            f"No Snowpipe Streaming events for `{DATABASE}.{SCHEMA}.{TABLE}` in the last {window_label}. "
            "Start the tracker with `./run.sh` and give telemetry a minute to arrive.",
            icon=":material/hourglass_empty:",
        )
        return

    commits = events[events.event_name == "commit"]
    latency = events[events.event_name == "latency"].dropna(subset=["latency_ms"])
    row_errors = events[events.event_name == "row_error"]
    channel_errors = events[events.event_name == "channel_error"]
    lifecycle = events[events.event_name == "channel_lifecycle"]

    rows_ingested = int(commits.row_count.sum())
    rows_parsed = int(commits.rows_parsed.sum())
    rows_rejected = int(commits.error_count.sum())
    error_rate = rows_rejected / rows_parsed if rows_parsed else 0.0
    p95 = latency.latency_ms.quantile(0.95) if not latency.empty else None
    opened = lifecycle[lifecycle.lifecycle_type == "OPEN"].groupby("channel").ts.max()
    dropped = lifecycle[lifecycle.lifecycle_type == "DROP"].groupby("channel").ts.max()
    active = sum(1 for ch, t in opened.items() if ch not in dropped or dropped[ch] < t)

    # KPI row
    with st.container(horizontal=True):
        st.metric("Rows ingested", f"{rows_ingested:,}", border=True)
        st.metric("Rows rejected", f"{rows_rejected:,}", border=True,
                  delta=f"{error_rate:.3%} error rate", delta_color="inverse" if rows_rejected else "off")
        st.metric("p95 processing latency", f"{p95 / 1000:.1f} s" if p95 is not None else "—", border=True)
        st.metric("Active channels", active, border=True)
        st.metric("Channel errors", len(channel_errors), border=True)

    # Throughput and latency
    left, right = st.columns(2)
    with left, st.container(border=True):
        st.markdown("**Rows committed per minute**")
        per_min = (commits.assign(minute=commits.ts.dt.floor("min"))
                   .groupby(["minute", "channel"], as_index=False).row_count.sum())
        st.altair_chart(
            alt.Chart(per_min).mark_bar().encode(
                x=alt.X("minute:T", title=None),
                y=alt.Y("row_count:Q", title="rows"),
                color=alt.Color("channel:N", scale=CHANNEL_COLORS, legend=alt.Legend(orient="bottom", title=None)),
                tooltip=["minute:T", "channel:N", alt.Tooltip("row_count:Q", format=",")],
            ).properties(height=260),
        )
    with right, st.container(border=True):
        st.markdown("**Server processing latency (receipt → commit)**")
        if latency.empty:
            st.caption("No latency events yet.")
        else:
            st.altair_chart(
                alt.Chart(latency).mark_line(point=True).encode(
                    x=alt.X("ts:T", title=None),
                    y=alt.Y("latency_ms:Q", title="ms"),
                    color=alt.Color("channel:N", scale=CHANNEL_COLORS, legend=alt.Legend(orient="bottom", title=None)),
                    tooltip=["ts:T", "channel:N", alt.Tooltip("latency_ms:Q", format=",")],
                ).properties(height=260),
            )

    # Per-channel health
    with st.container(border=True):
        st.markdown("**Channel health**")
        health = commits.groupby("channel").agg(
            rows_ingested=("row_count", "sum"),
            rows_rejected=("error_count", "sum"),
            commits=("row_count", "size"),
            last_commit=("ts", "max"),
            last_offset=("offset_end", "last"),
        )
        health["p95_latency_ms"] = latency.groupby("channel").latency_ms.quantile(0.95)
        health["row_error_events"] = row_errors.groupby("channel").size()
        health = health.fillna({"row_error_events": 0}).reset_index()
        st.dataframe(
            health,
            hide_index=True,
            column_config={
                "channel": "Channel",
                "rows_ingested": st.column_config.NumberColumn("Rows ingested", format="localized"),
                "rows_rejected": st.column_config.NumberColumn("Rows rejected", format="localized"),
                "commits": "Commit events",
                "last_commit": st.column_config.DatetimeColumn("Last commit (UTC)", format="HH:mm:ss"),
                "last_offset": "Last committed offset",
                "p95_latency_ms": st.column_config.NumberColumn("p95 latency (ms)", format="%d"),
                "row_error_events": st.column_config.NumberColumn("row_error events", format="%d"),
            },
        )

    # Errors and lifecycle
    left, right = st.columns([3, 2])
    with left, st.container(border=True):
        st.markdown(f"**:material/error: Errors** · {len(row_errors)} row · {len(channel_errors)} channel")
        errors = pd.concat([row_errors, channel_errors]).sort_values("ts", ascending=False)
        if errors.empty:
            st.success("No row or channel errors in this window.", icon=":material/check_circle:")
        else:
            st.dataframe(
                errors[["ts", "event_name", "channel", "error_code", "error_message", "error_offset", "error_type"]],
                hide_index=True,
                height=280,
                column_config={
                    "ts": st.column_config.DatetimeColumn("Time (UTC)", format="HH:mm:ss"),
                    "event_name": "Event",
                    "channel": "Channel",
                    "error_code": "Code",
                    "error_message": st.column_config.TextColumn("Message", width="large"),
                    "error_offset": "Offset to replay",
                    "error_type": "Type",
                },
            )
    with right, st.container(border=True):
        st.markdown("**:material/sync_alt: Channel lifecycle**")
        if lifecycle.empty:
            st.caption("No OPEN/DROP events in this window.")
        else:
            st.dataframe(
                lifecycle.sort_values("ts", ascending=False)[["ts", "channel", "lifecycle_type", "client_version"]],
                hide_index=True,
                height=280,
                column_config={
                    "ts": st.column_config.DatetimeColumn("Time (UTC)", format="HH:mm:ss"),
                    "channel": "Channel",
                    "lifecycle_type": "Operation",
                    "client_version": "Client",
                },
            )

    # The data being streamed
    with st.container(border=True):
        st.markdown("**:material/public: Latest satellite positions** (last 10 minutes of data)")
        positions = load_positions()
        if positions.empty:
            st.caption("No positions in the last 10 minutes; the tracker isn't running.")
        else:
            colors = {"ISS": "#29B5E8", "TIANGONG": "#FF9F36", "STARLINK": "#7D44CF"}
            sizes = {"ISS": 60000, "TIANGONG": 60000, "STARLINK": 15000}
            positions["color"] = positions.constellation.map(colors)
            positions["size"] = positions.constellation.map(sizes)
            st.map(positions, latitude="latitude", longitude="longitude", color="color", size="size", height=420)
            stations = positions[positions.constellation != "STARLINK"]
            st.dataframe(
                stations[["satellite_name", "event_ts", "latitude", "longitude", "altitude_km", "velocity_kms"]],
                hide_index=True,
                column_config={
                    "satellite_name": "Station",
                    "event_ts": st.column_config.DatetimeColumn("Position time", format="HH:mm:ss"),
                    "latitude": st.column_config.NumberColumn("Lat", format="%.3f"),
                    "longitude": st.column_config.NumberColumn("Lon", format="%.3f"),
                    "altitude_km": st.column_config.NumberColumn("Altitude (km)", format="%.1f"),
                    "velocity_kms": st.column_config.NumberColumn("Speed (km/s)", format="%.3f"),
                },
            )

    st.caption(f"Refreshed {pd.Timestamp.now():%H:%M:%S} · {len(events):,} events in window")


render_dashboard()

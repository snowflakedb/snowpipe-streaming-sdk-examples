# Satellite Tracker: Snowpipe Streaming event table demo

Streams live positions of the ISS, Tiangong and Starlink satellites into Snowflake with the
Snowpipe Streaming (high-performance) Python SDK, then shows the ingestion telemetry Snowflake
records in the event table: commits, latency, channel lifecycle, and row errors from
intentionally injected "glitches".

Positions are computed locally with SGP4 ([skyfield](https://rhodesmill.org/skyfield/)) from
[CelesTrak](https://celestrak.org) orbital elements, cached for 6 hours to respect CelesTrak's
download limits.

| Channel | Objects | Rows per second |
|---|---|---|
| `SAT_ISS` | ISS (NORAD 25544) | 1 |
| `SAT_TIANGONG` | Tiangong core module (NORAD 48274) | 1 |
| `SAT_STARLINK` | first N Starlink satellites (`--starlink-count`, default 200) | N |

## Setup

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
snow sql -f setup.sql        # database, schema, table, LOG_EVENT_LEVEL = INFO on the schema
```

`setup.sql` turns on event collection only for `SATELLITE_DEMO.TRACKER`. Events go to the
account's event table (`SNOWFLAKE.TELEMETRY.EVENTS` unless `EVENT_TABLE` is set).

Authentication uses key-pair (JWT): register the public key on the user
(`ALTER USER ... SET RSA_PUBLIC_KEY_2 = '...'`) and point `SAT_PRIVATE_KEY_FILE` at the private
key. PAT auth (`SAT_TOKEN_FILE`) also works, but Snowflake only accepts PATs for ingestion when the
user has a network policy.

## Run

```bash
./run.sh                                  # interactive
./run.sh --duration 60 --glitch iss:altitude:2 --glitch starlink:norad:3 --drop-channels-on-exit
```

`run.sh` has no connection defaults. Set `SAT_ACCOUNT`, `SAT_USER`, `SAT_URL`
(`https://<account_url>:443`), `SAT_ROLE` and `SAT_PRIVATE_KEY_FILE` first.

Interactive commands:

| Command | Effect | Event produced |
|---|---|---|
| `glitch iss altitude 3` | string in a FLOAT column | `row_error` 100071 |
| `glitch tiangong timestamp` | unparseable timestamp | `row_error` 100071 |
| `glitch starlink norad 5` | NULL in a NOT NULL column | `row_error` 100072 |
| `glitch <target>` | random mix | `row_error` |
| `status` | channel status from the SDK | — |
| `quit` | wait for the final commit, then close | `channel_lifecycle` (DROP with `--drop-channels-on-exit`) |

Restarting resumes each channel from its last committed offset token.

## Observe

`events.sql` contains the demo queries: event overview, throughput and error rate, p95 latency,
glitch details with the offset to replay from, channel lifecycle, and the latest station positions.
Telemetry usually appears within about a minute.

### Local dashboard

```bash
./dashboard.sh         # builds the UI and serves it on http://localhost:8501
./dashboard.sh --dev   # hot-reloading UI on http://localhost:5173 (API on :8501)
```

A React app (`dashboard-ui/`, Vite + Recharts + Leaflet) backed by a small FastAPI service (`api.py`)
that holds the Snowflake connection, so credentials never reach the browser. It reads the event table every 10 seconds (toggle "Live" off to freeze it) and shows:

- KPIs: rows ingested, rows rejected and error rate, p95 processing latency, active channels, channel errors
- rows committed per minute and server processing latency, per channel
- a channel health table (rows, rejects, last committed offset, p95 latency)
- row and channel errors with the offset to replay from, plus channel OPEN/DROP events
- a world map of the latest satellite positions from the target table

It connects with the same key-pair settings as `run.sh` (`SAT_*` variables in `dashboard.sh`). Without
`SAT_PRIVATE_KEY_FILE` it falls back to `SNOWFLAKE_DEFAULT_CONNECTION_NAME` from `connections.toml`.

Demo flow: start `./dashboard.sh`, start `./run.sh` in another terminal, then type `glitch iss altitude 3`
and watch the rejected-row count and error table update about a minute later.

## Clean up

```sql
DROP DATABASE SATELLITE_DEMO;
```

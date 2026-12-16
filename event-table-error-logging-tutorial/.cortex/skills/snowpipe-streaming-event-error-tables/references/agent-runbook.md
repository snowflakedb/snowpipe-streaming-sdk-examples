# Agent runbook

How to run the tutorial reliably. This is for the agent: keep it out of the lessons, and don't
narrate it to the customer unless something goes wrong.

Run every command from the `event-table-error-logging-tutorial/` directory.

## Target and variables

In Lesson 0, ask for the account identifier, account URL, user, role and warehouse. The scripts
have no defaults. Export these for every command that starts the tracker or the dashboard:
```bash
export SAT_ACCOUNT=<account> SAT_USER=<user> SAT_ROLE=<role> \
       SAT_URL=https://<account_url>:443 SAT_HOST=<account_url> \
       SAT_WAREHOUSE=<warehouse> SAT_PRIVATE_KEY_FILE=<path/to/rsa_key.p8> \
       SAT_DATABASE=SATELLITE_DEMO SAT_SCHEMA=TRACKER
```
The SDK import check for Lesson 1:
```bash
.venv/bin/python -c "import snowflake.ingest.streaming, skyfield; print('import ok')"
```

## Running SQL

Use the first option that works, and use the same one for the whole tutorial:
1. `sql_execute` with the customer's connection.
2. `snow sql -c <connection> -q "<statement>"`.
3. `scripts/run_sql.py`, with a PAT file (`SAT_TOKEN_FILE`) or a named connection. It runs
   statements one at a time and prints each with its result:
```bash
SAT_TOKEN_FILE=<path/to/pat_file> .venv/bin/python .cortex/skills/snowpipe-streaming-event-error-tables/scripts/run_sql.py \
  "ALTER SCHEMA SATELLITE_DEMO.TRACKER SET LOG_EVENT_LEVEL = INFO"
```

Rules:
- **One statement per lesson step**, shown with its result. Never run `setup.sql` or any other
  file as a shortcut: the lessons are the statements.
- Queries over the event table or the error table need a warehouse. `USE WAREHOUSE` in one
  `sql_execute` call doesn't carry over to the next. Put it in the same session, or set
  `SAT_WAREHOUSE` for `run_sql.py`.
- A 403, or "There was an error related to the SAML Identity Provider" (390190), means the
  connection is using SSO that can't complete here. Switch to option 3; don't retry the same one.
- Never print or paste token or key contents.

## Starting the tracker (Lesson 5)

The tracker reads `glitch ...` and `quit` commands on stdin. Feed it from a named pipe, held open
by a long-lived writer so the pipe can't close mid-tutorial. Launch both with `nohup` and
`disown` in a subshell, so they survive the end of the shell call. macOS has no `setsid`, and
plain background jobs are killed when a tool call times out.
```bash
rm -f /tmp/sat_cmd && mkfifo /tmp/sat_cmd && rm -f /tmp/sat_tracker.log
date -u "+%Y-%m-%d %H:%M:%S" > /tmp/sat_start            # the run start for every query
( nohup sh -c 'sleep 7200 > /tmp/sat_cmd' >/dev/null 2>&1 & disown )
( nohup sh -c 'cd <event-table-error-logging-tutorial dir> && <SAT_* exports> PYTHONUNBUFFERED=1 \
    ./run.sh --starlink-count 98 --drop-channels-on-exit < /tmp/sat_cmd > /tmp/sat_tracker.log 2>&1; \
    echo "exit=$?" >> /tmp/sat_tracker.log' >/dev/null 2>&1 & disown )
```
- `--starlink-count 98` gives 100 rows/s: ISS 1 + Tiangong 1 + 98 Starlink.
- `PYTHONUNBUFFERED=1` makes the log fill right away.
- The pipe holder (`sleep 7200`) must outlive the tutorial. When it exits, the pipe closes and the
  tracker quits.
- After about 20 seconds, check `/tmp/sat_tracker.log` for three `opened channel` lines, and that
  `ps aux | grep '[t]racker.py'` shows one process. If not, read the log and fix it before
  continuing.

Troubleshooting:
- `JWT token is invalid`: the public key isn't registered, the wrong slot was used, or the
  account or user is wrong.
- Table not found: `SAT_DATABASE` / `SAT_SCHEMA` don't match Lesson 2.
- A channel resuming at a non-zero offset means the table wasn't dropped in Lesson 2.

## Sending commands (Lesson 7, Lesson 10)

```bash
echo "glitch iss altitude 3"       > /tmp/sat_cmd
echo "glitch tiangong timestamp 2" > /tmp/sat_cmd
echo "glitch starlink norad 5"     > /tmp/sat_cmd
grep queued /tmp/sat_tracker.log
```
To stop in Lesson 10, send `quit`. It waits for the final commit, then drops the channels:
```bash
echo quit > /tmp/sat_cmd
# wait for "exit=0" in /tmp/sat_tracker.log, then:
pkill -f "sleep 7200"; pkill -f "uvicorn api:app"; rm -f /tmp/sat_cmd
```

## Starting the dashboard (Lesson 6)

```bash
( nohup sh -c "cd <event-table-error-logging-tutorial dir> && <SAT_* exports> SAT_SINCE='$(cat /tmp/sat_start)' \
    ./dashboard.sh > /tmp/sat_dashboard.log 2>&1" >/dev/null 2>&1 & disown )
```
- `SAT_SINCE` makes the dashboard show only events and positions from this run. Older events stay
  in the event table but never appear. The header shows "showing only events since <time> UTC".
- It needs Node/npm on first use, for `npm install` and `npm run build`. If `dashboard-ui/src`
  changed, rebuild with `cd dashboard-ui && npm run build`.
- Confirm `curl -s -o /dev/null -w '%{http_code}' http://localhost:8501/` returns 200, and that
  `/api/config` shows the right `since`, before asking the customer to open it.

## Time-zone rules

- Event table `timestamp`: TIMESTAMP_NTZ in UTC. Filter with `'<start>'::TIMESTAMP_NTZ` or
  `SYSDATE()`.
- Error table `timestamp`: TIMESTAMP_LTZ. Filter with `'<start> +0000'::TIMESTAMP_TZ`.
- Mixing these up shifts the window by the session's UTC offset, and earlier runs' events leak
  into the counts.

## If no events appear

- After about 3 minutes with nothing: check `LOG_EVENT_LEVEL` (query 3c) and the active event table
  (query 3a).
- The error table is empty after glitches: check that query 4b succeeds, and that the current role
  owns the table.
- "Error Table of '<table>' does not exist or not authorized" from a query that joins
  `ERROR_TABLE(<table>)` with `<table>` itself: query them separately (see `queries.md`, Lesson 9).
  The same message from `ERROR_TABLE()` alone means error logging is off, or the table was
  dropped.

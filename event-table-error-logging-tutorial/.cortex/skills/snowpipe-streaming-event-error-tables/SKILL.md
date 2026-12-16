---
name: snowpipe-streaming-event-error-tables
description: "Hands-on tutorial that teaches how event tables and error logging (error tables) work in Snowpipe Streaming: turning them on, reading ingestion telemetry from the event table, how bad rows are rejected, inspecting rejected rows in ERROR_TABLE(), and applying both to your own pipelines. The satellite-tracker example in this directory (ISS, Tiangong and Starlink positions at 100 rows/sec) is the worked example. The agent runs each lesson and pauses. Use when: learning or teaching Snowpipe Streaming event tables, error tables or error logging, streaming observability, or handling bad rows in streaming ingestion. Triggers: learn event tables, learn error tables, error logging tutorial, Snowpipe Streaming monitoring tutorial, streaming error handling, satellite tracker."
---

# Snowpipe Streaming: event tables and error logging, hands on

This tutorial teaches two Snowflake features for **Snowpipe Streaming** (high-performance
architecture):

- **Event tables:** how Snowflake records what happens during ingestion (commits, row counts,
  rejected rows, latency, channel activity), and how to query it.
- **Error logging (error tables):** how Snowflake keeps rows it rejects, and how to inspect them.

The satellite tracker in this directory is the **worked example**. It's a small app that streams
live satellite positions, so there's real data to watch and to break on purpose. The lessons are
about the features. The example is only there to make them concrete.

The agent runs each command, but the goal is that the customer understands every step and can
apply it to their own pipelines.

Before running anything, read `references/agent-runbook.md`. It covers how to run commands
reliably: connection fallback, background processes, time-zone rules and the reset. Keep that
plumbing out of the lessons. The SQL for every lesson is in `references/queries.md`.

## Rules for the agent

- **Run every lesson, in order. Never skip one, merge two, or run ahead.** If a lesson already
  happened in an earlier session, run it again anyway; the statements are idempotent.
- **One lesson per message**, using the lesson format below. Then stop at the checkpoint.
- **Run SQL one statement at a time** and show each statement with its result. Never run a SQL
  file (for example `setup.sql`) as a shortcut. The statements are the lesson.
- **Lead with the feature, then the example.** In every concept, explain how the feature works in
  general first, then show what it means in the satellite tracker.
- **Show real output.** Every "What you should see" gets the actual result next to it, with ✓ or ✗.
  If something is ✗, say so plainly, explain it, and fix it before moving on.
- **At each checkpoint, wait** for the customer to say they're ready. Use `ask_user_question` with
  options like "Continue", "Explain more", "Show me that again". If they ask a question, answer it
  in terms of the feature, then return to the checkpoint.
- Keep explanations short and concrete. Use this run's real names and numbers, not placeholders.

## Lesson format

Present every lesson with exactly these parts, in this order:

```
## Lesson N · <title, naming the feature>

**What you'll learn:** one sentence about the feature.

**How it works:** 2–4 sentences explaining the feature in general, in plain language.

**In our example:** 1–3 sentences on how it shows up in the satellite tracker.

**Try it:** the exact command or SQL, in a code block, followed by
"Running this now…" and the actual output.

**What you should see:** a fixed-width expected-vs-actual table, with ✓ or ✗ per row.

**Why it matters:** one sentence on using this in your own pipelines.

✋ **Checkpoint:** a one-line recap, then ask whether to continue.
```

## Lessons

The lessons come in four parts:

```
Part 1  Concepts and the example      Lessons 0–2
Part 2  Turn the features on          Lessons 3–4
Part 3  See them work                 Lessons 5–9
Part 4  Adopt and clean up            Lessons 10–11
```

### Part 1 · Concepts and the example

#### Lesson 0 · How Snowpipe Streaming reports what happens to your data

**What you'll learn:** where Snowflake records ingestion activity, and where rejected rows go.

**How it works:** a Snowpipe Streaming client sends rows over **channels**. A channel is one
ordered stream into a table, tracked by an **offset token**. Snowflake validates and commits the
rows on the server. Two features make that server side visible:
- The **event table** receives telemetry events about ingestion. You don't write to it; Snowflake
  does, once collection is turned on.
- The **error table** belongs to a target table. When error logging is on, rows Snowflake can't
  load are kept there, raw, instead of being dropped.

**In our example:** show this diagram.
```
 satellite tracker (SGP4)                     Snowflake
 ISS, Tiangong, 98 Starlink
        │  100 rows/s
        ▼
 Python SDK ──► 3 channels ──► SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS
                SAT_ISS             │  good rows land here
                SAT_TIANGONG        │
                SAT_STARLINK        ├──► event table   commit, latency, row_error,
                                    │                  channel_lifecycle, channel_error
                                    └──► error table   ERROR_TABLE(SATELLITE_POSITIONS)
                                                       every rejected row, raw
```
Each satellite group gets its own channel, so telemetry can be compared channel by channel.

**Try it:** nothing to run yet. Confirm the target account, user, role and warehouse (see the
runbook).

**What you should see:** the target settings, confirmed by the customer.

**Why it matters:** these are the same pieces in any streaming pipeline: your client, your table,
and the two features watching it.

✋ Checkpoint.

#### Lesson 1 · Set up the example: environment and authentication

**What you'll learn:** how a Snowpipe Streaming client authenticates.

**How it works:** the SDK signs in with a **key pair** (JWT). The private key stays on the client,
and the public key is registered on the Snowflake user. A PAT also works, but Snowflake only
accepts PATs for ingestion when the user has a network policy.

**In our example:** the tracker is a Python app that uses the `snowpipe-streaming` SDK. It reads
the key path from `SAT_PRIVATE_KEY_FILE`.

**Try it** (one at a time, showing each):
1. `python3 --version`, then create `.venv` and `pip install -r requirements.txt` if needed.
2. The SDK import check from the runbook.
3. `DESC USER <user>` to see whether a public key is registered (`RSA_PUBLIC_KEY_FP`,
   `RSA_PUBLIC_KEY_2_FP`).
4. If there's no usable key, generate one and register it. Show the exact `ALTER USER` statement
   and get approval before running it, since it can replace an existing key.

**What you should see:** Python 3.9+, `import ok`, and a registered key fingerprint.

**Why it matters:** your own ingest clients authenticate the same way.

✋ Checkpoint.

#### Lesson 2 · Set up the example: the target table

**What you'll learn:** how a table's columns and constraints decide which streamed rows get
rejected.

**How it works:** Snowpipe Streaming validates every row against the target table. A value that
can't be converted to the column's type, or a NULL in a NOT NULL column, makes that row fail. The
table's definition is therefore your first line of data quality.

**In our example:** start clean. First drop the table from any earlier run: this also drops its
error table and resets every channel's offset to 0. Then create it. Point out:
- the four NOT NULL columns: `NORAD_ID`, `SATELLITE_NAME`, `CONSTELLATION`, `EVENT_TS`
- the FLOAT and TIMESTAMP columns

Those are exactly what the bad rows in Lesson 7 will break.

**Try it:** queries 2a–2d from `references/queries.md`, one at a time: drop, create database,
create schema, create table. Then `DESC TABLE` to show the columns.

**What you should see:**
```
step                 expected
DROP TABLE           dropped (or "does not exist" on a first run)
CREATE DATABASE      created or already exists
CREATE SCHEMA        created or already exists
CREATE TABLE         created
DESC TABLE           9 columns, 4 NOT NULL
```

**Why it matters:** in your own pipelines, the table's types and constraints define what counts as
a bad row.

✋ Checkpoint.

### Part 2 · Turn the features on

#### Lesson 3 · Event tables: turn on Snowpipe Streaming telemetry

**What you'll learn:** how to make Snowflake record Snowpipe Streaming events, and where they go.

**How it works:**
- Every account has an **active event table**, by default `SNOWFLAKE.TELEMETRY.EVENTS`. A database
  can have its own, and that takes precedence over the account's.
- Having an event table doesn't turn collection on. The **`LOG_EVENT_LEVEL`** parameter does, and
  it defaults to `OFF`.
- Set it on the schema that holds your target tables. A schema without its own setting inherits
  the database's, and a database inherits the account's.
- The levels:
  - `INFO` records all five event types: `commit`, `latency`, `row_error`, `channel_lifecycle`
    and `channel_error`.
  - `ERROR` records only `row_error` and `channel_error`.
  - `OFF` records nothing.
- Ingestion works the same either way, and nothing in the client changes.
- Collection isn't backfilled: only ingestion after you turn it on produces events.

**In our example:** we set `INFO` on `SATELLITE_DEMO.TRACKER`, so every channel writing to
`SATELLITE_POSITIONS` reports all five event types.

**Try it:** queries 3a–3c, one at a time:
- 3a: find the active event table.
- 3b: `ALTER SCHEMA SATELLITE_DEMO.TRACKER SET LOG_EVENT_LEVEL = INFO;`
- 3c: confirm the setting.

**What you should see:**
```
check                      expected
active event table         SNOWFLAKE.TELEMETRY.EVENTS (or the account's own)
ALTER SCHEMA               Statement executed successfully
LOG_EVENT_LEVEL on schema  INFO   (default OFF)
```

**Why it matters:** one statement per schema gives you ingestion monitoring in SQL, with no metrics
code in your clients.

✋ Checkpoint.

#### Lesson 4 · Error logging: keep rejected rows instead of dropping them

**What you'll learn:** how to make Snowflake keep every row it rejects, and how to read them.

**How it works:**
- Error logging is a **table property**. With `ERROR_LOGGING = TRUE`, rows Snowflake can't load
  are written to the table's **error table**.
- Each rejected row keeps its original payload (`ERROR_DATA`), plus the failing column, the error
  code, the channel and the offset range (`ERROR_METADATA`).
- You read it with `ERROR_TABLE(<table>)`. Only the table's owner can read it.
- A channel's committed offset keeps advancing even when rows in a batch are rejected. Without
  an error table, those rows are simply gone.
- Setting `ERROR_LOGGING = FALSE` later **drops the error table and its data**. It's not a pause.

**In our example:** we turn it on for `SATELLITE_POSITIONS`, so the bad rows in Lesson 7 will be
waiting in `ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS)`.

**Try it:** queries 4-pre, 4a and 4b, one at a time:
- 4-pre: `SELECT COUNT(*) FROM ERROR_TABLE(SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS);`
  This runs **before** error logging is on, and it should **fail**: a new table has no error
  table. Show the error, and explain that any row rejected before this point would be lost.
- 4a: `ALTER TABLE SATELLITE_DEMO.TRACKER.SATELLITE_POSITIONS SET ERROR_LOGGING = TRUE;`
- 4b: the same `SELECT COUNT(*) FROM ERROR_TABLE(...)` again, which now succeeds and returns 0.

**What you should see:**
```
check                     expected
ERROR_TABLE() before 4a   fails: no error table yet
ALTER TABLE               Statement executed successfully
ERROR_TABLE() after 4a    0   (readable, and empty after the reset)
```
End the lesson with the setup summary:
```
feature        statement                                    result
event table    ALTER SCHEMA ... SET LOG_EVENT_LEVEL = INFO  INFO               ✓/✗
error table    ALTER TABLE ... SET ERROR_LOGGING = TRUE     readable, 0 rows   ✓/✗
```

**Why it matters:** with these two statements, nothing your pipeline streams is lost silently, and
every rejection is visible. Turn error logging on **before** you start streaming.

✋ Checkpoint.

### Part 3 · See them work

#### Lesson 5 · Stream data into the table

**What you'll learn:** what a healthy stream looks like from the client side: channels and offsets.

**How it works:** a client opens a channel, sends rows, and each committed batch moves the
channel's **offset token** forward. After a restart, a channel resumes from its last committed
offset, so nothing is lost or duplicated.

**In our example:** announce it first:
> We're now sending **100 records per second**: the ISS, the Tiangong station and 98 Starlink
> satellites, one position each per second, across three channels (`SAT_ISS`, `SAT_TIANGONG`,
> `SAT_STARLINK`). This first stretch is clean data only.

Because Lesson 2 dropped the table, every channel starts at offset 0.

**Try it:** start the tracker as described in the runbook, and record the start time (UTC). Show
the three `opened channel ... (resume offset 0)` lines from its log. Then run query 5a.

**What you should see:**
```
check                       expected
channels opened             3
resume offset per channel   0 / 0 / 0
rows queryable in table     yes, within seconds (query 5a)
```

**Why it matters:** offsets are how your own clients resume and replay safely.

✋ Checkpoint.

#### Lesson 6 · Event tables: read ingestion telemetry

**What you'll learn:** how a Snowpipe Streaming event is structured, and how to query it.

**How it works:** each event row carries its information in four columns:
- `SCOPE`: which service produced it. Snowpipe Streaming is `snow.snowpipe.streaming`.
- `RECORD`: the event name, such as `commit`, and its severity.
- `RESOURCE_ATTRIBUTES`: which database, schema and table it's about.
- `VALUE`: the event's fields, such as `channel_name`, `row_count`, `error_count` and
  `total_latency_ms`.

Telemetry lands about a minute after the ingestion it describes.

**In our example:** wait about 90 seconds after the start. Every query filters to this run's start
time, so earlier runs don't show up.

**Try it:**
1. Show query 6A and explain it line by line, mapping each filter to the columns above: the
   `scope` filter, the `resource_attributes` filter for this table, the `commit` event, and the
   run-start filter. Then run it.
2. Run query 6B (active channels).
3. Start the dashboard (runbook), filtered to this run. Ask the customer to open
   http://localhost:8501. Explain that every card on it comes from these same event-table queries.
4. **Show that the dashboard is just a UI.** The data lives in the event table, which is an
   ordinary Snowflake table. Run queries 6C–6F, one at a time, each answering something the
   dashboard doesn't show:
   - 6C throughput per minute
   - 6D latency percentiles
   - 6E channel inventory, with the client SDK version and staleness
   - 6F reconciling telemetry against the target table with a join
   Close by naming what else works on it: views, Snowflake alerts and tasks, Streamlit, notebooks,
   any BI tool, row access policies, and sharing it like any other table.

**What you should see:**
```
check                       expected
SAT_ISS rows/s              ~1
SAT_TIANGONG rows/s         ~1
SAT_STARLINK rows/s         ~98
rejected rows               0 / 0 / 0
active channels             3
dashboard                   same numbers, "showing only events since <start> UTC"
queries 6C–6F               each returns rows for this run; 6F gap is small and positive
```

**Why it matters:** you monitor your own pipelines the same way, with plain SQL or any BI tool over
the event table.

✋ Checkpoint: the customer must have the dashboard open before Lesson 7.

#### Lesson 7 · How Snowpipe Streaming handles bad rows

**What you'll learn:** what makes a streamed row fail, and what happens to the rest of its batch.

**How it works:** Snowflake validates each row on its own. A row that fails is **rejected**, and the
good rows in the same batch still load. Ingestion doesn't stop and the channel stays open. Common
causes:
- a value that can't be converted to the column's type
- a badly formatted date or timestamp
- a NULL in a NOT NULL column

Real pipelines hit all three, through sensor faults, schema drift and upstream bugs.

**In our example:** we send 10 corrupted rows, mixed into normal batches:
```
channel       rows  corruption                     breaks             expected error
SAT_ISS         3   ALTITUDE_KM = "SENSOR_FAULT"   FLOAT column       100071 cast failure
SAT_TIANGONG    2   EVENT_TS = "not-a-timestamp"   TIMESTAMP column   100071 cast failure
SAT_STARLINK    5   NORAD_ID = null                NOT NULL column    100072 NULL not allowed
```

**Try it:** say what you're sending ("Sending 3 ISS altitude faults, 2 Tiangong bad timestamps and
5 Starlink null NORAD_IDs"), record the UTC time, then send the three `glitch` commands (runbook).
Show the three `queued ... glitch(es)` lines.

**What you should see:**
```
check                         expected   actual
ISS glitches queued              3        <n>   ✓/✗
Tiangong glitches queued         2        <n>   ✓/✗
Starlink glitches queued         5        <n>   ✓/✗
tracker still streaming         yes      <y/n>  ✓/✗
```

**Why it matters:** a few bad rows won't stall your pipeline. The next two lessons show how you find
them.

✋ Checkpoint.

#### Lesson 8 · Event tables: detect rejected rows

**What you'll learn:** how the event table tells you that rows were rejected, how many, why, and
where in the stream.

**How it works:**
- When rows are rejected, the batch's `commit` event reports them in `error_count`.
- A `row_error` event records the error code, a message, and the batch's offset token, which is
  where to replay from.
- One `row_error` event can cover several rows, so count rejected rows with `error_count`, not by
  counting events.

**In our example:** wait about 60–90 seconds after the glitch time. The counts should match exactly
what we injected.

**Try it:** run queries 6A, 6B and 8C, one at a time. Ask the customer to check the dashboard's
**rows rejected** card.

**What you should see:**
```
check                                expected        actual
SAT_ISS rejected rows                    3             <n>     ✓/✗
SAT_TIANGONG rejected rows               2             <n>     ✓/✗
SAT_STARLINK rejected rows               5             <n>     ✓/✗
error code on ISS / Tiangong           100071          <code>  ✓/✗
error code on Starlink                 100072          <code>  ✓/✗
active channels                          3             <n>     ✓/✗
total throughput                     ~100 rows/s       <n>     ✓/✗
first row_error after glitch time    < 2 min           <secs>  ✓/✗
dashboard rows rejected (customer)      10             <n>     ✓/✗
```
Also show the replay offset for each channel from query 8C.

**Why it matters:** alert on `error_count` in your own pipelines, and use the offset to find the
exact batch.

✋ Checkpoint.

#### Lesson 9 · Error tables: inspect rejected rows

**What you'll learn:** how to read rejected rows exactly as they were sent.

**How it works:**
- The event table tells you *that* rows failed. The error table shows *which* rows and *why*.
- `ERROR_DATA` holds the original payload.
- `ERROR_METADATA` holds the failing column (`error_source`), the error message, the channel, and
  the offset range (`offset_token_lower_bound` / `upper_bound`).

**In our example:** the 10 rows from Lesson 7 should all be there, each with its bad value.

**Try it:**
1. Run query 9D and show the **raw** `ERROR_DATA` values, unparsed. Remove only the CSV
   quote-escaping. Point to the bad value in each.
2. Run query 9E, the parsed view, and walk through one row's `ERROR_METADATA` fields.

**What you should see:**
```
check                                expected                       actual
rows in error table                    10                            <n>    ✓/✗
ISS: failing column / bad value      ALTITUDE_KM / "SENSOR_FAULT"   <...>  ✓/✗
Tiangong: failing column / value     EVENT_TS / "not-a-timestamp"   <...>  ✓/✗
Starlink: failing column / value     NORAD_ID / null                <...>  ✓/✗
raw payload has every field            9 of 9                        <n>    ✓/✗
GLITCH_TYPE set on every row           yes                          <y/n>  ✓/✗
```

**Why it matters:** with the raw payload you can fix bad data at its source in your own pipelines,
not only know that it failed.

✋ Checkpoint.

### Part 4 · Adopt and clean up

#### Lesson 10 · Apply event tables and error logging to your own pipelines

**What you'll learn:** the exact steps to adopt both features.

**How it works and try it:** stop the tracker (runbook), then post the summary from this run's real
numbers:
```
SUMMARY
setup       LOG_EVENT_LEVEL = INFO on the schema           (event table)
            ERROR_LOGGING = TRUE on the table              (error table)
streamed    <total> rows, ~100 rows/s, 3 channels
glitches    ISS 3 (SENSOR_FAULT)  Tiangong 2 (bad timestamp)  Starlink 5 (null NORAD_ID)
caught      rejected 3 / 2 / 5, codes 100071 / 100071 / 100072, first event after <n> s
kept        10 of 10 raw rows in the error table, all fields, failing column recorded
good rows   still flowing, none lost
```
Then the adoption checklist, with their own names if they give them:
```sql
-- 1. Turn on the event table for the schema that holds your streaming targets
ALTER SCHEMA <db>.<schema> SET LOG_EVENT_LEVEL = INFO;     -- or ERROR for errors only
-- 2. Turn on error logging for each target table
ALTER TABLE <db>.<schema>.<table> SET ERROR_LOGGING = TRUE;
-- 3. Monitor: query 6A with your names, in SQL or any BI tool
-- 4. Inspect: SELECT * FROM ERROR_TABLE(<db>.<schema>.<table>);   (query 9E with your names)
```
Remind them:
- Only the table owner can read the error table.
- If the account or database has a custom event table, query that one.
- `events.sql` in the example has more queries, such as latency.

✋ Checkpoint.

#### Lesson 11 · Clean up (optional)

**What you'll learn:** what each cleanup statement removes.

**How it works:**
- `DROP TABLE` removes the table **and** its error table.
- `ALTER TABLE ... SET ERROR_LOGGING = FALSE` drops only the error table and its data.
- Event-table rows stay in the account's event table. Don't delete from the shared default one,
  because other teams' telemetry is there too.

**In our example:** `DROP DATABASE SATELLITE_DEMO` removes everything the tutorial created.

**Try it:** only if the customer asks, and after confirming (✋):
```sql
DROP DATABASE SATELLITE_DEMO;
```
Optionally unset `RSA_PUBLIC_KEY_2` if the key was created only for this tutorial.

## Output

By the end, the customer:
- knows how the event table and error logging work in Snowpipe Streaming, and has turned each on
  with one statement
- has read live ingestion telemetry from the event table
- has seen bad rows rejected exactly, per channel, with error codes and replay offsets, while good
  rows kept flowing
- has read the rejected rows raw in the error table, with the failing column and value
- has a checklist for applying both features to their own pipelines

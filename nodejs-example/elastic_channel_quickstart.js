"use strict";

const { randomUUID } = require("node:crypto");
const { createTableClient } = require("snowpipe-streaming");

// Replace these with your target table. Authentication lives in profile.json.
const DATABASE = "MY_DATABASE";
const SCHEMA = "MY_SCHEMA";
const TABLE = "MY_TABLE";
const ROW_COUNT = 10;

// Load the profile, append sample rows, confirm them through handlers, and close.
async function main() {
  // Table clients use the default streaming pipe; no CREATE PIPE is needed.
  const client = await createTableClient({
    clientName: `quickstart-${randomUUID()}`,
    dbName: DATABASE,
    schemaName: SCHEMA,
    tableName: TABLE,
    profilePath: "profile.json",
  });
  const pending = new Map();
  const failed = new Map();
  let submitted = false;
  let markDone;
  const allReported = new Promise((resolve) => { markDone = resolve; });
  try {
    // Snowflake manages the Elastic channel; no application channel name is needed.
    const channel = await client.getElasticChannel();
    // Register handlers before appending so every append is reported to one of them.
    channel.setSuccessHandler((detail) => {
      for (const eventId of detail.appendTokens) {
        // Durably acknowledged (not yet queryable). Release any local state for this row.
        pending.delete(eventId);
      }
      if (submitted && pending.size === 0) markDone();
    });
    channel.setErrorHandler((detail) => {
      for (const eventId of detail.appendTokens) {
        // Keep the row and its error for recovery. Don't retry from the handler.
        const row = pending.get(eventId);
        pending.delete(eventId);
        failed.set(eventId, { row, error: detail.error });
      }
      if (submitted && pending.size === 0) markDone();
    });

    for (let eventId = 1; eventId <= ROW_COUNT; eventId++) {
      // Replace sample values with source data; keys match target columns.
      const row = { C1: eventId, C2: String(eventId) };
      pending.set(eventId, row); // Track the row before a callback can arrive.
      // The append token is returned in the handler and stays in memory until then,
      // so keep it small (or pass the row itself if you want it back on failure).
      channel.appendRow(row, eventId);
    }
    submitted = true;
    if (pending.size === 0) markDone();

    // Wait until a handler has reported every row. A slow ack is not a failed append.
    await allReported;
    if (failed.size > 0) {
      for (const [eventId, { error }] of failed) {
        console.error(`Append ${eventId} failed:`, error);
      }
      throw new Error(`${failed.size} appends reported failure.`);
    }
    console.log(`Durably acknowledged ${ROW_COUNT} rows. Check table contents separately.`);
  } finally {
    // Always release resources; keep unconfirmed source events recoverable on failure.
    await client.close({ waitForFlush: false });
  }
}

// Native SDK callbacks alone may not keep Node's event loop alive during ingestion.
const keepAlive = setInterval(() => {}, 1000);
main().catch((error) => { console.error(error); process.exitCode = 1; })
  .finally(() => clearInterval(keepAlive));

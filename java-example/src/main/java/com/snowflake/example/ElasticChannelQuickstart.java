package com.snowflake.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClientFactory;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestElasticChannel;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

/** Send ten rows through an Elastic channel and confirm them with callbacks. */
public class ElasticChannelQuickstart {
    // Replace these with your existing table. Authentication lives in profile.json.
    private static final String DATABASE = "MY_DATABASE";
    private static final String SCHEMA = "MY_SCHEMA";
    private static final String TABLE = "MY_TABLE";
    private static final int ROW_COUNT = 10;

    /** Load profile.json, append sample rows, confirm them through handlers, and close. */
    public static void main(String[] args) throws Exception {
        // Load SDK connection properties without embedding credentials in this example.
        Properties properties = new Properties();
        JsonNode profile = new ObjectMapper().readTree(Paths.get("profile.json").toFile());
        profile.fields().forEachRemaining(entry ->
                properties.put(entry.getKey(), entry.getValue().asText()));
        // The table client uses the default streaming pipe; no CREATE PIPE is needed.
        SnowflakeStreamingIngestClient client = SnowflakeStreamingIngestClientFactory.tableBuilder(
                "quickstart-" + UUID.randomUUID(), DATABASE, SCHEMA, TABLE)
                .setProperties(properties).build();
        Map<Integer, Map<String, Object>> pending = new ConcurrentHashMap<>();
        Map<Integer, Map.Entry<Map<String, Object>, SFException>> failed = new ConcurrentHashMap<>();
        CountDownLatch remaining = new CountDownLatch(ROW_COUNT);
        try {
            // Snowflake manages the Elastic channel; no application channel name is needed.
            SnowflakeStreamingIngestElasticChannel channel = client.getElasticChannel();
            // Register handlers before appending so every append is reported to one of them.
            channel.setSuccessHandler(detail -> {
                for (Object token : detail.getAppendTokens()) {
                    // Durably acknowledged (not yet queryable). Release any local state for this row.
                    pending.remove((Integer) token);
                    remaining.countDown();
                }
            });
            channel.setErrorHandler(detail -> {
                for (Object token : detail.getAppendTokens()) {
                    Integer eventId = (Integer) token;
                    // Move the failed row out of pending with its error for recovery. Don't retry here.
                    Map<String, Object> row = pending.remove(eventId);
                    failed.put(eventId, Map.entry(row != null ? row : Map.of(), detail.getError()));
                    remaining.countDown();
                }
            });
            for (int eventId = 1; eventId <= ROW_COUNT; eventId++) {
                // Replace sample values with source data; keys match target columns.
                Map<String, Object> row = Map.of("C1", eventId, "C2", String.valueOf(eventId));
                pending.put(eventId, row); // Track the row before a callback can arrive.
                // The append token is returned in the handler and stays in memory until then,
                // so keep it small (or pass the row itself if you want it back on failure).
                channel.appendRow(row, eventId);
            }
            // Wait until a handler has reported every row. A slow ack is not a failed append.
            remaining.await();
            if (!failed.isEmpty()) {
                failed.forEach((eventId, entry) ->
                        System.err.println("Append " + eventId + " failed: " + entry.getValue()));
                throw new RuntimeException(failed.size() + " appends reported failure.");
            }
            System.out.println("Durably acknowledged " + ROW_COUNT + " rows. Check table contents separately.");
        } finally {
            // Always release resources; retain unconfirmed source data if an append failed.
            client.close(false, Duration.ZERO).get();
        }
    }
}

"""Send ten rows through an Elastic channel and confirm them with callbacks."""

from threading import Condition
import uuid

from snowflake.ingest.streaming import StreamingIngestClient

# Replace these with your existing target table. Authentication lives in profile.json.
DATABASE = "MY_DATABASE"
SCHEMA = "MY_SCHEMA"
TABLE = "MY_TABLE"
ROW_COUNT = 10


def main():
    """Load profile.json, append sample rows, confirm them through handlers, and close."""
    # The table client uses the default streaming pipe; no CREATE PIPE is needed.
    client = StreamingIngestClient.from_table(
        client_name=f"quickstart-{uuid.uuid4()}",
        db_name=DATABASE,
        schema_name=SCHEMA,
        table_name=TABLE,
        profile_json="profile.json",
    )
    changed = Condition()
    pending = {}
    failed = {}
    submitted = False

    def on_success(detail):
        with changed:
            for event_id in detail.append_tokens:
                # Durably acknowledged (not yet queryable). Release any local state for this row.
                del pending[event_id]
            if submitted and not pending:
                changed.notify()

    def on_error(detail):
        with changed:
            for event_id in detail.append_tokens:
                # Keep the row and its error for recovery. Don't retry from the handler.
                failed[event_id] = (pending.pop(event_id), detail.error)
            if submitted and not pending:
                changed.notify()

    try:
        # Elastic channels are managed by Snowflake, so there is no channel name to choose.
        channel = client.get_elastic_channel()
        # Register handlers before appending so every append is reported to one of them.
        channel.set_success_handler(on_success)
        channel.set_error_handler(on_error)

        for event_id in range(1, ROW_COUNT + 1):
            # Replace sample values with source data; keys match the target columns.
            row = {"C1": event_id, "C2": str(event_id)}
            with changed:
                pending[event_id] = row  # Track the row before a callback can arrive.
            # The append token is returned in the handler and stays in memory until then,
            # so keep it small (or pass the row itself if you want it back on failure).
            channel.append_row(row, event_id)

        # Wait until a handler has reported every row. A slow ack is not a failed append.
        with changed:
            submitted = True
            changed.wait_for(lambda: not pending)

        if failed:
            for event_id, (_, error) in failed.items():
                print(f"Append {event_id} failed: {error}")
            raise RuntimeError(f"{len(failed)} appends reported failure.")

        print(f"Durably acknowledged {ROW_COUNT} rows. Check table contents separately.")
    finally:
        # Always release resources. On failure, retain unconfirmed source data for recovery.
        client.close(wait_for_flush=False)


if __name__ == "__main__":
    main()

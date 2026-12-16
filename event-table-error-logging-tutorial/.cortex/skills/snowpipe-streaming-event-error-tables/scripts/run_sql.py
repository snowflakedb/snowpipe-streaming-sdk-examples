#!/usr/bin/env python3
"""Run SQL statements one at a time against Snowflake and print each statement with its result.

Fallback for when `sql_execute` and `snow sql` can't connect. Auth comes from environment
variables, and secrets are never printed:
  SAT_ACCOUNT, SAT_HOST, SAT_USER, SAT_ROLE, SAT_WAREHOUSE  connection target
  SAT_TOKEN_FILE                                            path to a PAT file (preferred), or
  SNOWFLAKE_DEFAULT_CONNECTION_NAME                         a connections.toml entry

Usage: run_sql.py "<statement>" ["<statement>" ...]
"""
import os
import sys
from pathlib import Path

import snowflake.connector


def connect():
    token_file = os.environ.get("SAT_TOKEN_FILE")
    common = {"role": os.environ.get("SAT_ROLE"), "warehouse": os.environ.get("SAT_WAREHOUSE")}
    if token_file:
        return snowflake.connector.connect(
            account=os.environ["SAT_ACCOUNT"], host=os.environ.get("SAT_HOST"),
            user=os.environ["SAT_USER"], authenticator="PROGRAMMATIC_ACCESS_TOKEN",
            token=Path(token_file).expanduser().read_text().strip(), **common)
    return snowflake.connector.connect(
        connection_name=os.environ.get("SNOWFLAKE_DEFAULT_CONNECTION_NAME"), **common)


def main(statements):
    conn = connect()
    try:
        cur = conn.cursor()
        for sql in statements:
            print(f">> {' '.join(sql.split())}")
            cur.execute(sql)
            if cur.description:
                print("   " + " | ".join(c[0] for c in cur.description))
                for row in cur.fetchall():
                    print("   " + " | ".join("NULL" if v is None else str(v) for v in row))
            print()
    finally:
        conn.close()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])

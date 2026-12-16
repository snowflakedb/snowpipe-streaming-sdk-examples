#!/usr/bin/env bash
# Runs the satellite tracker with key-pair (JWT) auth. Set the connection through SAT_*
# environment variables; there are no account defaults. The private key is read at runtime
# and never copied into a profile. PAT auth (SAT_TOKEN_FILE) also works, but Snowflake only
# accepts PATs for ingestion when the user has a network policy.
#   export SAT_ACCOUNT=<account> SAT_USER=<user> SAT_URL=https://<account_url>:443 \
#          SAT_ROLE=<role> SAT_PRIVATE_KEY_FILE=<path/to/rsa_key.p8>
# Any extra arguments are passed through, e.g. ./run.sh --duration 60 --glitch iss:altitude:3
set -euo pipefail
cd "$(dirname "$0")"

: "${SAT_ACCOUNT:?set SAT_ACCOUNT to your account identifier}"
: "${SAT_USER:?set SAT_USER}"
: "${SAT_URL:?set SAT_URL, e.g. https://<account_url>:443}"
: "${SAT_ROLE:?set SAT_ROLE}"
if [ -z "${SAT_PRIVATE_KEY_FILE:-}" ] && [ -z "${SAT_TOKEN_FILE:-}" ]; then
  echo "set SAT_PRIVATE_KEY_FILE (or SAT_TOKEN_FILE)" >&2; exit 1
fi
export SAT_DATABASE="${SAT_DATABASE:-SATELLITE_DEMO}"
export SAT_SCHEMA="${SAT_SCHEMA:-TRACKER}"

exec .venv/bin/python tracker.py "$@"

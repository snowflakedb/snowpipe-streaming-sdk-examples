#!/usr/bin/env bash
# Launches the local Snowpipe Streaming monitoring dashboard (React UI + FastAPI backend).
# Connection comes from SAT_* environment variables; there are no account defaults.
# Optional: SAT_SINCE='YYYY-MM-DD HH:MM:SS' (UTC) shows only events and positions from that run start.
# Key-pair auth: set SAT_ACCOUNT, SAT_HOST, SAT_USER, SAT_ROLE, SAT_WAREHOUSE, SAT_PRIVATE_KEY_FILE.
# Without SAT_PRIVATE_KEY_FILE it uses SNOWFLAKE_DEFAULT_CONNECTION_NAME from connections.toml.
#   ./dashboard.sh         build the UI if needed and serve everything on http://localhost:8501
#   ./dashboard.sh --dev   API on :8501 plus the Vite dev server (hot reload) on http://localhost:5173
set -euo pipefail
cd "$(dirname "$0")"

if [ -n "${SAT_PRIVATE_KEY_FILE:-}" ]; then
  : "${SAT_ACCOUNT:?set SAT_ACCOUNT}"
  : "${SAT_USER:?set SAT_USER}"
fi
export SAT_DATABASE="${SAT_DATABASE:-SATELLITE_DEMO}"
export SAT_SCHEMA="${SAT_SCHEMA:-TRACKER}"
PORT="${PORT:-8501}"

[ -d dashboard-ui/node_modules ] || (cd dashboard-ui && npm install --no-audit --no-fund)

if [ "${1:-}" = "--dev" ]; then
  .venv/bin/python -m uvicorn api:app --port "$PORT" &
  trap 'kill $! 2>/dev/null' EXIT
  cd dashboard-ui && API_PORT="$PORT" npm run dev
else
  [ -d dashboard-ui/dist ] || (cd dashboard-ui && npm run build)
  exec .venv/bin/python -m uvicorn api:app --port "$PORT"
fi

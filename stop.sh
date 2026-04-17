#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

HTTP_PORT="${HTTP_PORT:-8080}"

# Kill the Go service listening on the configured port
if lsof -ti:"$HTTP_PORT" >/dev/null 2>&1; then
  echo "[stop.sh] Killing service on port ${HTTP_PORT}..."
  lsof -ti:"$HTTP_PORT" | xargs kill -9
else
  echo "[stop.sh] No service running on port ${HTTP_PORT}."
fi

echo "[stop.sh] Stopping docker containers..."
docker compose down
echo "[stop.sh] Done."

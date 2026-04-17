#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

MYSQL_DSN="${MYSQL_DSN:-root:root@tcp(localhost:3306)/calcengine?parseTime=true}"
CLICKHOUSE_DSN="${CLICKHOUSE_DSN:-clickhouse://default:clickhouse@localhost:9000/default}"
DEBOUNCE_DELAY="${DEBOUNCE_DELAY:-5s}"
HTTP_PORT="${HTTP_PORT:-8080}"

# ── helpers ────────────────────────────────────────────────────────────────────

log()  { echo "[run.sh] $*"; }
die()  { echo "[run.sh] ERROR: $*" >&2; exit 1; }

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "'$1' not found in PATH"
}

# ── preflight ──────────────────────────────────────────────────────────────────

require_cmd docker
require_cmd go

# ── start dependencies ─────────────────────────────────────────────────────────

log "Starting ClickHouse and MySQL via docker-compose..."
docker compose up -d

# ── wait for MySQL ─────────────────────────────────────────────────────────────

log "Waiting for MySQL to accept connections..."
for i in $(seq 1 40); do
  # Use a real query against the target database, not just a ping —
  # mysqladmin ping returns OK before grants and the calcengine DB are fully initialised.
  if docker compose exec -T mysql \
      mysql -uroot -proot calcengine -e "SELECT 1" >/dev/null 2>&1; then
    log "MySQL is ready."
    break
  fi
  if [ "$i" -eq 40 ]; then
    die "MySQL did not become ready in time."
  fi
  sleep 1
done

# ── wait for ClickHouse ────────────────────────────────────────────────────────

log "Waiting for ClickHouse to accept connections..."
for i in $(seq 1 30); do
  if docker compose exec -T clickhouse clickhouse-client \
      --user default --password clickhouse \
      --query "SELECT 1" >/dev/null 2>&1; then
    log "ClickHouse is ready."
    break
  fi
  if [ "$i" -eq 30 ]; then
    die "ClickHouse did not become ready in time."
  fi
  sleep 1
done

# ── run service ────────────────────────────────────────────────────────────────

log "Starting calcengine on :${HTTP_PORT} (debounce=${DEBOUNCE_DELAY})"
log "  MYSQL_DSN      = ${MYSQL_DSN}"
log "  CLICKHOUSE_DSN = ${CLICKHOUSE_DSN}"
log ""
log "HTTP API:"
log "  POST http://localhost:${HTTP_PORT}/api/trigger     — manual recalculation"
log "  GET  http://localhost:${HTTP_PORT}/api/jobs        — list jobs"
log "  GET  http://localhost:${HTTP_PORT}/api/jobs/<id>   — job status + checkpoints"
log ""

MYSQL_DSN="$MYSQL_DSN" \
CLICKHOUSE_DSN="$CLICKHOUSE_DSN" \
DEBOUNCE_DELAY="$DEBOUNCE_DELAY" \
HTTP_PORT="$HTTP_PORT" \
  go run ./cmd/main.go

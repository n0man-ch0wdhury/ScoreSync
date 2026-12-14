#!/usr/bin/env bash
# Restore a PostgreSQL backup into the compose stack, then rebuild every Redis
# leaderboard from the restored data.
#
#   scripts/restore.sh backups/scoresync-20261214T120000Z.dump [--yes]
#
# DESTRUCTIVE: replaces the current database contents. API and worker are
# stopped during the restore so no writes race with it.
set -euo pipefail

cd "$(dirname "$0")/.."
FILE="${1:?usage: scripts/restore.sh <dump-file> [--yes]}"
CONFIRM="${2:-}"
COMPOSE="${COMPOSE:-docker compose}"

[[ -f "${FILE}" ]] || { echo "no such file: ${FILE}" >&2; exit 1; }
if [[ -f "${FILE}.sha256" ]]; then
  sha256sum --check --quiet "${FILE}.sha256"
  echo "checksum ok"
fi
if [[ "${CONFIRM}" != "--yes" ]]; then
  read -r -p "This REPLACES the current database with ${FILE}. Type 'restore' to continue: " answer
  [[ "${answer}" == "restore" ]] || { echo "aborted"; exit 1; }
fi

echo "stopping api and worker..."
${COMPOSE} stop api worker nginx

echo "restoring database..."
${COMPOSE} exec -T postgres sh -c \
  'pg_restore --username="$POSTGRES_USER" --dbname="$POSTGRES_DB" --clean --if-exists --no-owner --no-privileges --single-transaction --exit-on-error' \
  < "${FILE}"

echo "applying any newer migrations..."
${COMPOSE} run --rm migrate migrate up

echo "flushing derived state and rebuilding leaderboards from PostgreSQL..."
${COMPOSE} exec -T redis redis-cli FLUSHDB > /dev/null
${COMPOSE} run --rm migrate rebuild -scope all

echo "starting api and worker..."
${COMPOSE} up -d api worker nginx
echo "restore complete"

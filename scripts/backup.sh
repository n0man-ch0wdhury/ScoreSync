#!/usr/bin/env bash
# Back up ScoreSync's source of truth (PostgreSQL) from the compose stack.
#
#   scripts/backup.sh [output-dir]        default: ./backups
#
# Produces <dir>/scoresync-<UTC timestamp>.dump (pg_dump custom format,
# compressed) plus a .sha256 checksum. Redis is NOT backed up: it holds only
# derived state and is rebuilt from PostgreSQL (scripts/restore.sh does so).
set -euo pipefail

cd "$(dirname "$0")/.."
OUT_DIR="${1:-backups}"
COMPOSE="${COMPOSE:-docker compose}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
FILE="${OUT_DIR}/scoresync-${STAMP}.dump"

mkdir -p "${OUT_DIR}"
umask 077 # dumps contain password hashes and emails

# Credentials come from the container's own environment, never the command line.
${COMPOSE} exec -T postgres sh -c \
  'pg_dump --username="$POSTGRES_USER" --dbname="$POSTGRES_DB" --format=custom --compress=9 --no-owner --no-privileges' \
  > "${FILE}.partial"

# Verify the archive is readable before declaring success.
${COMPOSE} exec -T postgres pg_restore --list < "${FILE}.partial" > /dev/null
mv "${FILE}.partial" "${FILE}"
sha256sum "${FILE}" > "${FILE}.sha256"

echo "backup written: ${FILE} ($(du -h "${FILE}" | cut -f1))"

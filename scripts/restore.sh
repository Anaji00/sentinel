#!/usr/bin/env bash
# Sentinel restore — rehydrate from a snapshot produced by backup.sh.
#
#   ./scripts/restore.sh backups/2026-08-21T120000Z
#
# Destructive by nature: it overwrites live data. Requires explicit confirmation because an accidental restore is as damaging as an
# accidental drop. Stop the application services first; they reconnect and write while a restore runs.
set -euo pipefail
export MSYS_NO_PATHCONV=1

SRC="${1:-}"
[ -z "$SRC" ] && { echo "usage: $0 <snapshot-dir>"; exit 1; }
[ -d "$SRC" ] || { echo "not found: $SRC"; exit 1; }
SRC="$(cd "$SRC" && (pwd -W 2>/dev/null || pwd))"
cd "$(dirname "$0")/.."
COMPOSE="docker compose"

echo ""
echo "RESTORE FROM $SRC"
[ -f "$SRC/MANIFEST" ] && sed 's/^/  /' "$SRC/MANIFEST"
echo ""

# Integrity first: restoring a corrupt dump over good data is the worst outcome.
[ -f "$SRC/SHA256SUMS" ] || { echo "  no SHA256SUMS — refusing to restore unverifiable data"; exit 1; }
echo "Verifying checksums ..."
( cd "$SRC" && sha256sum -c SHA256SUMS --quiet ) \
  && echo "  integrity OK" \
  || { echo "  CHECKSUM MISMATCH — refusing to restore corrupt data"; exit 1; }

echo ""
echo "This DROPS and rebuilds the live database, and overwrites the graph and the cache."
printf "Type 'restore' to proceed: "
read -r reply
[ "$reply" = "restore" ] || { echo "Aborted."; exit 1; }

echo ""
echo "Restoring timescaledb ..."
# TimescaleDB restores into an empty database, between timescaledb_pre_restore() and timescaledb_post_restore().
$COMPOSE exec -T timescaledb sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres \
  -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='"'"'$POSTGRES_DB'"'"' AND pid<>pg_backend_pid();" \
  -c "DROP DATABASE IF EXISTS \"$POSTGRES_DB\";" -c "CREATE DATABASE \"$POSTGRES_DB\";"' >/dev/null
$COMPOSE exec -T timescaledb sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "CREATE EXTENSION IF NOT EXISTS timescaledb;" -c "SELECT timescaledb_pre_restore();"' >/dev/null
# pg_restore's exit code is kept rather than printed and dropped: a partial restore that still announces "Restore complete" is how a
# half-empty database reaches production. post_restore has to run either way, or the hypertables stay in restore mode and every later
# write fails, so the code is held until after it and only then ends the run.
restore_rc=0
$COMPOSE exec -T timescaledb sh -c 'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < "$SRC/timescale.dump" || restore_rc=$?
$COMPOSE exec -T timescaledb sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT timescaledb_post_restore();"' >/dev/null
if [ "$restore_rc" -ne 0 ]; then
  echo "  pg_restore exited $restore_rc — this database is incomplete. Read the errors above; do not start the services against it." >&2
  exit "$restore_rc"
fi

# Each store below is stopped for the length of its restore. A failure in between used to leave it stopped with nothing saying so, and the
# next person met a dependency that compose insisted it had started. The restart is owed by a trap for exactly that window.
if [ -s "$SRC/neo4j.dump" ]; then
  echo "Restoring neo4j ..."
  trap '$COMPOSE start neo4j >/dev/null 2>&1 || echo "neo4j did not restart: run docker compose start neo4j" >&2' EXIT
  $COMPOSE stop neo4j >/dev/null
  $COMPOSE run --rm --no-deps -T -v "$SRC:/backup" --entrypoint neo4j-admin neo4j \
    database load neo4j --from-path=/backup --overwrite-destination=true
  $COMPOSE start neo4j >/dev/null
  trap - EXIT
fi

if [ -d "$SRC/redis_appendonlydir" ]; then
  echo "Restoring redis ..."
  trap '$COMPOSE start redis >/dev/null 2>&1 || echo "redis did not restart: run docker compose start redis" >&2' EXIT
  $COMPOSE stop redis >/dev/null
  $COMPOSE run --rm --no-deps -T --entrypoint sh redis -c 'rm -rf /data/appendonlydir'
  $COMPOSE cp "$SRC/redis_appendonlydir" redis:/data/appendonlydir
  $COMPOSE start redis >/dev/null
  trap - EXIT
fi

if [ -d "$SRC/qdrant_storage" ]; then
  echo "Restoring qdrant ..."
  trap '$COMPOSE start qdrant >/dev/null 2>&1 || echo "qdrant did not restart: run docker compose start qdrant" >&2' EXIT
  $COMPOSE stop qdrant >/dev/null
  $COMPOSE run --rm --no-deps -T --entrypoint sh qdrant -c 'rm -rf /qdrant/storage'
  $COMPOSE cp "$SRC/qdrant_storage" qdrant:/qdrant/storage
  $COMPOSE start qdrant >/dev/null
  trap - EXIT
fi

echo ""
echo "Restore complete. Verifying ..."
./scripts/health.sh

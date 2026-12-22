#!/usr/bin/env bash
# Sentinel backup — TimescaleDB, the audit ledger, Neo4j, Redis and Qdrant into backups/<UTC stamp>/.
#
#   ./scripts/backup.sh                    all stores; Neo4j and Qdrant are stopped for the length of their copy
#   SKIP_NEO4J=1 ./scripts/backup.sh       leave Neo4j running and leave it out; the manifest says so
#   SKIP_QDRANT=1 ./scripts/backup.sh      the same for the vector store
#
# Rewritten 29 Nov 2026 (code review OPS-C1): credentials are read inside each container (the old script needed them in the caller's shell),
# the graph export used an APOC procedure that docker-compose.yml disables, the Redis step saved a snapshot that Redis with an append-only
# file never loads, and a failed store was reported as skipped instead of failing the backup. Prove a snapshot with scripts/restore_drill.sh.
set -euo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash would rewrite the container paths below

cd "$(dirname "$0")/.."
COMPOSE="docker compose"
STAMP="$(date -u '+%Y-%m-%dT%H%M%SZ')"
DEST="${BACKUP_DIR:-backups}/$STAMP"
mkdir -p "$DEST"
echo "Snapshot -> $DEST"

# ── TimescaleDB ──────────────────────────────────────────────────────────────
# Custom format (-Fc): compressed and restorable selectively with pg_restore.
echo "  timescaledb ..."
$COMPOSE exec -T timescaledb sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc' > "$DEST/timescale.dump"
[ -s "$DEST/timescale.dump" ] || { echo "timescaledb dump is empty" >&2; exit 1; }

# Audit ledger, isolated. Plain SQL so it is readable and verifiable without the tooling — a compliance artifact should not require a
# working pg_restore.
echo "  audit ledger ..."
$COMPOSE exec -T timescaledb sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" --table=audit_ledger --data-only --column-inserts' \
  > "$DEST/audit_ledger.sql"

# ── Neo4j ────────────────────────────────────────────────────────────────────
NEO4J_STATE="included"
if [ "${SKIP_NEO4J:-0}" = "1" ]; then
  NEO4J_STATE="skipped"
  echo "  neo4j ... skipped (SKIP_NEO4J=1)"
else
  echo "  neo4j (stopping it for the dump) ..."
  trap '$COMPOSE start neo4j >/dev/null 2>&1 || echo "neo4j did not restart: run docker compose start neo4j" >&2' EXIT
  $COMPOSE stop neo4j >/dev/null
  $COMPOSE run --rm --no-deps -T -v "$(pwd -W 2>/dev/null || pwd)/$DEST:/backup" --entrypoint neo4j-admin neo4j \
    database dump neo4j --to-path=/backup
  $COMPOSE start neo4j >/dev/null
  trap - EXIT
  [ -s "$DEST/neo4j.dump" ] || { echo "neo4j dump is missing" >&2; exit 1; }
fi

# ── Redis ────────────────────────────────────────────────────────────────────
# Redis runs with an append-only file and ignores an RDB snapshot while it does, so the append-only directory is what is saved. A write cut
# short by the copy is what aof-load-truncated (on by default) is for.
echo "  redis ..."
$COMPOSE cp redis:/data/appendonlydir "$DEST/redis_appendonlydir"

# ── Qdrant ───────────────────────────────────────────────────────────────────
# Added 22 Dec 2026 (code review OPS-C2). The vector store was the one datastore no snapshot covered, so a restore left it empty and the
# collections had to be re-embedded from scratch — hours of inference to rebuild something a copy preserves. It is stopped for the copy the
# way Neo4j is: Qdrant writes segments in the background, and a storage directory copied underneath a running process can capture a
# half-written segment that refuses to load, which is worse than no snapshot because it is only discovered at restore time.
QDRANT_STATE="included"
if [ "${SKIP_QDRANT:-0}" = "1" ]; then
  QDRANT_STATE="skipped"
  echo "  qdrant ... skipped (SKIP_QDRANT=1)"
else
  echo "  qdrant (stopping it for the copy) ..."
  trap '$COMPOSE start qdrant >/dev/null 2>&1 || echo "qdrant did not restart: run docker compose start qdrant" >&2' EXIT
  $COMPOSE stop qdrant >/dev/null
  $COMPOSE cp qdrant:/qdrant/storage "$DEST/qdrant_storage"
  $COMPOSE start qdrant >/dev/null
  trap - EXIT
  [ -d "$DEST/qdrant_storage" ] || { echo "qdrant storage copy is missing" >&2; exit 1; }
fi

# ── Configuration ────────────────────────────────────────────────────────────
# Schema and compose travel with the data: a dump you cannot reconstruct the surrounding system for is only half a backup. Secrets are NOT copied.
cp docker-compose.yml shared/db/init.sql "$DEST/"

# ── Manifest ─────────────────────────────────────────────────────────────────
{
  echo "created_utc=$STAMP"
  echo "git_commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "git_dirty=$(git status --porcelain 2>/dev/null | grep -c . || true)"
  echo "neo4j=$NEO4J_STATE"
  echo "qdrant=$QDRANT_STATE"
  ( cd "$DEST" && find . -type f ! -name MANIFEST ! -name SHA256SUMS | sort | while read -r f; do echo "file=${f#./} bytes=$(wc -c < "$f")"; done )
} > "$DEST/MANIFEST"

# Checksums make silent corruption detectable at restore time.
( cd "$DEST" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS )

echo ""
echo "Complete: $(du -sh "$DEST" | cut -f1) in $DEST"
echo "Prove it:  ./scripts/restore_drill.sh $DEST"

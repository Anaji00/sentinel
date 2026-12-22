#!/usr/bin/env bash
# Proves a snapshot's database dump restores, in a throwaway container. The live database is only read, to compare row counts.
#
#   ./scripts/restore_drill.sh backups/<stamp>
#
# It does not prove the Neo4j or Redis parts. The throwaway container and its data are removed on exit.
set -euo pipefail
export MSYS_NO_PATHCONV=1

SRC="${1:-}"
[ -d "$SRC" ] || { echo "usage: $0 <snapshot-dir>"; exit 1; }
SRC="$(cd "$SRC" && (pwd -W 2>/dev/null || pwd))"
cd "$(dirname "$0")/.."
NAME="sentinel-restore-drill"
IMAGE="$(docker inspect -f '{{.Config.Image}}' sentinel-timescaledb)"

echo "checksums ..."
( cd "$SRC" && sha256sum -c SHA256SUMS --quiet ) || { echo "CHECKSUM MISMATCH — refusing to restore corrupt data"; exit 1; }

docker inspect "$NAME" >/dev/null 2>&1 && { echo "$NAME already exists; remove it first"; exit 1; }
trap 'docker rm -f -v "$NAME" >/dev/null 2>&1 || true' EXIT
# A password nobody needs: the container has no published port and lives for this run only.
docker run -d --name "$NAME" --memory 3g -e POSTGRES_USER=drill -e POSTGRES_DB=drill -e POSTGRES_HOST_AUTH_METHOD=trust "$IMAGE" >/dev/null
for _ in $(seq 1 90); do
  docker exec "$NAME" psql -U drill -d drill -h 127.0.0.1 -c 'select 1' >/dev/null 2>&1 && break
  sleep 2
done

q() { docker exec "$NAME" psql -v ON_ERROR_STOP=1 -U drill -d drill -h 127.0.0.1 -At -c "$1"; }
q "CREATE EXTENSION IF NOT EXISTS timescaledb;" >/dev/null
# TimescaleDB's job table stores its owner's name as data, which --no-owner does not rewrite, so that role must exist here as it does on the
# real server (29 Nov 2026: without it the job rows failed to load). The name is read from the live container and not printed.
OWNER="$(docker exec sentinel-timescaledb sh -c 'printf %s "$POSTGRES_USER"')"
[ "$OWNER" = "drill" ] || q "CREATE ROLE \"$OWNER\" SUPERUSER LOGIN;" >/dev/null
q "SELECT timescaledb_pre_restore();" >/dev/null
echo "restoring (this takes a while) ..."
# The log lands outside the snapshot. It used to be written into $SRC, which added an unlisted file to a directory whose whole purpose is
# to be checksum-verifiable and never modified after backup.sh sealed it — a drill is a read of the snapshot, not a write to it.
LOG="$(mktemp -t sentinel-restore-drill-XXXXXX.log)"
docker exec -i "$NAME" pg_restore -U drill -d drill -h 127.0.0.1 --no-owner --no-privileges < "$SRC/timescale.dump" > "$LOG" 2>&1 || true
errors="$(grep -c '^pg_restore: error' "$LOG" || true)"
q "SELECT timescaledb_post_restore();" >/dev/null
echo "pg_restore errors: $errors (full text in $LOG)"
grep -A4 '^pg_restore: error' "$LOG" | head -n 20 || true

fail=0
for table in schema_migrations audit_ledger auto_trade_orders auto_trade_equity factor_model_runs agent_predictions events daily_bars; do
  restored="$(q "SELECT count(*) FROM $table" 2>/dev/null || echo missing)"
  live="$(docker exec sentinel-timescaledb sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c 'SELECT count(*) FROM $table'")"
  echo "$table: restored $restored, live now $live"
  # The live count can only have grown since the dump; a restored table that is missing, or empty while live is not, is a failure.
  if [ "$restored" = "missing" ] || { [ "$restored" = "0" ] && [ "$live" != "0" ]; }; then fail=1; fi
done
[ "$fail" = "0" ] && [ "$errors" = "0" ] && echo "DRILL PASSED" || { echo "DRILL FAILED"; exit 1; }

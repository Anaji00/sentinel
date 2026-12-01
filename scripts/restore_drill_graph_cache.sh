#!/usr/bin/env bash
# Proves a snapshot's Neo4j dump and Redis files restore, in throwaway containers with their own storage. The live stores are only read, to
# compare counts. (The database has its own drill: scripts/restore_drill.sh.)
#
#   ./scripts/restore_drill_graph_cache.sh backups/<stamp>
set -euo pipefail
export MSYS_NO_PATHCONV=1

SRC="${1:-}"
[ -d "$SRC" ] || { echo "usage: $0 <snapshot-dir>"; exit 1; }
SRC="$(cd "$SRC" && (pwd -W 2>/dev/null || pwd))"
cd "$(dirname "$0")/.."
RED="sentinel-redis-drill"
GRAPH="sentinel-neo4j-drill"
VOL="sentinel-neo4j-drill-data"
REDIS_IMAGE="$(docker inspect -f '{{.Config.Image}}' sentinel-redis)"
NEO4J_IMAGE="$(docker inspect -f '{{.Config.Image}}' sentinel-neo4j)"

echo "checksums ..."
( cd "$SRC" && sha256sum -c SHA256SUMS --quiet ) || { echo "CHECKSUM MISMATCH — refusing to restore corrupt data"; exit 1; }
for name in "$RED" "$GRAPH"; do
  docker inspect "$name" >/dev/null 2>&1 && { echo "$name already exists; remove it first"; exit 1; }
done
docker volume inspect "$VOL" >/dev/null 2>&1 && { echo "volume $VOL already exists; remove it first"; exit 1; }
trap 'docker rm -f -v "$RED" "$GRAPH" >/dev/null 2>&1 || true; docker volume rm "$VOL" >/dev/null 2>&1 || true' EXIT

# Live counts, through the application so that no password is handled here.
live="$(docker exec -w /app sentinel-correlation python -c '
import asyncio
from shared.db import get_redis, get_neo4j
async def main():
    r = await get_redis()
    n = await get_neo4j()
    keys = await getattr(r, "raw", r).dbsize()
    nodes = (await n.query("MATCH (n) RETURN count(n) AS c"))[0]["c"]
    links = (await n.query("MATCH ()-[x]->() RETURN count(x) AS c"))[0]["c"]
    print("LIVE", keys, nodes, links)
asyncio.run(main())' 2>/dev/null | grep '^LIVE')"
read -r _ live_keys live_nodes live_links <<<"$live"

fail=0
echo "redis ..."
docker create --name "$RED" --memory 2g "$REDIS_IMAGE" redis-server --appendonly yes --dir /data --save "" >/dev/null
docker cp "$SRC/redis_appendonlydir" "$RED:/data/appendonlydir"
docker start "$RED" >/dev/null
keys=""
for _ in $(seq 1 90); do
  keys="$(docker exec "$RED" redis-cli dbsize 2>/dev/null || true)"
  case "$keys" in ''|*[!0-9]*) sleep 2 ;; *) break ;; esac
done
echo "redis keys: restored ${keys:-none}, live now $live_keys"
case "$keys" in ''|*[!0-9]*|0) fail=1 ;; esac

echo "neo4j ..."
docker volume create "$VOL" >/dev/null
docker run --rm -v "$VOL:/data" -v "$SRC:/backup:ro" --entrypoint neo4j-admin "$NEO4J_IMAGE" \
  database load neo4j --from-path=/backup --overwrite-destination=true
# No published port; it lives for this run only, so it needs no password.
docker run -d --name "$GRAPH" --memory 3g -v "$VOL:/data" -e NEO4J_AUTH=none \
  -e NEO4J_server_memory_heap_initial__size=512m -e NEO4J_server_memory_heap_max__size=1g "$NEO4J_IMAGE" >/dev/null
nodes=""
for _ in $(seq 1 90); do
  nodes="$(docker exec "$GRAPH" cypher-shell --format plain 'MATCH (n) RETURN count(n)' 2>/dev/null | tail -n 1 || true)"
  case "$nodes" in ''|*[!0-9]*) sleep 3 ;; *) break ;; esac
done
links="$(docker exec "$GRAPH" cypher-shell --format plain 'MATCH ()-[x]->() RETURN count(x)' 2>/dev/null | tail -n 1 || true)"
echo "neo4j nodes: restored ${nodes:-none}, live now $live_nodes"
echo "neo4j links: restored ${links:-none}, live now $live_links"
case "$nodes" in ''|*[!0-9]*|0) fail=1 ;; esac
case "$links" in ''|*[!0-9]*|0) fail=1 ;; esac

[ "$fail" = "0" ] && echo "DRILL PASSED" || { echo "DRILL FAILED"; exit 1; }

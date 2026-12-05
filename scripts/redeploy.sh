#!/usr/bin/env bash
# Redeploy one service and keep its log first (layer audit Addendum 3, finding 4: every recreate erased the container's history, so a defect in the hours
# before a deploy left no trace). Saves the whole current log to logs/archive/<service>-<UTC time>.log, then recreates the service as CLAUDE.md describes.
# Usage: scripts/redeploy.sh <compose-service> [container-name]   (container defaults to sentinel-<service>; pass it when the names differ, e.g. enrichment -> sentinel-enrichment-1)
# Refuses to run for factor-model between 22:00 and 06:00 UTC unless FORCE=1, because a restart there can kill the nightly model run.
set -euo pipefail
svc="${1:?usage: redeploy.sh <compose-service> [container-name]}"
container="${2:-sentinel-$svc}"
cd "$(dirname "$0")/.."

hour=$(date -u +%H)
if [ "$svc" = "factor-model" ] && { [ "$hour" -ge 22 ] || [ "$hour" -lt 6 ]; } && [ "${FORCE:-0}" != "1" ]; then
  echo "refusing: factor-model between 22:00 and 06:00 UTC (now $(date -u +%H:%M)); check that its nightly run has finished, then rerun with FORCE=1" >&2
  exit 2
fi

# A restart of the trader between a flip-close and its flip-open leaves the name flat until the next run (review R7, 22 Nov 2026).
dow=$(date -u +%u)
minutes=$((10#$(date -u +%H) * 60 + 10#$(date -u +%M)))
# Since 30 Nov 2026 the trader is its own service. factor-model stays guarded too: the trader sends nothing while its beat is silent.
if { [ "$svc" = "factor-model" ] || [ "$svc" = "auto-trader" ]; } && [ "$dow" -le 5 ] && [ "$minutes" -ge 840 ] && [ "$minutes" -lt 1275 ] && [ "${FORCE:-0}" != "1" ]; then
  echo "refusing: $svc during the US trading window (weekdays 14:00-21:15 UTC; now $(date -u +%H:%M)); the trader runs inside it. Rerun with FORCE=1 if the day's orders are done" >&2
  exit 2
fi

# Tests first: only code that passed `python scripts/deploy_gate.py run`, unchanged since, is deployed. FORCE does not skip this; SKIP_GATE=1 does.
if [ "${SKIP_GATE:-0}" != "1" ]; then
  python scripts/deploy_gate.py check
fi

mkdir -p logs/archive
find logs/archive -name '*.log' -mtime +30 -delete 2>/dev/null || true       # keep 30 days of saved logs
out="logs/archive/${svc}-$(date -u +%Y%m%dT%H%M%SZ).log"
# Ask compose which container runs the service (names differ: collector-tradfi is sentinel-tradfi). `docker container inspect`, not `docker inspect`: the latter also
# matches an IMAGE of that name, so the script "found" sentinel-collector-tradfi, ignored the failed `docker logs`, and the 26 Nov tradfi log was lost.
if [ -z "${2:-}" ]; then
  found=$(docker compose --profile agents --profile collectors ps -a -q "$svc" 2>/dev/null | head -n 1 || true)
  [ -n "$found" ] && container="$found"
fi
if docker container inspect "$container" >/dev/null 2>&1; then
  if ! docker logs "$container" >"$out" 2>&1; then
    echo "refusing: could not save the log of $container to $out; nothing recreated" >&2
    exit 3
  fi
  echo "saved $(wc -l <"$out") log lines to $out"
elif [ "${NOLOG:-0}" != "1" ]; then
  echo "refusing: no container found for service $svc ($container), so no log can be saved; rerun with NOLOG=1 if it really does not exist yet" >&2
  exit 3
fi

docker compose --profile agents --profile collectors up -d --no-build --force-recreate "$svc"

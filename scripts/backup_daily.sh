#!/usr/bin/env bash
# The scheduled daily backup (Windows task "Sentinel daily backup", set up 29 Nov 2026). Runs scripts/backup.sh into backups/daily/ and
# keeps the KEEP newest snapshots there. It removes nothing outside backups/daily/, and nothing unless the new backup completed.
#
#   ./scripts/backup_daily.sh        log: logs/backup_daily.log
set -euo pipefail
cd "$(dirname "$0")/.."
KEEP="${KEEP:-7}"
MIN_FREE_GB="${MIN_FREE_GB:-20}"
ROOT="backups/daily"
mkdir -p "$ROOT" logs
exec >> logs/backup_daily.log 2>&1
echo "=== $(date -u '+%Y-%m-%dT%H:%M:%SZ') daily backup"
trap 'echo "FAILED (exit $?): no old backup was removed"' ERR

free_gb="$(df -Pk . | awk 'NR==2 {print int($4 / 1048576)}')"
if [ "$free_gb" -lt "$MIN_FREE_GB" ]; then
  echo "FAILED: only ${free_gb} GB free (needs ${MIN_FREE_GB}); nothing was written or removed"
  exit 1
fi

BACKUP_DIR="$ROOT" bash scripts/backup.sh

# Only folders named like a snapshot, only here, and only past the newest KEEP.
find "$ROOT" -mindepth 1 -maxdepth 1 -type d -name '20??-??-??T??????Z' | sort -r | tail -n +"$((KEEP + 1))" | while read -r old; do
  echo "removing $old (keeping the $KEEP newest)"
  rm -rf -- "$old"
done
echo "OK: $(find "$ROOT" -mindepth 1 -maxdepth 1 -type d | wc -l) daily snapshot(s) kept"

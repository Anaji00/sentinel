"""Redis keys a service writes and the dashboard's API reads, spelled once so the two cannot drift apart."""

HAWKES_SECTOR_SUMMARY_KEY = "sentinel:hawkes:sector_summary"   # written by the correlation service
ML_MODEL_INVENTORY_KEY = "sentinel:ml:model_inventory"         # written by the enrichment service
DRIFT_REPORT_KEY = "sentinel:ml:drift_report"                  # written by the telemetry worker (drift_scheduler.py)
SCORE_HEALTH_KEY = "sentinel:enrichment:score_health"          # written by enrichment score-health check, read by /explain
DLQ_DEFERRED_KEY = "sentinel:dlq:deferred"                     # ZSET of deferred DLQ messages (written by dlq-worker)
DLQ_REPLAY_QUEUE_KEY = "sentinel:dlq:replay_queue"             # LIST of queued DLQ replays (written by api_gateway/dlq, popped by dlq-worker)
INTEGRITY_CHECK_KEY = "sentinel:telemetry:integrity_check"     # JSON snapshot written by telemetry-worker


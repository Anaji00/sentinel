"""Redis keys a service writes and the dashboard's API reads, spelled once so the two cannot drift apart."""

HAWKES_SECTOR_SUMMARY_KEY = "sentinel:hawkes:sector_summary"   # written by the correlation service
ML_MODEL_INVENTORY_KEY = "sentinel:ml:model_inventory"         # written by the enrichment service
DRIFT_REPORT_KEY = "sentinel:ml:drift_report"                  # written by the telemetry worker (drift_scheduler.py)

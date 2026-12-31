"""Where trading signals and their study live in Redis.

Written by services/agents/signal_engine.py and read by the gateway's
/signals routes; declared once here so the two cannot drift apart.
"""

STUDY_KEY = "sentinel:signals:study"
ACTIVE_KEY = "sentinel:signals:active"
EVIDENCE_KEY = "sentinel:signals:evidence:{instrument}:{horizon}"
OUTCOMES_KEY = "sentinel:signals:outcomes"
# Expired signals waiting for the first price past their expiry before they are
# graded: off the board, not yet in the outcomes.
AWAITING_KEY = "sentinel:signals:awaiting"
CURSOR_KEY = "sentinel:signals:cursor"
# Tickers whose daily_bars history has been loaded years deep; the rest get a
# deep load before their routine top-up.
DAILY_DEEP_KEY = "sentinel:daily_bars:deep"
# The nightly cross-sectional model: its validation report and today's ranks.
FACTOR_REPORT_KEY = "sentinel:factor_model:report"
FACTOR_SCORES_KEY = "sentinel:factor_model:scores"
# A copy of the report and the monthly scores that outlives the live keys' 3 days. Only the paper trader reads it, under the same age limit
# as the live keys (owner, 27 Nov 2026); every other reader still sees nothing once the live keys expire.
# Written by the divergence watch when its first scan of a regular session after DIVERGENCE_OPEN_SCAN_AT has finished; the auto-trader plans
# after it. One key per New York date.
DIVERGENCE_OPEN_SCAN_KEY = "sentinel:divergence:open_scan:{day}"
FACTOR_BACKUP_KEY = "sentinel:factor_model:backup:monthly"        # {"as_of": ..., "scores": monthly scores}: one value, so they cannot drift apart
FACTOR_BACKUP_TTL_SEC = 30 * 86400
RECOMMENDATIONS_KEY = "sentinel:recommendations:latest"
SIGNAL_MATRIX_KEY = "sentinel:signal_matrix"            # hash: ticker -> full matrix
SIGNAL_MATRIX_INDEX_KEY = "sentinel:signal_matrix:index"  # board summary
# The unit of every number on a board row, sent with the board. A "ratio" of 0.049 is 4.9%; a field ending _pct elsewhere in the
# API is already percentage points, except weekly_pct here, which is a rank.
SIGNAL_BOARD_UNITS = {
    "price": "USD", "ret_1d": "ratio", "ret_5d": "ratio", "anomaly_score": "score 0-1", "events_72h": "count",
    "net": "weighted votes", "votes": "weighted votes", "weekly_pct": "percentile rank 0-1", "cost_bps_1m": "basis points",
    "adv_usd": "USD per day", "iv_regime_ratio": "times", "dtc": "days", "insider_net": "USD", "signals": "count",
}
PRODUCER_GRADES_KEY = "sentinel:grades:producers"       # correlations, scenarios, agents vs prices
PRODUCER_GRADES_V2_KEY = "sentinel:grades:producers_v2"  # the same families, clustered by date and compared with a same-day control
AUTO_TRADE_BOOK_KEY = "sentinel:auto_trade:book"        # the trader's stored B1 book: {"rebalanced_on", "long", "short", "scores_as_of"}


def factor_scores_key(horizon: str) -> str:
    """The cross-sectional ranks for one horizon ("daily", "weekly", "monthly")."""
    return f"{FACTOR_SCORES_KEY}:{horizon}"
# Tickers whose 8-K history has been rebuilt from EDGAR into the archive.
EDGAR_8K_HISTORY_DONE_KEY = "sentinel:history:edgar8k:done"
# Cached evidence-convergence results, keyed by window; short-lived.
EVIDENCE_CACHE_PREFIX = "sentinel:signals:evidence:"
# Instruments the study could not measure for want of price bars, written by
# the study and read by collector-tradfi's backfill loop; and those already
# backfilled, so each is loaded in full only once.
NEEDS_BARS_KEY = "sentinel:signals:needs_bars"
BARS_BACKFILLED_KEY = "sentinel:signals:bars_backfilled"
# Of those already backfilled, the ones whose full history was really answered. Until 31 Dec 2026 a name was marked as done when its request had
# failed too, so the collector goes through the older marks again (services/collector-tradfi/historical_backfill.py, names_to_load).
BARS_HISTORY_KEY = "sentinel:signals:bars_history"
MAX_NEEDS_BARS = 300
# Instruments the study needs daily history for, beyond the 300 that also get minute bars: daily bars only (the 1d, 5d and
# 30d horizons read nothing finer), so the list can be five times longer at a fraction of the cost.
NEEDS_DAILY_KEY = "sentinel:signals:needs_daily"
MAX_NEEDS_DAILY = 1500
# Would-be signals from proven cells the tradability gate (G4) did not clear, kept for research (sorted set, newest last).
SHADOW_KEY = "sentinel:signals:shadow"

__all__ = [
    "ACTIVE_KEY", "AWAITING_KEY", "BARS_BACKFILLED_KEY", "BARS_HISTORY_KEY", "CURSOR_KEY", "DAILY_DEEP_KEY", "EDGAR_8K_HISTORY_DONE_KEY", "FACTOR_REPORT_KEY", "FACTOR_SCORES_KEY", "factor_scores_key", "RECOMMENDATIONS_KEY", "SIGNAL_MATRIX_INDEX_KEY", "PRODUCER_GRADES_KEY", "PRODUCER_GRADES_V2_KEY", "AUTO_TRADE_BOOK_KEY", "SIGNAL_MATRIX_KEY", "EVIDENCE_CACHE_PREFIX", "EVIDENCE_KEY", "MAX_NEEDS_BARS",
    "NEEDS_BARS_KEY", "NEEDS_DAILY_KEY", "MAX_NEEDS_DAILY", "OUTCOMES_KEY", "SHADOW_KEY", "STUDY_KEY",
]

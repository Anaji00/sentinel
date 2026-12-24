"""Correlation behaviour that is built and tested but off until someone turns it on (24 Dec 2026). Set the variable to 1 in `.env` and
recreate the correlation service.

The first five add or remove alerts on stocks. The paper trader halves a name with a recent alert from a family graded as a strong
mover (services/agents/auto_trader.py `_risk_weights`), so turning one on changes position sizes and needs the owner's approval. Four
of them also change what trials reviewed on 29 Dec 2026 record; the trials are named beside each.

The last two publish links that failed their own checks on synthetic prices and stay off unless the method is replaced."""
import os

# Admit feeds that are late by design (shared/utils/feed_lateness.py). Trials: block then fall, development with activity.
LATE_FEEDS = "CORRELATION_LATE_FEEDS"
# Admit volume spikes from the radar's bars that are 15 to 30 minutes old. Trials: every rule that reads a volume spike.
LATE_RADAR = "CORRELATION_LATE_RADAR"
# Apply a clause's shared-subject, peer or falling-price condition before the strongest 50 rows are kept. Trials: asset move with news,
# with odds and with ships, sector wave with cause, peer contagion, crypto sharp move cause, development with activity.
JOIN_BEFORE_CUT = "CORRELATION_JOIN_BEFORE_CUT"
# Run the rules once for each distinct set of labels in a batch instead of on one event carrying all of them. Trials: insider sale and
# fall, opening call buy, opportunistic insider buy.
SEPARATE_LABELS = "CORRELATION_SEPARATE_LABELS"
# One story is enough for a clause that lists alternatives. Trials: sector wave with cause, crypto sharp move cause.
ONE_CAUSE_ENOUGH = "CORRELATION_ONE_CAUSE_ENOUGH"

# GRANGER_CAUSES links: the test passed 19% to 61% of pairs with no lead between them.
PUBLISH_GRANGER = "CORRELATION_PUBLISH_GRANGER"
# Sector-to-sector HAWKES_EXCITES links: found none of 12 planted leads.
PUBLISH_SECTOR_HAWKES = "CORRELATION_PUBLISH_SECTOR_HAWKES"

ALL = (LATE_FEEDS, LATE_RADAR, JOIN_BEFORE_CUT, SEPARATE_LABELS, ONE_CAUSE_ENOUGH, PUBLISH_GRANGER, PUBLISH_SECTOR_HAWKES)


def on(name: str) -> bool:
    return os.getenv(name, "0").strip() == "1"

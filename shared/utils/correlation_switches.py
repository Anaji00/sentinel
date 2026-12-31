"""Correlation behaviour that is built and tested but off until someone turns it on (24 Dec 2026). Set the variable to 1 in `.env` and
recreate the correlation service (`docker compose up -d --no-build --force-recreate correlation`).

All but the last two add or remove alerts on stocks. The paper trader halves a name with a recent alert from a family graded as a strong
mover (services/agents/auto_trader.py `_risk_weights`), so turning one on changes position sizes and needs the owner's approval. Most of
them also change what the rule trials record; the trials that start again when one is turned on are named beside each.

The last two publish links that failed their own checks on synthetic prices and stay off unless the method is replaced."""
import os
from itertools import combinations
from typing import List

from shared.utils import collection_switches

# Admit feeds that are late by design (shared/utils/feed_lateness.py). Trials: block then fall, development with activity,
# second leg.
LATE_FEEDS = "CORRELATION_LATE_FEEDS"
# Admit volume spikes from the radar's bars that are 15 to 30 minutes old. Trials: every rule that reads a volume spike.
LATE_RADAR = "CORRELATION_LATE_RADAR"
# Apply a clause's shared-subject, peer or falling-price condition before the strongest 50 rows are kept. Trials: asset move with news,
# with odds and with ships, sector wave with cause, peer contagion, crypto sharp move cause, crypto exchange inflow, development with
# activity.
JOIN_BEFORE_CUT = "CORRELATION_JOIN_BEFORE_CUT"
# Run the rules once for each distinct set of labels in a batch instead of on one event carrying all of them. Trials: insider sale and
# fall, opening call buy, opportunistic insider buy.
SEPARATE_LABELS = "CORRELATION_SEPARATE_LABELS"
# One story is enough for a clause that lists alternatives. Trials: sector wave with cause, crypto sharp move cause.
ONE_CAUSE_ENOUGH = "CORRELATION_ONE_CAUSE_ENOUGH"
# Accounting red flags. One switch for both services: collector-filings sends a flagged 8-K at the SEC's acceptance time
# (shared/utils/collection_switches.py), and here a flag that still carries only a day, as every late-filing notice does, is dated by its
# arrival and cannot set off a rule that says something came before it. Trials: shock after filing, move before filing, news after shock,
# sector wave with cause.
DATED_RED_FLAGS = collection_switches.RED_FLAGS_LIVE
# The same for FDA approvals and short-volume spikes. Trials: every trial that reads a market_anomaly or regulatory_event.
DATED_RELEASES = "CORRELATION_DATED_RELEASES"
# Measure a cascade's hour by when its events happened, not by when they were read. Trials: none; it raises the cascade alerts.
CASCADE_EVENT_TIME = "CORRELATION_CASCADE_EVENT_TIME"
# Give back a region's six-hour block when the alert holding it was then refused by the exposure or session check, so nobody was told. An
# alert that meets a block whose own alert is still being stored waits for that save, and takes the block over when it fails (25 Dec 2026).
# Trials: none; the regional rules only.
RELEASE_UNSENT = "CORRELATION_RELEASE_UNSENT"
# A FINRA short-volume spike is no longer read as the price move of "Price move before a company filing". Trials: that rule's alerts; its
# nightly counts never held such events, because they carry only a day.
SHORT_VOLUME_NOT_A_MOVE = "CORRELATION_SHORT_VOLUME_NOT_A_MOVE"

# "Informed trading sequence" and "Dark pool and options flow accumulation" need their trades to point the same way, and an insider's planned or
# routine sale no longer counts (shared/utils/trade_side.py). A trade whose side is unknown cannot take part. Trials: none; both rules' own alerts.
SAME_SIDE = "CORRELATION_SAME_SIDE"

# GRANGER_CAUSES links: the test passed 19% to 61% of pairs with no lead between them.
PUBLISH_GRANGER = "CORRELATION_PUBLISH_GRANGER"
# Sector-to-sector HAWKES_EXCITES links: found none of 12 planted leads.
PUBLISH_SECTOR_HAWKES = "CORRELATION_PUBLISH_SECTOR_HAWKES"

ALL = (LATE_FEEDS, LATE_RADAR, JOIN_BEFORE_CUT, SEPARATE_LABELS, ONE_CAUSE_ENOUGH, DATED_RED_FLAGS, DATED_RELEASES, CASCADE_EVENT_TIME,
       RELEASE_UNSENT, SHORT_VOLUME_NOT_A_MOVE, SAME_SIDE, PUBLISH_GRANGER, PUBLISH_SECTOR_HAWKES)

# Fixes that change neither what a rule matches nor what a trial records (Option D10a): turning one on or off continues a rule's daily counts.
# They stay in the stored label, which says what was on; the readers of the label compare series, not text (30 Dec 2026).
OPERATIONAL = (CASCADE_EVENT_TIME, RELEASE_UNSENT)


def on(name: str) -> bool:
    return os.getenv(name, "0").strip() == "1"


def settings_now() -> str:
    """The switches that are on, as stored beside a count or an alert: a different set starts a new series, the OPERATIONAL ones aside."""
    return ",".join(n for n in ALL if on(n)) or "none"


def series_of(label: str) -> str:
    """The label without the OPERATIONAL switches: two labels are one series when these are equal."""
    return ",".join(n for n in label.split(",") if n not in OPERATIONAL) or "none"


def same_series(label: str) -> List[str]:
    """Every label settings_now() can store for the series of `label`, for a query that compares stored text."""
    names = set(series_of(label).split(",")) - {"none"}
    subsets = [set(c) for n in range(len(OPERATIONAL) + 1) for c in combinations(OPERATIONAL, n)]
    return [",".join(n for n in ALL if n in names | extra) or "none" for extra in subsets]

"""Collection behaviour that is built and tested but off until someone turns it on (24 Dec 2026). Set the variable to 1 in `.env` and recreate the
service named beside it.

Each can add or change events that the alert rules read, and the paper trader halves a name with a recent alert from some families and vetoes a name
with certain 8-Ks, so turning one on can change positions and needs the owner's approval."""
import os

# Publish a listed company's 8-K when its name is not matched but its company number is (collector-filings). The trader's 8-K veto then sees more names.
MATCH_BY_CIK = "EDGAR_MATCH_BY_CIK"
# Send every item of an 8-K on, not only the first the feed lists (collector-filings). The trader's veto then sees a delisting, bankruptcy or
# withdrawn-accounts item that comes second; red flags, filing scores, the filing reader and what the agents read change too. The 8-K record
# (eight_k_filings) keeps every item either way.
ALL_ITEMS = "EDGAR_ALL_ITEMS"
# Publish a flagged 8-K as soon as it is stored, with the SEC's acceptance time, instead of at the next bridge pass dated midnight, which the
# correlator refuses as too old (collector-filings). Correlation reads it too, for flags that carry no time (correlation_switches.py).
RED_FLAGS_LIVE = "RED_FLAGS_LIVE"
# Stamp a public record dated today with the time it is sent instead of midnight UTC, so the correlator reads it (collector-civic).
BRIDGE_LIVE_TIMES = "BRIDGE_LIVE_TIMES"
# Judge a bank against its own earlier quarters instead of fixed limits that large banks always exceed (collector-filings).
FDIC_OWN_HISTORY = "FDIC_OWN_HISTORY"
# Compare funding between OKX and Kraken, which answer from the United States, beside Binance and Bybit, which refuse (collector-crypto).
DIVERGENCE_OPEN_VENUES = "CRYPTO_DIVERGENCE_OPEN_VENUES"
# Spread OpenSky's daily allowance over the day instead of using it up in the first hours (collector-adsb).
OPENSKY_PACE = "OPENSKY_PACE"
# Let the trades read from House members' reports reach alerts, patterns, the company graph, the agents' evidence and the stock page's score
# (collector-civic, pattern-runner, factor-model, api-gateway). On unless set to 0 (the owner, 25 Dec 2026: "switch everything on, lets test").
# At 0 the pages list them and nothing else uses them.
HOUSE_TRADES_LIVE = "HOUSE_TRADES_LIVE"

# Judge silence by area: ships by the area they were last heard in, and an emptied air corridor or a military surge by whether OpenSky still hears
# that area (collector-ais, enrichment, collector-sar, collector-adsb). Off, each case is counted and logged and the event goes out as before.
# Ships read from Open Waters are always judged by area.
AREA_SILENCE = "AREA_SILENCE_CHECK"
# Read ships from Open Waters AIS instead of AISStream, which closes on 31 December 2026 (collector-ais). No account and no key.
OPEN_WATERS_AIS = "OPEN_WATERS_AIS"

ALL = (MATCH_BY_CIK, ALL_ITEMS, RED_FLAGS_LIVE, BRIDGE_LIVE_TIMES, FDIC_OWN_HISTORY, DIVERGENCE_OPEN_VENUES, OPENSKY_PACE, HOUSE_TRADES_LIVE, AREA_SILENCE, OPEN_WATERS_AIS)
ON_UNLESS_SET = frozenset({HOUSE_TRADES_LIVE})


def on(name: str) -> bool:
    value = os.getenv(name, "").strip()
    return name in ON_UNLESS_SET if not value else value == "1"

"""The watchlist keys, in one place, because the last time they were not.

`sentinel:watched:equities` is written and read by six modules and had a named
constant in exactly one of them. One site in the quant engine typed
`sentinel:watched:watchlist:` instead. The zrange came back empty on every
call, `watched_set` resolved to None, and
`generate_covered_call_recommendation` skips its scoping check entirely when
that argument is None -- so the covered-call overlay was evaluated for every
ticker rather than the 44 on the watchlist. It failed open, which is why
nothing ever looked wrong.

`sentinel:watched:vessels` had the opposite problem: a constant in the maritime
enricher and two hand-typed copies in the anomaly scorer. Importing it from the
enricher is not available -- maritime imports `lift_score` from the scorer, so
the two cannot import each other. A key convention shared by two modules
belongs in neither of them.

Both sides of every watchlist read the same name from here now.
"""
from __future__ import annotations

import os

# Tickers the platform is actively tracking. A sorted set, scored by the time
# the ticker was last promoted, so the radar agent can evict the coldest.
WATCHED_EQUITIES_KEY = "sentinel:watched:equities"

# How many names are watched. This is not a feed's slot count: the writers once trimmed the list to 46 or 51 because Finnhub's free socket
# takes 50 symbols, so one vendor's limit capped everything the platform watched. Each feed takes its own share of this list instead:
# Finnhub 50 trade-tick slots and Alpaca 30 trade-and-quote slots (live_focus.py), Alpaca's minute-bar stream every name (no symbol cap),
# and batched Alpaca snapshots for the names the Finnhub socket is not carrying. Loops with their own budget read newest first.
WATCHLIST_MAX = max(50, int(os.getenv("WATCHLIST_MAX", "150")))
# zremrangebyrank's stop rank that leaves the newest WATCHLIST_MAX members.
WATCHLIST_TRIM_STOP = -(WATCHLIST_MAX + 1)
# The radar agent prunes from here, leaving room for the writers that add between prunes.
WATCHLIST_PRUNE_AT = WATCHLIST_MAX * 9 // 10

# Hulls flagged by sanctions screening or by appearing in a headline, so a
# vessel is recognised the way a watched ticker is.
WATCHED_VESSELS_KEY = "sentinel:watched:vessels"
WATCHED_VESSELS_TTL_SEC = 30 * 86400

__all__ = [
    "WATCHED_EQUITIES_KEY",
    "WATCHLIST_MAX",
    "WATCHLIST_PRUNE_AT",
    "WATCHLIST_TRIM_STOP",
    "WATCHED_VESSELS_KEY",
    "WATCHED_VESSELS_TTL_SEC",
]

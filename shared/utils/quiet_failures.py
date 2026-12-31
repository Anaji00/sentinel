"""Counting the failures that are deliberately not raised.

Across `services/` and `shared/` there are 989 exception handlers. 116 swallow
silently with a bare `pass` -- 89 of them the exact form
`except Exception: pass` -- and 285 log only at DEBUG. The deployment runs at
LOG_LEVEL=INFO, set in .env and hardcoded in the services' own
`basicConfig(level=logging.INFO)`, and the running containers emit no DEBUG
lines at all. So roughly 401 of 989 handlers, about 41%, are guaranteed to
produce nothing observable when they fire.

That is the mechanism behind most of the defects this audit found. The backtest
cache write that could not create a task on a worker thread, the graph backfill
that never ran, the 13F deduplication, the counterparty degree that stayed zero
because three Redis commands were missing from a test double, the movement
score that fell back to its base on every filing -- each reported success and
did nothing, because the handler that knew otherwise was speaking at a level
nobody was listening to.

The answer is not to raise every one of them to WARNING: most are genuinely
recoverable and the log would become unreadable, which is its own way of
hiding things. What is missing is a *count*. A handler that fires twice a week
is noise; the same handler firing four hundred times an hour is a broken
subsystem reporting success, and only the second one needs a human.

    from shared.utils.quiet_failures import swallowed

    try:
        ...
    except Exception as e:
        swallowed("enrichment.tradfi_bars_persist", e, logger)

The counters live in-process and are exposed through `snapshot()`, so a health
endpoint or a heartbeat can surface them without any handler having to decide
in advance how loud it should be.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from typing import Dict, Optional

_LOCK = threading.Lock()
_COUNTS: Dict[str, int] = {}
_FIRST_SEEN: Dict[str, float] = {}
_LAST_SEEN: Dict[str, float] = {}
_LAST_REPORTED: Dict[str, float] = {}

# Per-variant escalation ladders. A site that fires for two unrelated reasons
# shares one counter, so the frequent reason decides when the site escalates
# and the rare one is only ever seen by luck: the rule synthesiser correctly
# refuses ~150 rule-firings an hour, and the single genuinely unroutable shape
# underneath them appeared in the log once, as the 135th call. Keying the
# ladder by variant gives each shape its own count of one, which is the
# occurrence this module exists to make visible.
_VARIANT_COUNTS: Dict[str, int] = {}

# An unbounded key space would make this a leak. Past the cap, new variants
# fall back to the site ladder -- degraded to the old behaviour rather than
# growing without limit.
MAX_VARIANTS = int(os.getenv("QUIET_FAILURE_MAX_VARIANTS", "256"))

# How often one site may escalate to WARNING, however often it fires. A broken
# subsystem should say so; it should not say so four hundred times an hour.
ESCALATION_INTERVAL_SEC = float(os.getenv("QUIET_FAILURE_REPORT_SEC", "300"))

# Firing counts at which a site is escalated regardless of the interval, so the
# first occurrence and an obvious runaway are both visible immediately.
ESCALATION_COUNTS = (1, 10, 100, 1000)


def swallowed(
    site: str,
    exc: BaseException,
    logger: Optional[logging.Logger] = None,
    detail: str = "",
    variant: str = "",
) -> int:
    """Record a deliberately-not-raised failure. Returns the count for this site.

    Always counted. Logged at DEBUG every time, and escalated to WARNING on the
    first occurrence, at powers of ten, and at most once per interval after
    that -- so a rare recoverable failure stays quiet and a persistent one
    becomes impossible to miss without anyone having to predict which it would
    be.
    """
    count, escalate, ladder = _record(site, variant)
    log = logger or logging.getLogger("sentinel.quiet")
    suffix = f" ({detail})" if detail else ""
    if variant and ladder != count:
        suffix = f" [{variant} x{ladder} of {count}]" + suffix
    if escalate:
        log.warning(
            "Suppressed failure at %s has now fired %s time(s): %s: %s%s",
            site, count, type(exc).__name__, exc, suffix,
        )
    else:
        log.debug("Suppressed failure at %s (%s): %s%s", site, count, exc, suffix)
    return count


def _record(site: str, variant: str = "") -> tuple:
    """Bump the counter for a site and decide whether this firing escalates.

    Returns the site total, whether to escalate, and the ladder count that the
    decision was made on -- equal to the site total when no variant is given.
    """
    now = time.time()
    with _LOCK:
        count = _COUNTS.get(site, 0) + 1
        _COUNTS[site] = count
        _FIRST_SEEN.setdefault(site, now)
        _LAST_SEEN[site] = now

        key = site
        ladder = count
        if variant:
            vkey = f"{site}#{variant}"
            if vkey in _VARIANT_COUNTS or len(_VARIANT_COUNTS) < MAX_VARIANTS:
                _VARIANT_COUNTS[vkey] = ladder = _VARIANT_COUNTS.get(vkey, 0) + 1
                key = vkey

        last_reported = _LAST_REPORTED.get(key, 0.0)
        escalate = ladder in ESCALATION_COUNTS or (now - last_reported) >= ESCALATION_INTERVAL_SEC
        if escalate:
            _LAST_REPORTED[key] = now
    return count, escalate, ladder


def counts() -> Dict[str, int]:
    """Every site's total, for a short-lived process to hand to the service that started it."""
    with _LOCK:
        return dict(_COUNTS)


def add_counts(more: Dict[str, int]) -> None:
    """Adds another process's totals, which it has already logged itself."""
    now = time.time()
    with _LOCK:
        for site, n in more.items():
            _COUNTS[site] = _COUNTS.get(site, 0) + int(n)
            _FIRST_SEEN.setdefault(site, now)
            _LAST_SEEN[site] = now


def dropped(
    site: str,
    reason: str,
    logger: Optional[logging.Logger] = None,
    detail: str = "",
    variant: str = "",
) -> int:
    """Record an input discarded on purpose, where no exception was raised.

    The enricher dispatch chains end in a bare `return None`, and the crypto
    batch loop has no else branch at all, so an event whose `source` nothing
    matches is discarded without a log, a metric, or a dead letter. That is how
    every pre-market and after-hours equity bar was thrown away for as long as
    only `finnhub_equities` was routed, and how the OKX funding poller's output
    vanished after being collected correctly -- both found by accident, neither
    by anything the system said.

    A routing gap is not an error the same way an exception is: one unmatched
    source is a probe or a new collector still being wired up, and the same
    source unmatched ten thousand times is a feed being thrown away. The
    counting and escalation are shared with `swallowed` for exactly that
    reason.
    """
    count, escalate, ladder = _record(site, variant)
    log = logger or logging.getLogger("sentinel.quiet")
    suffix = f" ({detail})" if detail else ""
    if variant and ladder != count:
        suffix = f" [{variant} x{ladder} of {count}]" + suffix
    if escalate:
        log.warning(
            "Dropped input at %s, now %s time(s): %s%s", site, count, reason, suffix,
        )
    else:
        log.debug("Dropped input at %s (%s): %s%s", site, count, reason, suffix)
    return count


def noted(
    site: str,
    reason: str,
    logger: Optional[logging.Logger] = None,
    detail: str = "",
    variant: str = "",
) -> int:
    """Record something worth counting that is neither a failure nor a drop.

    Same counting and escalation as `dropped`, worded as what it is. The agent
    tier counted slow dispatches with `dropped` for the rate limiting, so every
    macro brief that took more than the threshold and was then published
    successfully logged "Dropped input at ...slow_dispatch" -- telling an
    operator the brief was thrown away when it had just gone out.
    """
    count, escalate, ladder = _record(site, variant)
    log = logger or logging.getLogger("sentinel.quiet")
    suffix = f" ({detail})" if detail else ""
    if variant and ladder != count:
        suffix = f" [{variant} x{ladder} of {count}]" + suffix
    if escalate:
        log.info("Noted at %s, now %s time(s): %s%s", site, count, reason, suffix)
    else:
        log.debug("Noted at %s (%s): %s%s", site, count, reason, suffix)
    return count


def snapshot() -> Dict[str, Dict[str, float]]:
    """Every site that has swallowed a failure, with counts and timings."""
    with _LOCK:
        return {
            site: {
                "count": _COUNTS[site],
                "first_seen": _FIRST_SEEN.get(site, 0.0),
                "last_seen": _LAST_SEEN.get(site, 0.0),
            }
            for site in sorted(_COUNTS, key=lambda k: -_COUNTS[k])
        }


def heartbeat_line(top: int = 3) -> str:
    """The busiest suppressed sites, short enough to append to a heartbeat.

    `snapshot()` existed from the day this module was written and nothing ever
    called it, so the counters counted into a dictionary no one read -- which
    is the failure mode the module was built to end, reproduced by the module
    itself. A heartbeat already prints once a minute in every service and is
    the one surface guaranteed to exist in all of them.

    Empty string when nothing has fired, so a healthy heartbeat is unchanged.
    """
    snap = snapshot()
    if not snap:
        return ""
    worst = list(snap.items())[:max(1, top)]
    body = " ".join(f"{site}={int(d['count'])}" for site, d in worst)
    more = len(snap) - len(worst)
    return f" | suppressed: {body}" + (f" (+{more} more)" if more > 0 else "")


def reset() -> None:
    """Clear the counters. For tests."""
    with _LOCK:
        _COUNTS.clear()
        _FIRST_SEEN.clear()
        _LAST_SEEN.clear()
        _LAST_REPORTED.clear()
        _VARIANT_COUNTS.clear()

"""Putting `subject:` and `zone:` tags on an event before it is stored (15 December 2026).

Two writers skipped the enrichment loop and so never got them: the vessel gap detector and the stock-news scorer. 57 dark-vessel
events and 84 Alpaca headlines in 26 hours carried an `exposes:` tag and no subject. The loop and both writers now share this one
function, so the rule lives in one place.
"""
from __future__ import annotations

import logging
from typing import List, Mapping, Optional

from shared.models import NormalizedEvent
from shared.utils.conflict_zones import region_zone_tags
from shared.utils.market_entities import country_code
from shared.utils.quiet_failures import swallowed
from shared.utils.subject_links import subjects_of

logger = logging.getLogger("shared.subject_tagging")


def add_zone_tags(e: NormalizedEvent) -> None:
    """The `zone:<id>` tag of each conflict zone the event's region belongs to."""
    for ztag in region_zone_tags(getattr(e, "region", None)):
        if ztag not in e.tags:
            e.tags.append(ztag)


def add_subjects(e: NormalizedEvent, names: Mapping[str, str]) -> None:
    """What the event bears on, as `subject:` tags. A failure is counted and the event is stored without them."""
    try:
        primary = e.primary_entity
        kind = getattr(primary, "type", None)
        e.tags.extend(t for t in subjects_of(
            str(getattr(e.type, "value", e.type)), e.tags, getattr(primary, "id", None), getattr(kind, "value", kind),
            e.headline, names) if t not in e.tags)
    except Exception as exc:
        swallowed("enrichment.add_subjects", exc, logger)


def tag_event(e: NormalizedEvent, names: Mapping[str, str]) -> None:
    """Zone tags first, because a zone is itself a subject, then the subjects."""
    add_zone_tags(e)
    add_subjects(e, names)


def with_subjects(event_type: str, tags: List[str], names: Mapping[str, str]) -> List[str]:
    """A row's tags plus the subjects they imply, for rows written as SQL rather than as an event object."""
    try:
        return list(tags) + [t for t in subjects_of(event_type, tags, None, None, None, names) if t not in tags]
    except Exception as exc:
        swallowed("shared.subject_tagging.with_subjects", exc, logger)
        return list(tags)


STOCK_SUBJECT = "subject:stock:"
_NOT_A_SUBJECT = frozenset({"media_source", "unknown", ""})


def stock_from_tags(primary_id: Optional[str], primary_type: Optional[str], source: Optional[str], tags: List[str],
                    names: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """The one stock a headline is about, when its primary subject is the publisher or an unresolved name; else None.

    189 Seeking Alpha and 95 Yahoo headlines in the week to 16 Dec 2026 named their publisher as the subject, and 713 more had
    no usable type, although the news enricher had tagged their stock ("Alkermes gains on mid-stage trial win"). Only a single
    stock tag is trusted: a story tagging two is about a deal or a comparison, and which one is its subject is not ours to guess.

    The name finder also takes companies for places (Cisco, Newmont, Carvana, Las Vegas Sands): a `country` subject is refiled when it is
    that one stock's own name in `names` and no country's (24 Dec 2026).
    """
    kind = str(primary_type or "").lower()
    pid = str(primary_id or "").strip().lower()
    stocks = list(dict.fromkeys(t[len(STOCK_SUBJECT):].upper() for t in tags if str(t).startswith(STOCK_SUBJECT)))
    misread = kind == "country" and len(stocks) == 1 and not country_code(pid) and (names or {}).get(pid, "").upper() == stocks[0]
    if kind not in _NOT_A_SUBJECT and not misread and not (pid and pid == str(source or "").strip().lower()):
        return None
    return stocks[0] if len(stocks) == 1 and stocks[0] else None


__all__ = ["add_subjects", "add_zone_tags", "stock_from_tags", "tag_event", "with_subjects"]

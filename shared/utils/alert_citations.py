"""The events an alert rests on, opened for a reader: what each one was, where it came from, a link, and how long before or after the trigger
it happened (24 Dec 2026). The alert stored the ids and the page showed none of them. An event that is no longer stored is listed as such,
never left out.

Pure: a stored alert and its event rows in, plain records out."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional
from urllib.parse import urlsplit

from shared.utils.alert_cited import noun

METRIC_KEY = "evidence"                      # what the correlation engine records about the evidence; absent on older and other alerts
LOOKBACK = timedelta(days=45)                # past the longest rule window (1,008 hours), so the lookup stays in few chunks
LOOKAHEAD = timedelta(days=1)
MAX_FACTS = 3
MAX_NUMBERS = 4
CITES_ALERTS = frozenset({"PATTERN_CASE_JOINED"})     # its supporting ids name earlier alerts, not events
_SUMMARY = "This is a summary of earlier alerts, so no single event set it off."
_PEERS = "This was worked out from prices against the stock's peers, so no single stored event set it off."
# Alerts no event sets off: the producer fills the trigger column with an id of its own making. A theme alert does so only when no
# headline is tied to it. A test holds this list against every producer.
_NO_EVENT = {
    "PATTERN_DIGEST": _SUMMARY, "THEME_FOLLOWUP": _SUMMARY,
    "DIVERGENCE_NEWS": _PEERS, "DIVERGENCE_UNEXPLAINED": _PEERS, "DIVERGENCE_OFF_HOURS": _PEERS,
    "STALE_FACTOR_ENGINE": "A check on the system itself raised this, not a market event.",
    "STALE_AUTO_TRADER": "A check on the system itself raised this, not a market event.",
    "USER_SCENARIO_REQUEST": "This scenario was asked for by a person, not set off by an event.",
}
_THEMES = frozenset({"THEME_MOVE", "THEME_ROTATION", "GROUP_MOVE", "MODEL_LINK", "STOCK_CATALYST"})
_ORDERS = ("evidence_first", "trigger_first", "mixed")


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _list(value: Any) -> List[Any]:
    return list(value) if isinstance(value, (list, tuple)) else []


def _int(value: Any) -> Optional[int]:
    return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def web_link(url: Any) -> Optional[str]:
    """The address when it is an ordinary web page, else None: the text comes from feeds."""
    text = str(url or "").strip()
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    return text if parts.scheme in ("http", "https") and parts.netloc else None


def no_event(alert: Mapping[str, Any]) -> Optional[str]:
    """Why no stored event set this alert off, in words; None when one did and the trigger id names it."""
    rule = str(alert.get("rule_id") or "")
    if rule in _NO_EVENT:
        return _NO_EVENT[rule]
    if rule.startswith("PATTERN_"):
        return "A pattern check worked this out from stored data, so no single event set it off."
    if rule in _THEMES and not _list(alert.get("supporting_headlines")) and not _list(alert.get("supporting_event_ids")):
        return "This was worked out from prices. No headline was tied to it, so no event is cited."
    return None


def cited_ids(alert: Mapping[str, Any]) -> List[str]:
    """The trigger when an event set the alert off, then the supporting events in stored order (the quoted ones lead), once each."""
    trigger = None if no_event(alert) else alert.get("trigger_event_id")
    return list(dict.fromkeys(str(i) for i in [trigger, *_list(alert.get("supporting_event_ids"))] if i))


def cites_alerts(alert: Mapping[str, Any]) -> bool:
    return str(alert.get("rule_id") or "") in CITES_ALERTS


def support(metrics: Any) -> Dict[str, Any]:
    """The alert's evidence in counts, for the list. A figure the alert does not carry is None, which means not recorded, not zero."""
    m = _map(metrics)
    ev = _map(m.get(METRIC_KEY))
    order = ev.get("order")
    return {"events": _int(m.get("supporting_event_count")),
            "distinct_events": _int(ev.get("distinct_events")),
            "sources": _int(ev.get("independent_sources")) if "independent_sources" in ev else _int(m.get("distinct_sources")),
            "repeats": _int(m.get("episode_prior_repeats")),
            "probation": m.get("probation") is True,
            "order": order if order in _ORDERS else None,
            "gap_minutes": _int(ev.get("gap_minutes"))}


def rarity(metrics: Any) -> Optional[Dict[str, int]]:
    """In how many of the last weeks the rule would also have matched this stock; None when it was not checked."""
    r = _map(_map(_map(metrics).get(METRIC_KEY)).get("rule_rarity"))
    matched, checked = _int(r.get("weeks_matched")), _int(r.get("weeks_checked"))
    return {"weeks_matched": matched, "weeks_checked": checked} if matched is not None and checked else None


def _story(details: Any, corroboration: Any) -> Dict[str, Any]:
    """What the enricher read in a headline: facts with their status, figures as written, and which outlets report the opposite."""
    story = _map(_map(details).get("story"))
    facts = [{k: (str(f[k]) if f.get(k) else None) for k in ("what", "who", "ticker", "direction", "status")}
             for f in _list(story.get("facts"))[:MAX_FACTS] if isinstance(f, Mapping) and f.get("what")]
    numbers = [str(n["text"]) for n in _list(story.get("numbers"))[:MAX_NUMBERS] if isinstance(n, Mapping) and n.get("text")]
    return {"facts": facts, "numbers": numbers, "disputed_by": [str(x) for x in _list(_map(corroboration).get("disputed_by"))]}


def moment(value: Any) -> Optional[datetime]:
    """A stored time, which the database layer hands over as ISO text; UTC when it names no zone."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _date_only(at: datetime) -> bool:
    """Midnight UTC exactly is how a source that gives only a day is stored."""
    utc = at.astimezone(timezone.utc)
    return (utc.hour, utc.minute, utc.second, utc.microsecond) == (0, 0, 0, 0)


def _minutes(at: Optional[datetime], trigger_at: Optional[datetime]) -> Optional[int]:
    if at is None or trigger_at is None or _date_only(at) or _date_only(trigger_at):
        return None
    return round((at - trigger_at).total_seconds() / 60)


def opened(alert: Mapping[str, Any], events: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """The alert's trigger and cited events (or earlier alerts, in the same columns), each opened or marked as no longer stored."""
    rows: Dict[str, Mapping[str, Any]] = {}
    for e in events:
        rows.setdefault(str(e["event_id"]), e)
    metrics = alert.get("metrics_summary")
    noted = {str(i["event_id"]): i for i in _list(_map(_map(metrics).get(METRIC_KEY)).get("items"))
             if isinstance(i, Mapping) and i.get("event_id")}
    basis = no_event(alert)
    trigger = str(alert["trigger_event_id"]) if alert.get("trigger_event_id") and not basis else None
    trigger_at = moment(rows[trigger].get("occurred_at")) if trigger in rows else None
    items: List[Dict[str, Any]] = []
    for eid in cited_ids(alert):
        row, note = rows.get(eid), noted.get(eid, {})
        kind = str((row or note).get("type") or "") or None
        item: Dict[str, Any] = {"event_id": eid, "role": "trigger" if eid == trigger else "supporting", "stored": row is not None,
                                "kind": noun(kind) if kind else None, "source": (row or note).get("source") or None,
                                "copies": _int(note.get("copies"))}
        at = moment(row.get("occurred_at")) if row else None
        # A noted null is the engine saying that the source gave only a day.
        minutes = 0 if eid == trigger else _int(note["minutes_from_trigger"]) if "minutes_from_trigger" in note else _minutes(at, trigger_at)
        item.update(occurred_at=at, date_only=bool(at and _date_only(at)), minutes_from_trigger=minutes,
                    headline=(str(row.get("headline") or row.get("summary") or "").strip() or None) if row else None,
                    entity=(row.get("primary_entity_name") or row.get("primary_entity_id")) if row else None,
                    url=web_link(row.get("url")) if row else None, **_story((row or {}).get("source_details"), (row or {}).get("corroboration")))
        items.append(item)
    return {"correlation_id": str(alert["correlation_id"]), "detected_at": alert.get("detected_at"), "basis": basis,
            "cites": "alerts" if cites_alerts(alert) else "events", "items": items,
            "stored": sum(i["stored"] for i in items), "missing": sum(not i["stored"] for i in items),
            "support": support(metrics), "rarity": rarity(metrics)}


__all__ = ["LOOKAHEAD", "LOOKBACK", "METRIC_KEY", "cited_ids", "cites_alerts", "moment", "no_event", "opened", "rarity", "support", "web_link"]

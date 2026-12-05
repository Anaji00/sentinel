"""
shared/utils/altdata_events.py

Notable alternative-data readings as events of type alt_data_reading. Pure.

Context only. Every one has anomaly_score 0, the type is in CONTEXT_ONLY_TYPES, so the correlation engine never takes it in and no agent is
dispatched on it, and it is in no signal family. It is stored, searchable and shown. The tests of these feeds against returns all failed.
"""
from __future__ import annotations

import math
import uuid
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Mapping, Sequence

from shared.models.events import Entity, EntityType, EventType, NormalizedEvent
from shared.utils import altdata_portwatch as pw
from shared.utils.altdata_map import TOTAL

SOURCE = "altdata"
CONTEXT_TAGS = ["alt_data", "context_only"]
CHOKEPOINT_MOVE_PCT, BAND_PCT = 25.0, 25.0
ATTENTION_TIMES_USUAL, ATTENTION_PER_DAY = 5.0, 3
# A reading older than this when first seen is history, not news: the first load must not flood the feed.
FRESH_DAYS = {"chokepoint": 14, "retail": 21, "gscpi": 45, "attention": 2}


def event_id(key: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"sentinel:altdata:{key}"))


def _event(key: str, day: date, entity: Entity, headline: str, summary: str, tags: List[str]) -> NormalizedEvent:
    return NormalizedEvent(
        event_id=event_id(key), type=EventType.ALT_DATA_READING, source=SOURCE,
        occurred_at=datetime(day.year, day.month, day.day, tzinfo=timezone.utc), primary_entity=entity,
        headline=headline, summary=summary, tags=CONTEXT_TAGS + tags, anomaly_score=0.0,
    )


def chokepoint_events(rows: Sequence[Mapping[str, Any]], today: date) -> List[NormalizedEvent]:
    """A chokepoint whose 28-day transits differ by a quarter or more from a year earlier; once a month for each such state."""
    daily: Dict[str, Dict[date, float]] = {}
    names: Dict[str, str] = {}
    for r in rows:
        if r["n_total"] is not None:
            daily.setdefault(r["entity_id"], {})[r["obs_date"]] = float(r["n_total"])
            names[r["entity_id"]] = r["name"]
    out = []
    for entity, series in daily.items():
        end = max(series)
        change = pw.year_on_year(series, end)
        if change is None or (today - end).days > FRESH_DAYS["chokepoint"]:
            continue
        pct = (math.exp(change) - 1) * 100
        if abs(pct) < CHOKEPOINT_MOVE_PCT:
            continue
        band = int(pct / BAND_PCT)
        name = names[entity]
        out.append(_event(
            f"chokepoint:{entity}:{band}:{end:%Y-%m}", end, Entity(id=entity, type=EntityType.INFRASTRUCTURE, name=name),
            f"{name}: ship transits {pct:+.0f}% on a year earlier",
            f"Mean daily transits over the 28 days to {end} against the same days a year before. IMF PortWatch estimate from ship "
            "position signals, released weekly and open to revision. Context only.",
            ["shipping", "imf_portwatch"]))
    return out


def retail_events(rows: Sequence[Mapping[str, Any]], today: date) -> List[NormalizedEvent]:
    """One per Census release."""
    if not rows or (today - rows[0]["published_at"]).days > FRESH_DAYS["retail"]:
        return []
    yoy = {r["naics"]: (r["sales"] / r["sales_year_ago"] - 1) * 100 for r in rows}
    if TOTAL not in yoy:
        return []
    label = {r["naics"]: r["label"] for r in rows}
    sectors = sorted((v - yoy[TOTAL], k) for k, v in yoy.items() if len(k) == 3)
    published, period = rows[0]["published_at"], max(r["period"] for r in rows)
    spread = ""
    if sectors:
        spread = f" Strongest against the total: {label[sectors[-1][1]]} ({sectors[-1][0]:+.1f} points). Weakest: {label[sectors[0][1]]} ({sectors[0][0]:+.1f} points)."
    return [_event(
        f"retail:{rows[0]['release_period']}", published, Entity(id="US_RETAIL_SALES", type=EntityType.COUNTRY, name="US retail sales"),
        f"US retail sales {yoy[TOTAL]:+.1f}% on a year earlier ({period:%b %Y}, Census advance)",
        "US Census advance estimate, a survey by kind of business and not card data." + spread + " Context only.",
        ["retail_sales", "us_census"])]


def pressure_events(rows: Sequence[Mapping[str, Any]], today: date) -> List[NormalizedEvent]:
    """One per New York Fed vintage."""
    months = sorted(rows, key=lambda r: r["month"])[-2:]
    if len(months) < 2 or (today - months[-1]["vintage"]).days > FRESH_DAYS["gscpi"]:
        return []
    now, before = months[-1], months[0]
    return [_event(
        f"gscpi:{now['vintage']}", now["vintage"], Entity(id="GSCPI", type=EntityType.COUNTRY, name="Global supply-chain pressure"),
        f"Global supply-chain pressure {now['value']:+.2f} in {now['month']:%b %Y}, from {before['value']:+.2f}",
        "New York Fed Global Supply Chain Pressure Index; zero is average. © Federal Reserve Bank of New York, subject to the Terms of "
        "Use at newyorkfed.org. Context only.",
        ["supply_chain", "ny_fed"])]


def attention_events(rows: Sequence[Mapping[str, Any]], today: date) -> List[NormalizedEvent]:
    """The few companies read far more than usual; at most one a week for each."""
    hot = sorted((r for r in rows if math.exp(r["value"]) >= ATTENTION_TIMES_USUAL
                  and (today - r["day"]).days <= FRESH_DAYS["attention"]), key=lambda r: -r["value"])[:ATTENTION_PER_DAY]
    out = []
    for r in hot:
        year, week, _ = r["day"].isocalendar()
        out.append(_event(
            f"attention:{r['ticker']}:{year}-{week}", r["day"], Entity(id=r["ticker"], type=EntityType.INSTRUMENT, name=r["ticker"]),
            f"{r['ticker']}: Wikipedia readers {math.exp(r['value']):.1f}x usual over the past week",
            "Page views of the company's English article against its typical day over the eight weeks before. Attention only: a registered "
            "test found it says nothing about next week's return. Context only.",
            ["attention", "wikipedia"]))
    return out


__all__ = ["CONTEXT_TAGS", "SOURCE", "attention_events", "chokepoint_events", "event_id", "pressure_events", "retail_events"]

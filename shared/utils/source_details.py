"""
shared/utils/source_details.py

What an event would otherwise lose when it is stored (30 Nov 2026), kept in events.source_details.

Two losses, both measured. A sample of raw messages against their stored rows showed values each source sends that no enricher carries:
the radar's day move, previous close and gap; Polymarket's traded side; Kalshi's bids; a filing's acceptance time; satellite readings
whose numbers survived only as words in the summary. And three parts of the event model had no column at all, so whatever an enricher put
there ended at the insert.

A list per source, not the whole message: the archive holds millions of rows and the database has run out of memory once.

Pure: a raw payload in, a small dictionary out.
"""
from __future__ import annotations

import math
from typing import Any, Dict, Mapping, Optional

# Source (as the raw message names it, lower-cased) -> the payload fields to keep. "*" keeps every short value of a source whose whole
# message is a handful of readings.
KEEP: Dict[str, tuple] = {
    "alpaca_quant_radar": ("day_pct", "prev_close", "gap_pct", "day_open", "intraday_pct", "times_usual_volume", "usual_volume_days"),
    "polymarket": ("asset_label", "side", "event_title", "event_slug"),
    "kalshi": ("yes_bid", "no_bid"),
    "okx_swap": ("notional_usd", "baseline_multiple"),
    "sec_edgar": ("acceptance_time", "source_type"),
    "opensky": ("time_position", "last_contact", "zone_name", "macro_region"),
    "alpaca_extended_hours": ("tick_direction", "session", "trade_id", "exchange_code", "sale_conditions", "feed", "at_official_close"),
    "alpaca_options": ("larger_order",),
    "finnhub_equities": ("trade_time_ms", "sale_conditions"),
    "copernicus_sentinel1": ("*",),
    "nasa_firms": ("severity", "reliability_grade", "iso3", "event_type", "url"),
    "usgs": ("severity", "reliability_grade", "iso3", "event_type", "url"),
}
# Parts of NormalizedEvent that have no column of their own.
MODEL_PARTS = ("regulatory_data", "market_microstructure", "cross_domain_signals", "related_entities", "betting_data", "altitude_ft", "language",
               "story_id", "story")
# The usual value, not worth a byte on millions of rows.
USUAL = {"language": "en"}
MAX_TEXT = 300
MAX_FIELDS = 24


def _small(value: Any) -> Any:
    """A scalar, short enough to keep; None for anything else (a nested message is not a reading)."""
    if isinstance(value, bool) or isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        return value[:MAX_TEXT] or None
    return None


def keep_source_fields(source: str, payload: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    wanted = KEEP.get(str(source or "").strip().lower())
    if not wanted or not isinstance(payload, Mapping):
        return None
    names = list(payload)[:MAX_FIELDS] if wanted == ("*",) else wanted
    out = {name: kept for name in names if (kept := _small(payload.get(name))) is not None}
    return out or None


def stored_details(event: Any) -> Optional[Dict[str, Any]]:
    """What goes in events.source_details for one NormalizedEvent."""
    out: Dict[str, Any] = {}
    fields = getattr(event, "source_fields", None)
    if fields:
        out["source"] = dict(fields)
    for part in MODEL_PARTS:
        value = getattr(event, part, None)
        if value is None or value == "" or value == [] or value == {} or value == USUAL.get(part):
            continue
        dumped = [v.model_dump(mode="json") if hasattr(v, "model_dump") else v for v in value] if isinstance(value, list) else (
            value.model_dump(mode="json") if hasattr(value, "model_dump") else value)
        out[part] = dumped
    return out or None


__all__ = ["KEEP", "MODEL_PARTS", "keep_source_fields", "stored_details"]

"""One ship alert a day for each stretch of water, with the number of silent ships against normal. Pure; no I/O. Behind SHIP_ALERTS_BY_AREA=1.

Of the 159 ships silent for 12 hours or more on 30 and 31 December 2026 that were real ships, 145 were stopped or drifting and most were fishing
boats. Each could raise "Chokepoint AIS Evasion", and a model-written copy of it that asks for no common place. Here only a ship worth naming
raises the alert: a tanker, a cargo ship, one on a sanctions list, or one that was under way and is not a small craft by type. The rest are in the
count, so nothing is hidden.

Checked on 1 January 2027 against the 61 ships of that morning: 17 of the 59 silent ones were pleasure, fishing, passenger or work craft, 33 were heard
again within hours, and the Taiwan Strait had sent nothing since 23:55 UTC the night before. So small craft raise nothing, the line says how many
were heard again, and a day on which an area was not properly heard is no part of its normal.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Collection, Iterable, List, Mapping, Optional, Sequence

from shared.utils.maritime_behaviour import is_tanker
from shared.utils.regions import vessel_type_label
from shared.utils.sanctions import mmsi_to_country, sanctions_strength

RULE_ID = "rule_maritime_chokepoint_evasion"
REPLACES = frozenset({"syn_9ad9c726d6"})
WINDOW_SEC = 24 * 3600
UNDER_WAY_KNOTS = 3.0
NORMAL_DAYS = 14                # the area counts in Redis are kept 15 days (ais_area_store.py)
MIN_NORMAL_DAYS = 7             # fewer days and no normal is stated
HEARD_SHARE = 0.5               # a day with under half of the area's usual messages was not properly heard
# The first whole day (UTC) after the last change to which ships are counted, and under which name: SHIP_SIGNAL_FIXES took out the false silences on 1 January,
# and TERRITORY_OUTLINES and SHIP_NUMBERS_CHECKED go on by the end of 3 January 2027. If either goes on later, move this.
NORMAL_FROM = date(2027, 1, 4)
MAX_NAMED = 3
# Classes that go quiet as a habit. A sanctions listing still counts for them.
SMALL_CRAFT = frozenset({"PleasureCraft", "Sailing", "SailingVessel", "Fishing", "Passenger", "Dredging", "Diving", "Towing", "SpecialCraft"})
_LISTED = frozenset({"identified", "listed", "similar"})

# One row a ship silent in the last day, and one row a day before that on which any was.
_SHIP = "type = 'vessel_dark' AND coalesce(headline, '') !~ '^(PleasureCraft|Sailing(Vessel)?) '"
SILENT_SQL = f"""
    SELECT DISTINCT ON (primary_entity_id) primary_entity_id AS number, primary_entity_name AS name, primary_entity_flags AS flags,
           vessel_data->>'vessel_type' AS kind, vessel_data->>'speed_knots' AS knots, occurred_at AS at
    FROM events WHERE {_SHIP} AND region = $1 AND occurred_at > NOW() - INTERVAL '24 hours'
    ORDER BY primary_entity_id, occurred_at DESC"""
DAILY_SQL = f"""
    SELECT (occurred_at AT TIME ZONE 'UTC')::date AS day, count(DISTINCT primary_entity_id) AS silent
    FROM events WHERE {_SHIP} AND region = $1 AND occurred_at >= $2 AND occurred_at < date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
    GROUP BY 1"""


def worth_naming(kind: Optional[str], name: Optional[str], flags: Optional[Iterable[str]], knots: Any) -> bool:
    """Unknown speed is not "under way"; a flag state alone is not a listing. An unknown type under way counts: a ship can hide its type."""
    try:
        moving = knots is not None and float(knots) > UNDER_WAY_KNOTS
    except (TypeError, ValueError):
        moving = False
    if sanctions_strength(list(flags or [])) in _LISTED:
        return True
    return kind not in SMALL_CRAFT and (moving or is_tanker(kind, name) or kind == "CargoVessel")


def raises(event: Any) -> bool:
    """Whether this ship event may raise the alert for its waters."""
    entity, vessel = getattr(event, "primary_entity", None), getattr(event, "vessel_data", None)
    return worth_naming(getattr(vessel, "vessel_type", None), getattr(entity, "name", None), getattr(entity, "flags", None), getattr(vessel, "speed_knots", None))


def heard_days(messages: Mapping[date, int]) -> List[date]:
    """The days on which the area was properly heard. The day after a bad one is left out too: a silence across an outage is never reported, so its count
    is too low. No data is not zero ships."""
    usual = median([n for n in messages.values() if n > 0] or [0])
    good = {day for day, n in messages.items() if n > 0 and n >= HEARD_SHARE * usual}
    return sorted(day for day in good if day - timedelta(days=1) in good or day - timedelta(days=1) not in messages)


def normal(rows: Iterable[Mapping[str, Any]], heard: Iterable[date]) -> Optional[float]:
    """The middle count of the days the area was heard, a day without a silent ship being 0, or None before MIN_NORMAL_DAYS of them."""
    silent = {r["day"]: int(r["silent"] or 0) for r in rows}
    counts = [silent.get(day, 0) for day in heard]
    return float(median(counts)) if len(counts) >= MIN_NORMAL_DAYS else None


def _named(ship: Mapping[str, Any]) -> str:
    number, name = str(ship.get("number") or ""), " ".join(str(ship.get("name") or "").split())
    flag = mmsi_to_country(number)
    listed = ", sanctions list" if sanctions_strength(list(ship.get("flags") or [])) in _LISTED else ""
    return f"{vessel_type_label(ship.get('kind'))} {name or number}" + (f" ({flag}{listed})" if flag else " (sanctions list)" if listed else "")


def line(region: str, silent: Sequence[Mapping[str, Any]], usual: Optional[float], again: Collection[str] = (),
         no_data_since: Optional[float] = None) -> Optional[str]:
    """"Taiwan Strait: 9 ships went silent in the last 24 hours, normal is 4. 5 were heard again. Worth a look: ...". None when no silence was stored
    here. `again` holds the numbers of the ships heard since; `no_data_since` is set when the area itself has stopped reporting."""
    if not silent:
        return None
    against = "normal is not known yet" if usual is None else f"normal is {usual:g}"
    back = sum(str(s.get("number")) in again for s in silent)
    chosen: List[Mapping[str, Any]] = [s for s in silent if str(s.get("number")) not in again and worth_naming(s.get("kind"), s.get("name"), s.get("flags"), s.get("knots"))]
    chosen.sort(key=lambda s: (sanctions_strength(list(s.get("flags") or [])) not in _LISTED, not is_tanker(s.get("kind"), s.get("name")), s.get("kind") != "CargoVessel"))
    names = [_named(s) for s in chosen[:MAX_NAMED]]
    more = f" and {len(chosen) - len(names)} more" if len(chosen) > len(names) else ""
    return (f"{region}: {len(silent)} ship{'' if len(silent) == 1 else 's'} went silent in the last 24 hours, {against}."
            + (f" {back} {'was' if back == 1 else 'were'} heard again." if back else "")
            + (f" No ship data from here since {datetime.fromtimestamp(no_data_since, timezone.utc):%d %b %H:%M} UTC." if no_data_since is not None else "")
            + (f" Worth a look: {', '.join(names)}{more}" if names else ""))


__all__ = ["DAILY_SQL", "MIN_NORMAL_DAYS", "NORMAL_DAYS", "NORMAL_FROM", "REPLACES", "RULE_ID", "SILENT_SQL", "SMALL_CRAFT", "UNDER_WAY_KNOTS", "WINDOW_SEC", "heard_days", "line", "normal", "raises", "worth_naming"]

"""
shared/utils/ship_incidents.py

Reports of attacks on ships and daily strait crossings, as hormuz.data-tracking.net serves them. Pure parsing.

The incident reports are UKMTO's (Crown copyright, Open Government Licence v3.0); the site turns them into a table. The crossing counts are the
site's own, from ship position signals, under CC BY 4.0. Both credits must stand wherever the data is shown.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from shared.utils.altdata_series import Point

INCIDENTS_URL = "https://hormuz.data-tracking.net/api/incidents"
HORMUZ_DAILY_URL = "https://hormuz.data-tracking.net/api/crossings/daily?days=30"
BAB_DAILY_URL = "https://hormuz.data-tracking.net/api/bab/daily?days=30"
SWITCH = "SHIP_TRACKER_ENABLED"                          # shared with the ship pages' reader of the same site
FEED = "strait_tracker"                                  # altdata_fetch_log and alt_series
INCIDENTS_FEED = "ship_incidents"
INCIDENT_CREDIT = "UKMTO (ukmto.org), Crown copyright, Open Government Licence v3.0, via hormuz.data-tracking.net"
TRACKER_CREDIT = "hormuz.data-tracking.net (CC BY 4.0)"
# Before 25 Nov 2026 the site received almost no ships at Bab el-Mandeb: a day with fewer than this in the area is a day it could not see.
BAB_MIN_SHIPS_RECEIVED = 200

_COLUMNS = ("id", "type", "lat", "lon", "ts", "vessel_type", "place", "fire", "sunk", "abandoned", "casualty", "time_late", "text")
_HORMUZ_SERIES = {"inbound": "hormuz_in", "outbound": "hormuz_out"}


class Incident(BaseModel):
    incident_id: str                                     # UKMTO numbers restart each year, so the year is part of the id
    kind: str
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    occurred_at: datetime
    vessel_type: str
    place: str
    fire: bool
    sunk: bool
    abandoned: bool
    casualty: bool
    report: str


class Notice(BaseModel):
    """A ship named in a notice of an attack or seizure: the same answer's second list, which has no position."""
    model_config = ConfigDict(extra="ignore", coerce_numbers_to_str=True)

    name: str = Field(min_length=3)
    mmsi: Optional[str] = None
    date: str
    area: Optional[str] = None
    what: str
    source: Optional[str] = None


def parse_notices(payload: Mapping[str, Any]) -> Tuple[List[Notice], int]:
    """(the named ships, once each per day and event, and how many rows could not be read)."""
    out: Dict[Tuple[str, str, str], Notice] = {}
    unread = 0
    for row in payload.get("vessels") or ():
        try:
            n = Notice.model_validate(row)
        except ValidationError:
            unread += 1
            continue
        out[(n.name, n.date, n.what)] = n
    return list(out.values()), unread


def parse_incidents(payload: Mapping[str, Any]) -> List[Incident]:
    """Rows whose columns listed in `t.k` are positions in the string list `s`. A changed layout raises, so it is never read as no attacks."""
    table, words = payload.get("t"), payload.get("s")
    if not isinstance(table, Mapping) or not isinstance(words, list):
        raise ValueError("the incident answer has no table")
    names = list(table.get("c") or ())
    if missing := set(_COLUMNS) - set(names):
        raise ValueError(f"the incident table lacks {', '.join(sorted(missing))}")
    coded = {names[i] for i in table.get("k") or ()}
    out: Dict[str, Incident] = {}
    for raw in table.get("r") or ():
        r = {n: (words[v] if n in coded and v is not None else v) for n, v in zip(names, raw)}
        at = datetime.fromtimestamp(int(r["ts"]), tz=timezone.utc)
        key = f"{r['id']}/{at.year}"
        out[key] = Incident(incident_id=key, kind=str(r["type"]), lat=r["lat"], lon=r["lon"], occurred_at=at,
                            vessel_type=str(r["vessel_type"] or ""), place=str(r["place"] or ""), fire=bool(r["fire"]), sunk=bool(r["sunk"]),
                            abandoned=bool(r["abandoned"]), casualty=bool(r["casualty"]), report=str(r["text"] or "")[:4000])
    if not out:
        raise ValueError("the incident table is empty")
    return list(out.values())


def parse_hormuz_daily(rows: Sequence[Mapping[str, Any]], today: date) -> List[Point]:
    """Crossings in each direction per finished day. `in_strait` is ships present, not crossings, and is left out."""
    out = [Point(series=_HORMUZ_SERIES[r["direction"]], obs_date=date.fromisoformat(r["day"]), value=float(r["count"]))
           for r in rows if r.get("direction") in _HORMUZ_SERIES and date.fromisoformat(r["day"]) < today]
    if not out:
        raise ValueError("the Hormuz crossing answer holds no finished day")
    return out


def parse_bab_daily(payload: Mapping[str, Any], today: date) -> List[Point]:
    days = payload.get("days")
    if not isinstance(days, list):
        raise ValueError("the Bab el-Mandeb answer has no days")
    out: List[Point] = []
    for r in days:
        day = date.fromisoformat(r["day"])
        if day >= today or int(r["ships"]) < BAB_MIN_SHIPS_RECEIVED:
            continue
        out += [Point(series="bab_north", obs_date=day, value=float(r["northbound"])),
                Point(series="bab_south", obs_date=day, value=float(r["southbound"]))]
    if not out:
        raise ValueError("the Bab el-Mandeb answer holds no finished day with ships received")
    return out


__all__ = ["BAB_DAILY_URL", "BAB_MIN_SHIPS_RECEIVED", "FEED", "HORMUZ_DAILY_URL", "INCIDENTS_FEED", "INCIDENTS_URL", "INCIDENT_CREDIT",
           "Incident", "Notice", "SWITCH", "TRACKER_CREDIT", "parse_bab_daily", "parse_hormuz_daily", "parse_incidents", "parse_notices"]

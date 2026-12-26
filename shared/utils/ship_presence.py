"""Ships heard in an area each day, from Global Fishing Watch's AIS vessel presence reports. Pure; no I/O.

Our own AIS source has never heard a ship inside the strait of Hormuz: it listens from the shore. Global Fishing Watch also listens from
satellites and publishes, about four days late, how many hours each ship was heard in an area. It gives no position for a ship, so it
cannot name a hull in a picture; it says who was there that day with the transponder on. Free for non-commercial use (CC BY-NC 4.0).

A ship that is missing was not heard. That is not proof it was silent: a satellite has to be overhead, and busy water jams reception.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from shared.utils import ship_identity as si

DATASET = "public-global-presence:latest"
CREDIT = "Ships heard per day: Global Fishing Watch (CC BY-NC 4.0)."
# The newest whole day: the reports run to 96 hours ago.
DELAY_DAYS = 5
WINDOW_DAYS = 30
# The service gives up on a report after 100 seconds and asks for short periods.
DAYS_PER_REQUEST = 5
# A day with no ship at all is believed only once it is this old; until then it may not have been published yet.
EMPTY_AFTER_DAYS = 9
_TYPES = {"CARGO": "Cargo", "BUNKER": "Bunker or tanker", "FISHING": "Fishing", "PASSENGER": "Passenger", "CARRIER": "Reefer",
          "SUPPORT": "Support", "SEISMIC_VESSEL": "Survey"}


class PresenceRow(BaseModel):
    """One line of a report grouped by vessel and day."""
    model_config = ConfigDict(extra="ignore", coerce_numbers_to_str=True, populate_by_name=True)

    day: date = Field(alias="date")
    hours: float = Field(gt=0, allow_inf_nan=False)
    mmsi: Optional[str] = None
    imo: Optional[str] = None
    name: Optional[str] = Field(None, alias="shipName")
    flag: Optional[str] = None
    vessel_type: Optional[str] = Field(None, alias="vesselType")


@dataclass(frozen=True)
class Heard:
    """One ship heard in an area on one day."""
    ship_key: str
    day: date
    hours: float
    imo: Optional[str]
    mmsi: Optional[str]
    name: Optional[str]
    flag: Optional[str]
    vessel_type: Optional[str]


def report_request(box: Tuple[float, float, float, float], first: date, last: date) -> Tuple[Dict[str, str], Dict[str, Any]]:
    """(query, body) for the ships heard in a box (south, west, north, east) from `first` to `last`. One day more is asked for, since the
    documentation does not say whether the end date is included; `read_report` leaves it out."""
    south, west, north, east = box
    ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
    return ({"datasets[0]": DATASET, "date-range": f"{first.isoformat()},{(last + timedelta(days=1)).isoformat()}", "format": "JSON",
             "group-by": "VESSEL_ID", "temporal-resolution": "DAILY", "spatial-aggregation": "true"},
            {"geojson": {"type": "Polygon", "coordinates": [ring]}})


def read_report(body: Any, first: date, last: date, imos: Mapping[str, str]) -> Tuple[List[Heard], int]:
    """(ships per day, lines that name no ship or cannot be read). Raises ValueError when the answer is not a report at all: an answer in
    another shape is not an empty sea. `imos` gives the hull number we already hold for a radio number."""
    entries = body.get("entries") if isinstance(body, dict) else None
    if not isinstance(entries, list):
        raise ValueError("not a presence report")
    rows: List[PresenceRow] = []
    bad = 0
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("not a presence report")
        for lines in entry.values():
            if lines is not None and not isinstance(lines, list):
                raise ValueError("not a presence report")
            for line in lines or []:
                try:
                    row = PresenceRow.model_validate(line)
                except ValidationError:
                    bad += 1
                    continue
                if first <= row.day <= last:
                    rows.append(row)
    shared = si.shared_imos((si.clean_imo(r.imo), si.clean_mmsi(r.mmsi)) for r in rows)
    default = {imo for imo, numbers in shared.items() if len(numbers) > si.MAX_MMSI_PER_IMO}
    out: Dict[Tuple[str, date], Heard] = {}
    for r in rows:
        mmsi, imo = si.clean_mmsi(r.mmsi), si.clean_imo(r.imo)
        imo = imos.get(mmsi or "") or (None if imo in default else imo)
        key = si.ship_key(imo, mmsi)
        if key is None:
            bad += 1
            continue
        old = out.get((key, r.day))
        hours = min(24.0, r.hours + (old.hours if old else 0.0))
        out[(key, r.day)] = Heard(key, r.day, round(hours, 2), imo, mmsi or (old.mmsi if old else None),
                                  (r.name or "").strip() or (old.name if old else None), r.flag or (old.flag if old else None),
                                  _TYPES.get((r.vessel_type or "").upper()) or (old.vessel_type if old else None))
    return list(out.values()), bad


def days_to_read(done: Iterable[date], today: date) -> List[Tuple[date, date]]:
    """The days still to read as (first, last) spans, newest first, each short enough for one request."""
    have = set(done)
    spans: List[Tuple[date, date]] = []
    for back in range(DELAY_DAYS, DELAY_DAYS + WINDOW_DAYS):
        day = today - timedelta(days=back)
        if day in have:
            continue
        if spans and spans[-1][0] - day == timedelta(days=1) and (spans[-1][1] - day).days < DAYS_PER_REQUEST:
            spans[-1] = (day, spans[-1][1])
        else:
            spans.append((day, day))
    return spans


def finished_days(heard: Iterable[Heard], first: date, last: date, today: date) -> Dict[date, int]:
    """{day: ships} for the days that need no second look. A recent day without any ship is left out, so that it is asked for again."""
    count = {first + timedelta(days=i): 0 for i in range((last - first).days + 1)}
    for h in heard:
        count[h.day] += 1
    return {d: n for d, n in count.items() if n or (today - d).days >= EMPTY_AFTER_DAYS}


__all__ = ["CREDIT", "DATASET", "Heard", "PresenceRow", "days_to_read", "finished_days", "read_report", "report_request"]

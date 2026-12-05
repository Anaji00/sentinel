"""
shared/utils/altdata_portwatch.py

IMF PortWatch daily chokepoint transits and port calls. Pure parsing, revision detection and the weekly comparison.

Source: International Monetary Fund, PortWatch, https://portwatch.imf.org. These are estimates derived from ship position signals, and the
IMF rewrites the history when its method or vessel list changes, so every changed value is kept as a new row with the time it was first seen.
"""
from __future__ import annotations

import math
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel

VALUE_FIELDS = ("n_total", "n_tanker", "n_container", "n_dry_bulk", "n_general_cargo", "n_roro", "capacity", "import_tons",
                "import_container", "export_tons")
WINDOW_DAYS, YEAR_DAYS = 28, 364
MIN_WINDOW_DAYS = 25                      # a window with more holes than this has no mean


class PortDay(BaseModel):
    entity_id: str
    kind: str                             # "chokepoint" or "port"
    name: str
    obs_date: date
    n_total: Optional[int] = None
    n_tanker: Optional[int] = None
    n_container: Optional[int] = None
    n_dry_bulk: Optional[int] = None
    n_general_cargo: Optional[int] = None
    n_roro: Optional[int] = None
    capacity: Optional[int] = None        # chokepoints: tonnage capacity of the transiting ships
    import_tons: Optional[int] = None     # ports only
    import_container: Optional[int] = None
    export_tons: Optional[int] = None

    def values(self) -> Tuple[Optional[int], ...]:
        return tuple(getattr(self, f) for f in VALUE_FIELDS)


_CHOKEPOINT = {"n_total": "n_total", "n_tanker": "n_tanker", "n_container": "n_container", "n_dry_bulk": "n_dry_bulk",
               "n_general_cargo": "n_general_cargo", "n_roro": "n_roro", "capacity": "capacity"}
_PORT = {"n_total": "portcalls", "n_tanker": "portcalls_tanker", "n_container": "portcalls_container", "n_dry_bulk": "portcalls_dry_bulk",
         "n_general_cargo": "portcalls_general_cargo", "n_roro": "portcalls_roro", "import_tons": "import",
         "import_container": "import_container", "export_tons": "export"}


def _day(raw: Any) -> date:
    return date.fromisoformat(str(raw)[:10])


def parse_features(payload: Mapping[str, Any], kind: str) -> List[PortDay]:
    """An ArcGIS query response into rows. An error body raises, so a refused query is never read as an empty one."""
    if "error" in payload or "features" not in payload:
        raise ValueError(f"PortWatch query failed: {str(payload.get('error') or 'no features field')[:200]}")
    columns = _CHOKEPOINT if kind == "chokepoint" else _PORT
    out = []
    for feature in payload["features"]:
        a = feature.get("attributes") or {}
        out.append(PortDay(entity_id=a["portid"], kind=kind, name=a["portname"], obs_date=_day(a["date"]),
                           **{field: a.get(source) for field, source in columns.items()}))
    return out


def new_or_revised(fetched: Iterable[PortDay], stored: Mapping[Tuple[str, date], Tuple[Optional[int], ...]]) -> List[PortDay]:
    """Rows that are new, or whose figures differ from the last version stored."""
    return [r for r in fetched if stored.get((r.entity_id, r.obs_date)) != r.values()]


def last_sunday(d: date) -> date:
    """The Sunday strictly before d."""
    return d - timedelta(days=d.weekday() + 1)


def year_on_year(daily: Mapping[date, float], end: date, window: int = WINDOW_DAYS) -> Optional[float]:
    """log(mean of the `window` days ending `end` / mean of the same window 364 days earlier)."""
    def mean(last: date) -> Optional[float]:
        values = [daily[d] for d in (last - timedelta(days=i) for i in range(window)) if d in daily]
        return sum(values) / len(values) if len(values) >= min(MIN_WINDOW_DAYS, window) else None

    now, ago = mean(end), mean(end - timedelta(days=YEAR_DAYS))
    if not now or not ago or now <= 0 or ago <= 0:
        return None
    return math.log(now / ago)


def total_by_day(rows: Sequence[Mapping[str, Any]], field: str, expected_entities: int) -> Dict[date, float]:
    """The sum of `field` per day over all entities; a day with an entity missing is left out, not under-counted."""
    sums: Dict[date, float] = {}
    counts: Dict[date, int] = {}
    for r in rows:
        if r[field] is None:
            continue
        sums[r["obs_date"]] = sums.get(r["obs_date"], 0.0) + float(r[field])
        counts[r["obs_date"]] = counts.get(r["obs_date"], 0) + 1
    return {d: v for d, v in sums.items() if counts[d] >= expected_entities}


__all__ = ["MIN_WINDOW_DAYS", "PortDay", "VALUE_FIELDS", "WINDOW_DAYS", "YEAR_DAYS", "last_sunday", "new_or_revised", "parse_features",
           "total_by_day", "year_on_year"]

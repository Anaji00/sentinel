"""
shared/utils/gdelt_files.py

GDELT's bulk files, read into a count of conflict reports per zone and into headlines.

GDELT's search API refuses most requests, and GDELT itself points regular users to its files, which carry no request limit
(blog.gdeltproject.org/ukraine-api-rate-limiting-web-ngrams-3-0). Every 15 minutes it publishes:
  events    one file for English reports and one for the 65 languages it translates, about 35 KB each: who did what, where, and the
            article that said so;
  articles  the titles of what it read, about 1.5 MB, in the minutes just after.

The count is not the search API's (articles naming a place and a conflict word). It is the distinct articles from which GDELT coded a
threat, a show of force, fighting or mass violence placed in the zone, so a zone is compared only with its own days in this count.
Pure: bytes in, counts out.
"""
from __future__ import annotations

import gzip
import io
import json
import re
import zipfile
import zlib
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Set, Tuple

from shared.utils.conflict_zones import CONFLICT_TERMS, ZONES, zone_for_point, zones_for_text

# The bucket behind data.gdeltproject.org, whose own name has no valid certificate.
FILES_URL = "https://storage.googleapis.com/data.gdeltproject.org"
SLOT = timedelta(minutes=15)
SLOTS_A_DAY = 96
DAYS_KEPT = 8
# The translated file of a quarter hour follows about a quarter hour after the English one.
SLOT_READY_AFTER = timedelta(minutes=35)
# CAMEO root codes: threaten, exhibit force, fight, unconventional mass violence. Not 18 (assault), which is mostly ordinary crime.
CONFLICT_ROOTS = frozenset({"13", "15", "19", "20"})
_COLUMNS, _ROOT, _PLACE, _LAT, _LON, _URL = 61, 28, 52, 56, 57, 60
# A day needs three quarters of its files to be scaled to a whole one, and the usual level three such days.
MIN_DAY_SLOTS = 72
MIN_BASELINE_SLOTS = 3 * MIN_DAY_SLOTS

_PLACES = {z.zone_id: re.compile(r"\b(?:" + "|".join(re.escape(p) for p in (z.gdelt_places or z.keywords[:2])) + r")\b", re.IGNORECASE)
           for z in ZONES}
_TERMS = re.compile(r"\b(?:" + "|".join(CONFLICT_TERMS) + r")s?\b", re.IGNORECASE)


class FileError(ValueError):
    """The bytes are not the GDELT file they should be."""


def slot_key(slot: datetime) -> str:
    return slot.strftime("%Y%m%d%H%M%S")


def slot_time(key: str) -> datetime:
    return datetime.strptime(key, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)


def slots_due(now: datetime) -> List[datetime]:
    """Every quarter hour of the days kept that should be published by now, newest first."""
    ready = now - SLOT_READY_AFTER
    newest = ready.replace(minute=ready.minute - ready.minute % 15, second=0, microsecond=0)
    return [newest - n * SLOT for n in range(DAYS_KEPT * SLOTS_A_DAY)]


def event_urls(slot: datetime) -> Tuple[str, str]:
    base = f"{FILES_URL}/gdeltv2/{slot_key(slot)}"
    return f"{base}.export.CSV.zip", f"{base}.translation.export.CSV.zip"


def article_urls(slot: datetime) -> Tuple[str, str]:
    """The article list of a quarter hour is split over the first two minutes after it; either part may be absent."""
    first, second = (f"{FILES_URL}/gdeltv3/gal/{slot_key(slot + timedelta(minutes=m))}.gal.json.gz" for m in (1, 2))
    return first, second


@lru_cache(maxsize=20_000)
def _zones_at(place: str, lat: str, lon: str) -> FrozenSet[str]:
    """The zones whose search words the place's name holds, and the zone around the point."""
    zones: Set[str] = {zone_id for zone_id, words in _PLACES.items() if words.search(place)}
    try:
        inside = zone_for_point(float(lat), float(lon))
    except ValueError:
        inside = None
    return frozenset(zones | {inside} if inside else zones)


def zone_articles(blob: bytes) -> Dict[str, Set[str]]:
    """Zone to the articles reporting conflict in it, from one zipped event file. A quiet file is valid; an unreadable one raises FileError."""
    out: Dict[str, Set[str]] = {}
    rows = good = 0
    try:
        with zipfile.ZipFile(io.BytesIO(blob)) as archive, archive.open(archive.namelist()[0]) as raw:
            for line in io.TextIOWrapper(raw, encoding="utf-8", errors="replace"):
                rows += 1
                cells = line.rstrip("\r\n").split("\t")
                if len(cells) != _COLUMNS:
                    continue                         # counted below: a file of such rows is refused
                good += 1
                if cells[_ROOT] in CONFLICT_ROOTS:
                    for zone_id in _zones_at(cells[_PLACE], cells[_LAT], cells[_LON]):
                        out.setdefault(zone_id, set()).add(cells[_URL])
    except (zipfile.BadZipFile, zlib.error, IndexError, EOFError) as exc:
        raise FileError(f"not an event file: {type(exc).__name__}") from exc
    if good * 2 < rows:
        raise FileError(f"{rows - good} of {rows} event rows do not have {_COLUMNS} columns")
    return out


def zone_headlines(blob: bytes, slot: datetime) -> Dict[str, List[Dict[str, Any]]]:
    """Zone to English headlines naming it and a conflict word, from one article list."""
    out: Dict[str, List[Dict[str, Any]]] = {}
    rows = good = 0
    try:
        for line in gzip.decompress(blob).decode("utf-8", errors="replace").splitlines():
            rows += 1
            try:
                row = json.loads(line)
            except ValueError:
                continue                             # counted below
            if not isinstance(row, dict):
                continue
            good += 1
            title, url = str(row.get("title") or "").strip(), str(row.get("url") or "")
            # An article found today can be months old; its own date says so.
            if row.get("lang") != "en" or not url.startswith("http") or str(row.get("date") or "")[:10] < (slot - timedelta(days=1)).date().isoformat():
                continue
            if _TERMS.search(title):
                for zone_id in zones_for_text(title):
                    out.setdefault(zone_id, []).append({
                        "title": title, "url": url, "domain": row.get("domain"), "seendate": slot.strftime("%Y%m%dT%H%M%SZ"), "sourcecountry": None})
    except (OSError, EOFError, zlib.error) as exc:
        raise FileError(f"not an article list: {type(exc).__name__}") from exc
    if good * 2 < rows:
        raise FileError(f"{rows - good} of {rows} articles are unreadable")
    return out


def zone_volumes(counts: Mapping[datetime, Mapping[str, int]], zone_id: str) -> Dict[str, Any]:
    """One zone's last 24 hours, its usual day, and its hourly series, from the counts of each quarter hour read.

    Missing quarter hours are not zeros: each period is scaled to a whole day by the files it has, and is None (the usual day: 0.0)
    when it has too few to stand for one. `counts` must hold every slot that was read, with or without this zone in it.
    """
    if not counts:
        return {"volume_24h": None, "baseline_daily": 0.0, "volume_series": []}
    newest = max(counts)
    day = [c.get(zone_id, 0) for slot, c in counts.items() if slot > newest - timedelta(days=1)]
    before = [c.get(zone_id, 0) for slot, c in counts.items() if slot <= newest - timedelta(days=1)]

    def whole_day(readings: List[int], least: int) -> Optional[float]:
        return round(sum(readings) * SLOTS_A_DAY / len(readings), 1) if len(readings) >= least else None

    hours: Dict[datetime, List[int]] = {}
    for slot, c in counts.items():
        if slot > newest - timedelta(days=7):
            hours.setdefault(slot.replace(minute=0), []).append(c.get(zone_id, 0))
    return {
        "volume_24h": whole_day(day, MIN_DAY_SLOTS),
        "baseline_daily": whole_day(before, MIN_BASELINE_SLOTS) or 0.0,
        "volume_series": [round(sum(v) * 4 / len(v), 1) for _, v in sorted(hours.items())],
    }


__all__ = ["CONFLICT_ROOTS", "DAYS_KEPT", "FILES_URL", "FileError", "SLOT", "SLOTS_A_DAY", "article_urls", "event_urls", "slot_key",
           "slot_time", "slots_due", "zone_articles", "zone_headlines", "zone_volumes"]

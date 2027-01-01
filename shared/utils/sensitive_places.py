"""
shared/utils/sensitive_places.py

The places with their own page (Hormuz first), what "normal" means at each one, and the written rules behind the one-word verdict. Pure.

"Normal" is a fixed stretch before the crisis, never the last few weeks: PortWatch's 30-day comparison called Hormuz normal at three ships a day
because the thirty days before were just as empty (25 Dec 2026).

Every count here comes from ships that announce themselves, so each can only miss ships, never invent them. The highest fresh count is therefore
the nearest to the truth, and a low count on its own never closes a strait.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, List, Literal, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel

Verdict = Literal["open", "restricted", "closed", "unclear"]
Box = Tuple[float, float, float, float]                 # south, west, north, east

OPEN_AT, CLOSED_BELOW = 0.70, 0.10
WINDOW_DAYS, MIN_WINDOW_DAYS = 7, 5
MIN_NORMAL_DAYS = 300
PORTWATCH, TRACKER = "portwatch", "tracker"
# PortWatch publishes weekly, about five days behind; the tracker daily.
MAX_AGE_DAYS: Dict[str, int] = {PORTWATCH: 14, TRACKER: 3}
SOURCE_LABELS: Dict[str, str] = {PORTWATCH: "IMF PortWatch", TRACKER: "Hormuz tracker (hormuz.data-tracking.net)"}
# UKMTO's kinds of report that mean a ship was attacked, boarded or taken. The rest are warnings and sightings.
ATTACK_KINDS = frozenset({"Attack", "Hijack", "Illegal Boarding"})


class Reference(BaseModel):
    """A fixed stretch of days that stands for normal traffic."""
    start: date
    end: date
    label: str


class Label(BaseModel):
    name: str
    lat: float
    lon: float


class Place(BaseModel):
    key: str
    name: str
    strait: str                                          # the water the ship counts are for
    why: str
    box: Box
    portwatch_name: str                                  # lower case, part of PortWatch's own name for the strait
    normal: Reference
    recent: Optional[Reference] = None                   # a second comparison, where "normal" is years back
    tracker_series: Tuple[str, ...] = ()                 # alt_series names summed into one daily count
    zone_ids: Tuple[str, ...] = ()                       # shared/utils/conflict_zones.py, for airspace warnings
    countries: Dict[str, str] = {}                       # ISO 3166 two-letter code to name, for internet blackouts
    attack_reports: bool = True                          # False where UKMTO does not take reports
    fuel: bool = False                                   # show the gasoline and oil price
    ship_areas: Tuple[str, ...] = ()                     # shared/utils/ship_areas.py: waters searched for ships by satellite
    plants: Tuple[str, ...] = ()
    labels: List[Label] = []


PLACES: Dict[str, Place] = {p.key: p for p in (
    Place(
        key="hormuz", name="Strait of Hormuz", strait="Strait of Hormuz", portwatch_name="hormuz",
        why="About a fifth of the world's oil left the Gulf through this strait before the war.",
        box=(23.0, 47.5, 30.6, 60.0),
        normal=Reference(start=date(2025, 2, 28), end=date(2026, 2, 27), label="the year before the war (to 27 Feb 2026)"),
        tracker_series=("hormuz_in", "hormuz_out"), zone_ids=("gulf_hormuz",), ship_areas=("hormuz", "fujairah", "kharg"), fuel=True,
        countries={"IR": "Iran", "IQ": "Iraq", "KW": "Kuwait", "SA": "Saudi Arabia", "BH": "Bahrain", "QA": "Qatar",
                   "AE": "United Arab Emirates", "OM": "Oman"},
        plants=("ras_laffan", "asaluyeh"),
        labels=[Label(name="Strait of Hormuz", lat=26.55, lon=56.45), Label(name="Fujairah", lat=25.12, lon=56.36),
                Label(name="Kharg Island", lat=29.24, lon=50.31), Label(name="Ras Laffan", lat=25.91, lon=51.55),
                Label(name="Bandar Abbas", lat=27.18, lon=56.27), Label(name="Dubai", lat=25.2, lon=55.27)]),
    Place(
        key="bab-el-mandeb", name="Bab el-Mandeb", strait="Bab el-Mandeb", portwatch_name="mandeb",
        why="Ships between Asia and Europe pass here or go around Africa, which adds about ten days.",
        box=(10.5, 38.5, 20.0, 48.5),
        normal=Reference(start=date(2022, 11, 19), end=date(2023, 11, 18), label="the year before Houthi attacks began (to 18 Nov 2023)"),
        recent=Reference(start=date(2025, 7, 22), end=date(2026, 7, 21), label="the year before the July 2026 blockade announcement"),
        tracker_series=("bab_north", "bab_south"), zone_ids=("red_sea",), ship_areas=("bab_el_mandeb",),
        countries={"YE": "Yemen", "DJ": "Djibouti", "ER": "Eritrea", "SA": "Saudi Arabia"},
        labels=[Label(name="Bab el-Mandeb", lat=12.6, lon=43.33), Label(name="Hodeidah", lat=14.8, lon=42.95),
                Label(name="Aden", lat=12.79, lon=45.03), Label(name="Djibouti", lat=11.59, lon=43.15)]),
    Place(
        key="suez", name="Suez Canal", strait="Suez Canal", portwatch_name="suez",
        why="The canal empties when ships avoid the Red Sea, so it shows what the trouble further south costs.",
        box=(27.0, 31.0, 32.5, 36.0),
        normal=Reference(start=date(2022, 11, 19), end=date(2023, 11, 18), label="the year before Houthi attacks began (to 18 Nov 2023)"),
        recent=Reference(start=date(2025, 7, 22), end=date(2026, 7, 21), label="the year before the July 2026 blockade announcement"),
        zone_ids=("israel_levant",), ship_areas=("suez",), countries={"EG": "Egypt", "IL": "Israel", "JO": "Jordan"},
        labels=[Label(name="Suez Canal", lat=30.6, lon=32.33), Label(name="Port Said", lat=31.26, lon=32.3),
                Label(name="Suez", lat=29.97, lon=32.55), Label(name="Eilat", lat=29.55, lon=34.95)]),
    Place(
        key="black-sea", name="Black Sea and Ukraine", strait="Bosporus", portwatch_name="bosporus",
        why="Ukrainian and Russian grain and oil leave through the Bosporus, the only way out of the Black Sea.",
        box=(40.5, 27.5, 47.8, 42.0),
        normal=Reference(start=date(2021, 2, 24), end=date(2022, 2, 23), label="the year before Russia's invasion (to 23 Feb 2022)"),
        zone_ids=("ukraine",), ship_areas=("bosporus", "novorossiysk", "kerch"), attack_reports=False,
        countries={"UA": "Ukraine", "RU": "Russia", "MD": "Moldova", "RO": "Romania", "BG": "Bulgaria", "TR": "Turkey", "GE": "Georgia"},
        labels=[Label(name="Bosporus", lat=41.12, lon=29.07), Label(name="Odesa", lat=46.48, lon=30.73),
                Label(name="Sevastopol", lat=44.6, lon=33.5), Label(name="Novorossiysk", lat=44.72, lon=37.79),
                Label(name="Kerch Strait", lat=45.3, lon=36.5)]),
    Place(
        key="taiwan", name="Taiwan Strait", strait="Taiwan Strait", portwatch_name="taiwan",
        why="Taiwan makes most of the world's advanced chips, and its ports are on this strait.",
        box=(21.5, 117.0, 26.8, 123.5),
        normal=Reference(start=date(2025, 1, 1), end=date(2025, 12, 31), label="the year 2025"),
        zone_ids=("taiwan",), ship_areas=("taiwan_kinmen", "taiwan_kaohsiung", "taiwan_middle"), attack_reports=False,
        countries={"TW": "Taiwan", "CN": "China"},
        labels=[Label(name="Taipei", lat=25.03, lon=121.56), Label(name="Kaohsiung", lat=22.61, lon=120.28),
                Label(name="Xiamen", lat=24.48, lon=118.09), Label(name="Taiwan Strait", lat=24.3, lon=119.4)]),
    Place(
        key="cuba", name="Yucatan Channel, off Cuba", strait="Yucatan Channel", portwatch_name="yucatan",
        why="The United States struck Havana on 28 December 2026. Tankers to and from the US Gulf coast pass between Cuba and Mexico.",
        box=(18.8, -87.5, 24.3, -73.5),                  # Key West, with its naval air station, lies north of it
        normal=Reference(start=date(2025, 1, 1), end=date(2025, 12, 31), label="the year 2025, before the US halted oil shipments to Cuba"),
        zone_ids=("cuba",), attack_reports=False, countries={"CU": "Cuba"},
        labels=[Label(name="Havana", lat=23.13, lon=-82.36), Label(name="Yucatan Channel", lat=21.8, lon=-85.7),
                Label(name="Guantanamo", lat=19.92, lon=-75.15), Label(name="Santiago de Cuba", lat=20.02, lon=-75.82),
                Label(name="Moa", lat=20.65, lon=-74.94)]),
)}


class Count(BaseModel):
    """One source's ships a day, against normal. `ratio` is None when there is nothing fair to compare with."""
    source: str
    label: str
    per_day: Optional[float] = None
    newest: Optional[date] = None
    days: int = 0
    normal_per_day: Optional[float] = None
    ratio: Optional[float] = None
    recent_ratio: Optional[float] = None
    fresh: bool = False


# shared/utils/chokepoints.py's names for the same water.
CHOKEPOINT_PLACE: Dict[str, str] = {"strait_of_hormuz": "hormuz", "bab_el_mandeb": "bab-el-mandeb", "suez_canal": "suez",
                                    "bosporus_strait": "black-sea"}


class Judgement(BaseModel):
    verdict: Verdict
    headline: str
    reasons: List[str]


def inside(box: Box, lat: float, lon: float) -> bool:
    south, west, north, east = box
    return south <= lat <= north and west <= lon <= east


def normal_per_day(daily: Mapping[date, float], ref: Reference) -> Optional[float]:
    """The mean over the reference, or None when too many of its days are missing."""
    held = [v for d, v in daily.items() if ref.start <= d <= ref.end]
    if len(held) < min(MIN_NORMAL_DAYS, (ref.end - ref.start).days + 1):
        return None
    mean = sum(held) / len(held)
    return mean if mean > 0 else None


def count_traffic(source: str, daily: Mapping[date, float], today: date, normal: Optional[float], recent: Optional[float] = None) -> Count:
    """The mean of the newest seven days a source holds. `daily` covers whole days only."""
    out = Count(source=source, label=SOURCE_LABELS[source], normal_per_day=normal)
    if not daily:
        return out
    newest = max(daily)
    held = [daily[d] for d in (newest - timedelta(days=i) for i in range(WINDOW_DAYS)) if d in daily]
    out.newest, out.days = newest, len(held)
    out.fresh = (today - newest).days <= MAX_AGE_DAYS[source] and len(held) >= MIN_WINDOW_DAYS
    if len(held) >= MIN_WINDOW_DAYS:
        out.per_day = sum(held) / len(held)
        out.ratio = out.per_day / normal if normal else None
        out.recent_ratio = out.per_day / recent if recent else None
    return out


def band(ratio: float) -> Verdict:
    return "open" if ratio >= OPEN_AT else "closed" if ratio < CLOSED_BELOW else "restricted"


def with_levels(chokepoints: Sequence[Mapping[str, Any]], levels: Mapping[str, Count]) -> List[Dict[str, Any]]:
    """PortWatch's 30-day rows with the share of pre-crisis traffic beside them, for the straits that have a fixed normal. `levels` is by
    place; a strait that could not be compared gets None, which the page must not word as normal."""
    out = []
    for c in chokepoints:
        key = CHOKEPOINT_PLACE.get(str(c.get("chokepoint") or ""))
        count = levels.get(key) if key else None
        out.append({**c, "place": key, "normal_label": PLACES[key].normal.label if key else None,
                    "normal_per_day": count.normal_per_day if count else None, "level": count.ratio if count else None})
    return out


def _ships(per_day: Optional[float]) -> str:
    if per_day is None:
        return "an unknown number of ships"
    n = round(per_day)
    return "fewer than one ship" if n < 1 else "1 ship" if n == 1 else f"{n} ships"


def judge(place: Place, counts: Sequence[Count], attacks_7d: Optional[int]) -> Judgement:
    """One verdict from fixed rules. `attacks_7d` is None when attack reports were not read, which is said and never taken as none."""
    usable = [c for c in counts if c.fresh and c.ratio is not None]
    reasons: List[str] = []
    for c in counts:
        if c.per_day is None or c.newest is None:
            reasons.append(f"{c.label}: not read.")
        elif not c.fresh:
            reasons.append(f"{c.label}: last count is from {c.newest.day} {c.newest:%b %Y}, too old to use.")
        else:
            against = f", {c.ratio:.0%} of normal" if c.ratio is not None else ", with no earlier count to compare with"
            reasons.append(f"{c.label}: {_ships(c.per_day)} a day in the week to {c.newest.day} {c.newest:%b}{against}.")
    if place.attack_reports:
        reasons.append("Attack reports: not read." if attacks_7d is None else
                       f"Attack reports: {attacks_7d} in the last 7 days." if attacks_7d else "Attack reports: none in the last 7 days.")
    if not usable:
        return Judgement(verdict="unclear", headline=f"No fresh ship count for the {place.strait}, so its state can't be told.", reasons=reasons)

    best = max(usable, key=lambda c: c.ratio or 0.0)
    ratio = best.ratio or 0.0
    verdict = band(ratio)
    seen = f"{_ships(best.per_day)} a day against {round(best.normal_per_day or 0)} in {place.normal.label}"
    if verdict == "closed" and len(usable) < 2:
        return Judgement(verdict="unclear", reasons=reasons, headline=f"Only one count could be read, {seen}. It misses ships that switch "
                                                                      "off their signal, so on its own it can't show the strait is closed.")
    if verdict == "open" and any(band(c.ratio or 0.0) == "closed" for c in usable):
        return Judgement(verdict="unclear", reasons=reasons, headline="The ship counts disagree too much to tell: one is near normal and "
                                                                      "another is almost zero.")
    if verdict == "open" and attacks_7d:
        return Judgement(verdict="restricted", reasons=reasons,
                         headline=f"Ships are passing, {seen}, but {attacks_7d} attack{'s were' if attacks_7d != 1 else ' was'} reported this week.")
    if verdict == "open":
        return Judgement(verdict="open", reasons=reasons, headline=f"Traffic is near normal: {seen}.")
    if verdict == "closed":
        return Judgement(verdict="closed", reasons=reasons, headline=f"Almost nothing is passing: {seen}, and every count agrees.")
    return Judgement(verdict="restricted", reasons=reasons, headline=f"Traffic is {1 - ratio:.0%} below normal: {seen}.")



def highest(counts: Sequence[Count]) -> Optional[float]:
    """The share of normal traffic on the highest fresh count, the one the verdict rests on. None when nothing fresh can be compared."""
    return max((c.ratio for c in counts if c.fresh and c.ratio is not None), default=None)


def counted_to(counts: Sequence[Count]) -> Optional[date]:
    """The newest day in the count `highest` rests on."""
    level = highest(counts)
    return next((c.newest for c in counts if c.fresh and c.ratio is not None and c.ratio == level), None)


def is_low(counts: Sequence[Count]) -> bool:
    """Whether a fresh count puts traffic below the level the place pages call open."""
    level = highest(counts)
    return level is not None and band(level) != "open"


def tension(verdict: Verdict, counts: Sequence[Count], attacks_7d: Optional[int]) -> Optional[Literal["GUARDED", "ELEVATED"]]:
    """What a summary page may not fall below while this place is as it is. None when the place is open, or when nothing was counted:
    that is unread, which the page names, and not a warning."""
    level = highest(counts)
    if attacks_7d or verdict == "closed" or (level is not None and level < CLOSED_BELOW):
        return "ELEVATED"
    return None if verdict == "open" or level is None else "GUARDED"


__all__ = ["ATTACK_KINDS", "Box", "CHOKEPOINT_PLACE", "CLOSED_BELOW", "Count", "Judgement", "Label", "MAX_AGE_DAYS", "OPEN_AT", "PLACES", "PORTWATCH", "Place",
           "Reference", "SOURCE_LABELS", "TRACKER", "Verdict", "band", "count_traffic", "highest", "inside", "is_low", "judge", "normal_per_day", "tension",
           "with_levels"]

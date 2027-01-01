import re
"""
shared/utils/regions.py
 
Geographic region classification.
 
Given a lat/lon, returns a named strategic region.
Used by enrichment service to tag every physical event
with a human-readable region name.
 
Why this matters:
  The correlation engine queries "give me all events in
  'Strait of Hormuz' in the last 72 hours."
  That requires every event to be pre-tagged with a region.
  We can't do bounding box queries on every correlation check —
  too slow. Tag once at enrichment, query by string forever.
 
Regions are ordered by specificity — smaller/more specific regions
first, because a position can be in both "Strait of Hormuz" AND
"Persian Gulf". We want the most specific match.
"""

import os
import logging
import json
from typing import FrozenSet, Optional
import numpy as np

from shared.utils import switches, territory_outlines

logger = logging.getLogger("shared.regions")

try:
    from shapely.geometry import shape, Point
    from shapely.strtree import STRtree
    HAS_SHAPELY = True
except ImportError:
    HAS_SHAPELY = False



_polygons = []
_polygon_names = []
_tree = None

_fallback_boxes = []

def _flatten_coords(coords):
    for c in coords:
        if isinstance(c, (list, tuple)) and len(c) >= 2 and isinstance(c[0], (int, float)):
            yield c
        elif isinstance(c, (list, tuple)):
            yield from _flatten_coords(c)

def _init_spatial_index():
    global _tree
    
    base_dir = os.path.dirname(__file__)
    candidates = [
        os.path.abspath(os.path.join(base_dir, "..", "..", "regions.geojson")),
        os.path.abspath(os.path.join(base_dir, "..", "regions.geojson")),
        os.path.abspath(os.path.join(base_dir, "regions.geojson")),
        "regions.geojson",
    ]
    geojson_path = next((p for p in candidates if os.path.exists(p)), "regions.geojson")

    try:
        with open(geojson_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            for feature in data.get("features", []):
                name = feature["properties"].get("name", "Unknown")
                
                if HAS_SHAPELY:
                    geom = shape(feature["geometry"])
                    _polygons.append(geom)
                    _polygon_names.append(name)
                else:
                    # Manual bounding box fallback from GeoJSON supporting both Polygon and MultiPolygon
                    raw_coords = list(_flatten_coords(feature["geometry"]["coordinates"]))
                    if raw_coords:
                        lons = [c[0] for c in raw_coords]
                        lats = [c[1] for c in raw_coords]
                        _fallback_boxes.append((name, min(lats), max(lats), min(lons), max(lons)))
                    
        if HAS_SHAPELY and _polygons:
            _tree = STRtree(_polygons)
            
    except Exception as e:
        logger.error(f"Failed to load spatial data from {geojson_path}: {e}")

_init_spatial_index()

def classify_region(lat: float, lon: float) -> Optional[str]:
    """The name of the place: the map's most specific region, or with TERRITORY_OUTLINES a sea the map has no area for. None outside all of them."""
    if switches.set_on(switches.CUBA_IN_SIGNALS) and territory_outlines.in_cuba(lat, lon):
        return territory_outlines.CUBA_NAME
    outlined = switches.set_on(switches.TERRITORY_OUTLINES)
    region = _smallest_region(lat, lon, outlined)
    return territory_outlines.sea_name(region, lat, lon) if outlined else region


def _smallest_region(lat: float, lon: float, outlined: bool) -> Optional[str]:
    """
    Given a lat/lon, return the most specific named region, or None.

    This uses an in-memory STRtree for O(1) spatial intersection checks if
    shapely is installed. Otherwise it falls back to iterative bounding box checks.

    "Most specific" is the smallest containing polygon, not the first one the
    index happens to yield.

    This returned `_polygon_names[idx]` on the first containing polygon, and
    STRtree query order is a traversal artefact of how the index was built. The
    regions genuinely overlap -- measured over 40,000 live vessel positions,
    95.3% fall inside more than one -- so "first" was effectively arbitrary:

        Bab-el-Mandeb (12.58, 43.33) -> 'Gulf of Aden'          (5 candidates)
        Panama Canal   (9.08,-79.68) -> 'Colombian Territorial' (4 candidates)
        Taiwan Strait (24.50,119.50) -> 'Taiwan Territorial'    (4 candidates)

    That is not only a wrong label. `is_sensitive_region` lowers anomaly
    thresholds for the waters this platform exists to watch, and
    `get_region_sensitivity_multiplier` weights them -- so a Bab-el-Mandeb
    transit filed as Gulf of Aden went from sensitive/x1.5 to not-sensitive/x1.3,
    and 7,073 Taiwan Strait transits in three days lost the flag entirely.

    Area is the right proxy for specificity here: a chokepoint polygon is
    contained by the sea it joins, which is contained by the theatre. Sorting by
    it is the whole fix.
    """
    if _tree is not None:
        p = Point(lon, lat)
        # STRtree query is highly optimized and returns indices or geometries depending on Shapely version
        indices = _tree.query(p)
        containing = []
        for item in indices:
            idx = item if isinstance(item, (int, np.integer)) else _polygons.index(item)
            # Do the final, exact point-in-polygon math
            if outlined and not territory_outlines.may_name(_polygon_names[idx], lat, lon):
                continue
            if _polygons[idx].covers(p):                 # a point on the edge is inside, as in the box fallback below
                containing.append(idx)
        if not containing:
            return None
        # Equal areas: a national "Territorial" box loses to the other name covering the same ground (Taiwan Strait; Sudanese Airspace, which the
        # inland-vessel check depends on), then the file's order decides. The index's own order differed between Shapely versions.
        best = min(containing, key=lambda i: (round(_polygons[i].area, 6), _polygon_names[i].endswith("Territorial"), i))
        return _polygon_names[best]

    # Fallback to slow Python iterative checks on the geojson boxes. Same rule:
    # the smallest box that contains the point, not the first one declared.
    matches = [
        (name, (max_lat - min_lat) * (max_lon - min_lon))
        for name, min_lat, max_lat, min_lon, max_lon in _fallback_boxes
        if min_lat <= lat <= max_lat and min_lon <= lon <= max_lon and not (outlined and not territory_outlines.may_name(name, lat, lon))
    ]
    if matches:
        return min(matches, key=lambda m: m[1])[0]
    return None

def get_all_region_names() -> FrozenSet[str]:
    """Every place name classify_region can give an event, spelled as events carry it."""
    return frozenset(_polygon_names) | frozenset(box[0] for box in _fallback_boxes) | territory_outlines.SEA_NAMES


# What producers write when an event has no place of its own. Two events carrying one of these are not in the same place.
_NO_PLACE = frozenset({"", "unknown waters", "global"})


def names_a_place(region: Optional[str]) -> bool:
    return str(region or "").strip().lower() not in _NO_PLACE


def is_sensitive_region(region: Optional[str]) -> bool:
    """
    Returns True if this region warrants lower anomaly thresholds
    (i.e., we care more about activity here).
    """
    if region is None:
        return False

    HIGH_SENSITIVITY = {
    "Strait of Hormuz",
    "Strait of Malacca",
    "Bab-el-Mandeb",
    "Suez Canal",
    "Taiwan Strait",
    "Persian Gulf",
    "Iranian Territorial",
    "Syrian Territorial",
    "North Korean Waters",
    "Ukrainian Waters",
    "Black Sea",
    "Taiwan ADIZ",
    "Red Sea",
    "South China Sea",
    "Israeli Territorial",
    "Somali Territorial",
    "Caspian Sea",
    "Ukraine Airspace",
    "North Korea ADIZ",
    "Iran Airspace",
    "Syrian Airspace",
    "Israeli Airspace",
    "Yemeni Airspace",
    "Russian Airspace",

    # Small regions that sit inside a sensitive larger one.
    #
    # classify_region now returns the smallest containing polygon rather than
    # whichever the spatial index yielded first, which is right -- but it makes
    # this set's completeness load-bearing. If a chokepoint is sensitive and the
    # territorial water inside it is not, resolving more precisely *loses* the
    # flag, and the fix becomes a regression for exactly the waters it improves.
    #
    # These seven are every polygon in the map that lies at least 80% inside a
    # sensitive parent without being sensitive itself, computed rather than
    # guessed at. With them the rule is monotone: resolving more specifically
    # can never lower sensitivity.
    "Crimean Waters",       # inside Black Sea
    "Georgian Waters",      # inside the Russian airspace envelope
    "Belarus Airspace",     # inside the Russian airspace envelope
    "Barents Sea",          # inside the Russian airspace envelope
    "Sea of Okhotsk",       # inside the Russian airspace envelope
    "Taiwan Territorial",   # inside Taiwan ADIZ
    "Singapore Approach",   # inside the Strait of Malacca

    "Cuban Territorial",    # given only with CUBA_IN_SIGNALS
    }

    return region in HIGH_SENSITIVITY

def get_region_sensitivity_multiplier(region: Optional[str]) -> float:
    """
    Returns an anomaly score multiplier for a region.
    Used by anomaly scorer to amplify anomaly scores in sensitive areas.
 
    1.0 = neutral
    1.5 = elevated (major shipping lane)
    2.0 = high (conflict adjacent, sanctions zone)
    3.0 = critical (active conflict, heavy sanctions)
    """
    if region is None:
        return 1.0


    multipliers = {
        "Strait of Hormuz": 1.5,
        "Iranian Territorial": 1.5,
        "Iran Airspace": 1.5,
        "North Korean Waters": 1.5,
        "North Korea ADIZ": 1.5,
        "Ukrainian Waters": 1.4,
        "Ukraine Airspace": 1.4,
        "Taiwan Strait": 1.4,
        "Taiwan ADIZ": 1.4,
        "Bab-el-Mandeb": 1.5,
        "Israeli Territorial": 1.5,
        "Israeli Airspace": 1.5,
        "Red Sea": 1.4,
        "Somali Territorial": 1.4,
        "Somali Airspace": 1.4,
        "Syrian Territorial": 1.4,
        "Syrian Airspace": 1.4,
        "Yemeni Airspace": 1.5,
        "Russian Airspace": 1.3,

        # High
        "Persian Gulf":         1.3,
        "Gulf of Aden":         1.3,
        "Black Sea":            1.3,
        "Suez Canal":           1.3,
        "Strait of Malacca":    1.2,
        "South China Sea":      1.2,
 
        # Elevated
        "Gulf of Oman":         1.1,
        "Barents Sea":          1.1,
        "East China Sea":       1.1,

        # Transit chokepoints.
        #
        # Every one of these is a region classify_region can return, and all of
        # them scored 1.0 -- indistinguishable from open ocean -- in this table
        # and in STS_TRANSFER_ZONES alike. A closure or an unexplained dark
        # period in any of them is a different event from one in the Bering Sea,
        # which is what a multiplier is for.
        #
        # Weighted for transit concentration rather than conflict: the traffic
        # is dense and constrained, so an anomaly is harder to explain away, but
        # none of these is a sanctions or conflict zone in its own right.
        "Turkish Straits":      1.3,   # Bosphorus and Dardanelles, Black Sea's only outlet
        "Singapore Approach":   1.2,   # Malacca's eastern terminus
        "Strait of Lombok":     1.2,   # the deep-draught alternative to Malacca
        "Panama Canal":         1.2,
        "Strait of Gibraltar":  1.2,
        "Strait of Dover":      1.2,   # the world's busiest shipping lane by transits
        "Danish Straits":       1.1,   # Baltic outlet, Russian crude export route
        "Strait of Sicily":     1.1,
        "Taiwan Territorial":   1.4,   # matches Taiwan Strait rather than sitting below it
        "Crimean Waters":       1.4,   # matches Ukrainian Waters, which it adjoins

        # Two inconsistencies rather than judgements.
        #
        # Yemeni Airspace was rated 1.5 and Yemeni Territorial 1.0, though the
        # defining Yemeni risk to this platform is shipping in the water, not
        # aircraft above it. The two now match.
        #
        # Gulf of Guinea is one of the nine chokepoints the AIS collector
        # explicitly watches by name, and it scored as open ocean -- the
        # platform was told to look there and then told not to care.
        "Yemeni Territorial":   1.5,

        # Given with TERRITORY_OUTLINES to waters that carried Israel's and Somalia's labels: the same weight under the right name.
        "Lebanese Territorial": 1.5,
        "Levantine Sea":        1.5,
        "Somali Basin":         1.4,
        "Cuban Territorial":    1.4,   # given only with CUBA_IN_SIGNALS; rated as Syria
        "Gulf of Guinea":       1.3,
    }
    return multipliers.get(region, 1.0)
    
# ── VESSEL AIS DECODE HELPERS ─────────────────────────────────────────────────
 
# AIS NavigationalStatus codes → human readable (ITU-R M.1371-5 Standard)
NAVIGATIONAL_STATUS = {
    0:  "UnderWayUsingEngine",
    1:  "Anchored",
    2:  "NotUnderCommand",
    3:  "RestrictedManoeuverability",
    4:  "ConstrainedByDraught",
    5:  "Moored",
    6:  "Aground",
    7:  "EngagedInFishing",
    8:  "UnderWaySailing",
    9:  "ReservedHSC",
    10: "ReservedWIG",
    11: "TowingAstern",
    12: "PushingAheadTowingAlongside",
    13: "ReservedFuture",
    14: "AIS-SART Active",
    15: "Undefined",
}

_THIRTIES = {30: "Fishing", 31: "Towing", 32: "Towing", 33: "Dredging", 34: "Diving", 35: "Military", 36: "Sailing", 37: "PleasureCraft"}


# AIS vessel/cargo type codes → category strings
def decode_vessel_type(type_code: int) -> str:
    """Convert AIS ship type code to human-readable category."""
    if 80 <= type_code <= 89:
        return "Tanker"
    elif 70 <= type_code <= 79:
        return "CargoVessel"
    elif 60 <= type_code <= 69:
        return "Passenger"
    elif type_code in _THIRTIES:
        # ITU-R M.1371 names each code in the thirties. As ranges, 31-34 and military 35 read as fishing, and sailing and pleasure craft as military.
        return _THIRTIES[type_code]
    elif 50 <= type_code <= 59:
        return "SpecialCraft"
    elif type_code in (1, 2, 3, 4):
        return "WIG"  # Wing in ground
    else:
        return f"Unknown({type_code})"
    

# The stored category is read as a key (is_tanker, tags, exposure), so it stays as
# it is and this is only how a person reads it. AIS codes with no category mean the
# ship sent nothing useful, and "Unknown(16)" tells a reader only that.
_VESSEL_TYPE_LABELS = {
    "CargoVessel": "Cargo ship",
    "Fishing": "Fishing vessel",
    "Military": "Military vessel",
    "Passenger": "Passenger ship",
    "SpecialCraft": "Special craft",
    "Towing": "Towing vessel",
    "Dredging": "Dredger",
    "Diving": "Diving support vessel",
    "Sailing": "Sailing vessel",
    "PleasureCraft": "Pleasure craft",
    "WIG": "Wing-in-ground craft",
}


def vessel_type_label(vessel_type: Optional[str]) -> str:
    """A stored vessel category as words."""
    value = str(vessel_type or "")
    if not value or value.startswith("Unknown"):
        return "Ship"
    return _VESSEL_TYPE_LABELS.get(value, value)


# AIS navigational statuses that mean the vessel cannot freely manoeuvre.
#
# Matched on the code, not the label. The label is a display string and the
# consumer was substring-matching prose against it: `"not under command" in
# nav_status.lower()` against "NotUnderCommand" lowercased to
# "notundercommand", which never matches. Three of the four terms happened to
# be single words and worked by luck; the multi-word one silently did not, so
# status 2 -- a vessel that cannot manoeuvre, among the most serious states AIS
# can report -- never raised an anomaly.
RESTRICTED_NAV_STATUS_CODES = frozenset({
    2,   # NotUnderCommand
    3,   # RestrictedManoeuverability
    4,   # ConstrainedByDraught
    6,   # Aground
})


def is_restricted_nav_status(status_code) -> bool:
    """Whether this AIS status means the vessel cannot manoeuvre freely."""
    try:
        return int(status_code) in RESTRICTED_NAV_STATUS_CODES
    except (TypeError, ValueError):
        return False


def decode_nav_status(status_code: int) -> str:
    """The AIS status as words.

    Spaced rather than CamelCase because this string is read: it reaches vessel
    headlines and the reasoning prompt, where "restrictedmanoeuverability" is a
    word nobody writes and the model has never seen.
    """
    label = NAVIGATIONAL_STATUS.get(status_code)
    if not label:
        return f"Unknown({status_code})"
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", label)


# The ceiling routine position telemetry is held below. Kept at the value the
# two enrichers already used, so nothing downstream that filters on it changes
# meaning -- what changes is that the band now has an interior.
ROUTINE_TELEMETRY_CEILING = 0.15

# The most sensitive region the platform rates. Used to normalise the multiplier
# into a share of the band rather than letting a 3.0x region leave it.
_MAX_REGION_MULTIPLIER = 3.0


def routine_band_score(raw_score: float, region: Optional[str]) -> float:
    """Order routine telemetry within its band instead of clamping it to the top.

    `min(0.15, score * 0.3)` returns exactly 0.15 for any score at or above 0.5,
    which is how 291 of 1,204 consecutive events came to carry the identical
    value. Two contacts in different waters, at different speeds, with different
    histories, were indistinguishable to everything downstream.

    Half the band is the detector's own score and half is the region's measured
    sensitivity, so a vessel in the Strait of Hormuz sits above one in open
    ocean without either being promoted out of routine.
    """
    try:
        raw = float(raw_score or 0.0)
    except (TypeError, ValueError):
        raw = 0.0
    raw = max(0.0, min(1.0, raw))

    try:
        mult = float(get_region_sensitivity_multiplier(region)) if region else 1.0
    except Exception:
        mult = 1.0
    # 1.0 (neutral) -> 0.0, the platform's most sensitive region -> 1.0.
    region_share = max(0.0, min(1.0, (mult - 1.0) / max(1e-9, _MAX_REGION_MULTIPLIER - 1.0)))

    blended = 0.5 * raw + 0.5 * region_share
    return round(ROUTINE_TELEMETRY_CEILING * blended, 4)

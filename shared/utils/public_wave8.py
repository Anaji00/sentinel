"""
shared/utils/public_wave8.py

Pure, stdlib-only parsers for the six Wave 8 free public feeds:
  1. OpenSanctions bulk JSONL -> beneficial owners, sanctions and PEP topics (streamed, never held whole)
  2. UK Companies House "persons with significant control" snapshot JSONL -> beneficial owners
  3. Baker Hughes rig count CSV + EIA SPR stocks / refinery runs JSON -> series points
  4. USDA Export Sales JSON + USACE barge lock queue CSV -> series points
  5. NOAA SNOTEL snowpack & reservoir CSV -> series points
  6. OpenAQ v3 industrial air sensor measurements JSON -> series points

No network, database, or filesystem I/O here: the collectors own that, these
functions own the shape of what comes back.

The two ownership feeds are streamed on purpose. OpenSanctions' default bulk
export is a multi-gigabyte JSONL file and `collector-civic` runs in 160 MiB, so
the entry point is a generator over lines: a caller can read the file a line at
a time and never hold more than one record. `json.loads` is called per line
rather than once on the whole document for the same reason, and a line that
does not parse is skipped rather than ending the pass -- a bulk export is
written by someone else and one bad record should not cost the other million.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
from datetime import date
from typing import Any, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple

from shared.utils.altdata_series import Point
from shared.utils.public_accountability import match_company_ticker, parse_flex_date, parse_float_amount

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

# OpenSanctions "topics" worth keeping. The export carries dozens, most of them
# descriptive rather than risk-bearing; these are the ones that change how a
# counterparty is read.
SANCTION_TOPICS: Tuple[str, ...] = (
    "sanction",
    "sanction.linked",
    "crime",
    "crime.fin",
    "crime.theft",
    "crime.war",
    "debarment",
    "export.control",
    "export.risk",
    "poi",
    "role.pep",
    "role.rca",
    "wanted",
)

# Ownership and control roles, as the two sources spell them.
_OWNER_KINDS: Dict[str, str] = {
    "person": "person",
    "individual": "person",
    "individual-person-with-significant-control": "person",
    "company": "company",
    "organization": "company",
    "legalentity": "company",
    "corporate-entity-person-with-significant-control": "company",
    "legal-person-person-with-significant-control": "company",
    "trust": "trust",
    "super-secure-person-with-significant-control": "withheld",
}


def _owner_kind(raw: Any) -> str:
    """Normalise a schema or PSC `kind` string into person / company / trust / withheld."""
    text = str(raw or "").strip().lower()
    if not text:
        return "unknown"
    if text in _OWNER_KINDS:
        return _OWNER_KINDS[text]
    for key, val in _OWNER_KINDS.items():
        if key in text:
            return val
    return "unknown"


def _norm_row(row: Mapping[Any, Any]) -> Dict[str, str]:
    """Lower-case a CSV row's headers and reduce every run of punctuation or space to one underscore.

    These three agencies publish the same column under "Week Ending", "week_ending" and "Week ending"
    between releases, and matching the literal text meant a working parser went quiet after a
    reformat. One normal form, and the lookups below are written in it.
    """
    out: Dict[str, str] = {}
    for key, value in row.items():
        text = str(key or "").strip().lower()
        slug = "".join(ch if ch.isalnum() else "_" for ch in text)
        while "__" in slug:
            slug = slug.replace("__", "_")
        slug = slug.strip("_")
        if slug:
            out[slug] = (value or "").strip() if isinstance(value, str) else value
    return out


def _first(props: Mapping[str, Any], *names: str) -> Optional[str]:
    """First non-empty value among `names`, flattening the list-valued properties FtM uses."""
    for name in names:
        raw = props.get(name)
        if raw is None:
            continue
        if isinstance(raw, (list, tuple)):
            for item in raw:
                text = str(item or "").strip()
                if text:
                    return text
            continue
        text = str(raw).strip()
        if text:
            return text
    return None


def _owner_record_id(source: str, subject_id: str, owner_name: str, control: str) -> str:
    """A natural, order-independent primary key.

    Neither source hands out a stable row id for an ownership *link*: OpenSanctions
    ids name entities, and a PSC appears under its company. Hashing the four
    things that identify the link means re-running a pass upserts the same row
    instead of accumulating a duplicate per import, which is the defect the
    earlier waves kept hitting.
    """
    raw = "|".join((source, subject_id.strip().lower(), owner_name.strip().lower(), control.strip().lower()))
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()  # noqa: S324 - an identity, not a signature


def _clean_topics(raw: Any) -> List[str]:
    """Keep the risk-bearing topics, in a stable order, without duplicates."""
    if raw is None:
        return []
    items = raw if isinstance(raw, (list, tuple)) else [raw]
    found = {str(i or "").strip().lower() for i in items}
    return [t for t in SANCTION_TOPICS if t in found]


# ---------------------------------------------------------------------------
# 1. OpenSanctions bulk JSONL
# ---------------------------------------------------------------------------

def parse_opensanctions_entity(payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    """One OpenSanctions FollowTheMoney entity -> one beneficial-owner row, or None.

    Only `Ownership` and `Directorship` links carry an owner and a subject. A
    bare `Person` or `Company` entity is the thing being linked, not the link,
    and is skipped here: storing it would put a name in an ownership table with
    nothing on the other side of the relationship.
    """
    schema = str(payload.get("schema") or "").strip()
    if schema not in ("Ownership", "Directorship"):
        return None
    props = payload.get("properties") or {}
    if not isinstance(props, Mapping):
        return None

    owner_name = _first(props, "ownerName", "directorName", "holder", "name")
    subject_name = _first(props, "assetName", "organizationName", "subject", "asset")
    if not owner_name or not subject_name:
        return None

    subject_id = _first(props, "asset", "organization") or str(payload.get("id") or "").strip()
    if not subject_id:
        return None

    control = _first(props, "role", "relationship", "summary") or schema.lower()
    pct = parse_float_amount(_first(props, "percentage", "sharesPercent"))
    observed = parse_flex_date(_first(props, "modifiedAt", "date", "startDate")) or parse_flex_date(payload.get("last_change"))

    return {
        "record_id": _owner_record_id("opensanctions", subject_id, owner_name, control),
        "source": "opensanctions",
        "subject_id": subject_id,
        "subject_name": subject_name,
        "owner_name": owner_name,
        "owner_kind": _owner_kind(_first(props, "ownerSchema", "schema") or schema),
        # A percentage is only meaningful in 0-100; the export occasionally carries a share count in the same field.
        "ownership_pct": round(pct, 4) if pct is not None and 0.0 <= pct <= 100.0 else None,
        "control_type": control[:200],
        "jurisdiction": _first(props, "jurisdiction", "country"),
        "ticker": match_company_ticker(subject_name) or match_company_ticker(owner_name),
        "topics": _clean_topics(props.get("topics") or payload.get("topics")),
        "observed_date": observed,
        "source_url": _first(props, "sourceUrl", "url"),
    }


def iter_opensanctions_owners(
    lines: Iterable[str],
    *,
    max_records: int = 25_000,
) -> Iterator[Dict[str, Any]]:
    """Stream a bulk JSONL export into beneficial-owner rows.

    `lines` is any iterable of strings -- an open file, a decoded HTTP stream, a
    list in a test -- so nothing requires the export to fit in memory. Yields at
    most `max_records` rows: the cap exists because the full export is far larger
    than one collector pass should write, and an unbounded pass is how the 160 MiB
    civic container runs out of room.
    """
    kept = 0
    for line in lines:
        if kept >= max_records:
            return
        text = (line or "").strip().rstrip(",")
        if not text or text in ("[", "]"):
            continue
        try:
            payload = json.loads(text)
        except (ValueError, TypeError):
            # One malformed line in somebody else's multi-gigabyte export is not a reason to abandon the rest.
            continue
        if not isinstance(payload, Mapping):
            continue
        row = parse_opensanctions_entity(payload)
        if row is not None:
            kept += 1
            yield row


def parse_opensanctions_bulk(lines: Iterable[str], *, max_records: int = 25_000) -> List[Dict[str, Any]]:
    """`iter_opensanctions_owners` as a list, for callers that want the whole (capped) pass."""
    return list(iter_opensanctions_owners(lines, max_records=max_records))


# ---------------------------------------------------------------------------
# 2. UK Companies House — persons with significant control
# ---------------------------------------------------------------------------

def parse_uk_psc_record(payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    """One line of the Companies House PSC snapshot -> one beneficial-owner row."""
    data = payload.get("data")
    if not isinstance(data, Mapping):
        return None
    company_number = str(payload.get("company_number") or "").strip()
    owner_name = str(data.get("name") or "").strip()
    if not company_number or not owner_name:
        return None
    # A ceased statement is history, not current control.
    if data.get("ceased_on") or data.get("ceased"):
        return None

    natures = data.get("natures_of_control")
    if isinstance(natures, (list, tuple)):
        control = ", ".join(str(n or "").strip().replace("-", " ") for n in natures if str(n or "").strip())
    else:
        control = str(natures or "").strip()
    control = control or "significant control"

    company_name = str(payload.get("company_name") or data.get("company_name") or "").strip() or f"UK company {company_number}"
    address = data.get("address") if isinstance(data.get("address"), Mapping) else {}
    jurisdiction = (
        str(data.get("country_of_residence") or "").strip()
        or str((address or {}).get("country") or "").strip()
        or "United Kingdom"
    )

    return {
        "record_id": _owner_record_id("uk_psc", company_number, owner_name, control),
        "source": "uk_psc",
        "subject_id": company_number,
        "subject_name": company_name,
        "owner_name": owner_name,
        "owner_kind": _owner_kind(data.get("kind")),
        # Companies House publishes banded control ("ownership-of-shares-25-to-50-percent"), never a figure, so there is
        # none to store. Deriving a midpoint from a band would be inventing precision the register does not have.
        "ownership_pct": None,
        "control_type": control[:200],
        "jurisdiction": jurisdiction,
        "ticker": match_company_ticker(company_name),
        "topics": [],
        "observed_date": parse_flex_date(data.get("notified_on")),
        "source_url": f"https://find-and-update.company-information.service.gov.uk/company/{company_number}/persons-with-significant-control",
    }


def parse_uk_psc_snapshot(lines: Iterable[str], *, max_records: int = 25_000) -> List[Dict[str, Any]]:
    """Stream the PSC snapshot JSONL into beneficial-owner rows, capped like the OpenSanctions pass."""
    out: List[Dict[str, Any]] = []
    seen: set = set()
    for line in lines:
        if len(out) >= max_records:
            break
        text = (line or "").strip().rstrip(",")
        if not text or text in ("[", "]"):
            continue
        try:
            payload = json.loads(text)
        except (ValueError, TypeError):
            continue
        if not isinstance(payload, Mapping):
            continue
        row = parse_uk_psc_record(payload)
        if row is not None and row["record_id"] not in seen:
            seen.add(row["record_id"])
            out.append(row)
    return out


# ---------------------------------------------------------------------------
# 3. Baker Hughes rig count & EIA SPR / refinery runs
# ---------------------------------------------------------------------------

def parse_baker_hughes_rigs(csv_text: str) -> List[Point]:
    """Baker Hughes North America rig count CSV -> us rig series.

    Columns vary by release ("Date"/"Week", "Oil"/"Oil Rigs"); the ones that
    matter are read by several spellings rather than one.
    """
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Point] = []
    seen: set = set()
    for row in reader:
        norm = _norm_row(row)
        day = parse_flex_date(norm.get("date") or norm.get("week") or norm.get("week_ending") or norm.get("publish_date"))
        if day is None:
            continue
        for series, keys in (
            ("rigs:us:total", ("total", "total_rigs", "us_total", "rig_count")),
            ("rigs:us:oil", ("oil", "oil_rigs", "us_oil")),
            ("rigs:us:gas", ("gas", "gas_rigs", "us_gas", "natural_gas")),
            ("rigs:us:offshore", ("offshore", "offshore_rigs", "us_offshore")),
        ):
            value = None
            for k in keys:
                value = parse_float_amount(norm.get(k))
                if value is not None:
                    break
            if value is None or value < 0 or (series, day) in seen:
                continue
            seen.add((series, day))
            out.append(Point(series=series, obs_date=day, value=round(value, 0)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


def parse_eia_petroleum_series(payload: Mapping[str, Any], *, series: str) -> List[Point]:
    """An EIA v2 petroleum response (SPR stocks, refinery runs, utilisation) -> points under `series`.

    The v2 API answers `{"response": {"data": [{"period": ..., "value": ...}]}}`
    for every dataset, so one reader covers all three rather than three that
    drift apart.
    """
    response = payload.get("response") if isinstance(payload, Mapping) else None
    rows = (response or {}).get("data") if isinstance(response, Mapping) else None
    if not isinstance(rows, (list, tuple)):
        return []
    out: List[Point] = []
    seen: set = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        day = parse_flex_date(row.get("period") or row.get("date"))
        value = parse_float_amount(row.get("value"))
        if day is None or value is None or (series, day) in seen:
            continue
        seen.add((series, day))
        out.append(Point(series=series, obs_date=day, value=round(value, 3)))
    return sorted(out, key=lambda p: p.obs_date)


# ---------------------------------------------------------------------------
# 4. USDA Export Sales & USACE barge lock queues
# ---------------------------------------------------------------------------

# Commodity codes the export-sales report uses, and the slug each becomes.
USDA_COMMODITIES: Dict[str, str] = {
    "wheat": "wheat",
    "corn": "corn",
    "soybeans": "soybeans",
    "soybean meal": "soybean_meal",
    "soybean oil": "soybean_oil",
    "cotton": "cotton",
    "upland cotton": "cotton",
    "beef": "beef",
    "pork": "pork",
    "sorghum": "sorghum",
}


def parse_usda_export_sales(payload: Any) -> List[Point]:
    """USDA FAS weekly export sales JSON -> net sales and accumulated exports per commodity."""
    rows = payload.get("data") if isinstance(payload, Mapping) else payload
    if not isinstance(rows, (list, tuple)):
        return []
    out: List[Point] = []
    seen: set = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        norm = {str(k or "").strip().lower(): v for k, v in row.items()}
        name = str(norm.get("commodity") or norm.get("commodityname") or norm.get("commodity_name") or "").strip().lower()
        slug = USDA_COMMODITIES.get(name)
        if not slug:
            for key, val in USDA_COMMODITIES.items():
                if key in name:
                    slug = val
                    break
        day = parse_flex_date(norm.get("weekendingdate") or norm.get("week_ending_date") or norm.get("date"))
        if not slug or day is None:
            continue
        for suffix, keys in (
            ("net_sales", ("weeklyexports", "netsales", "net_sales", "weekly_net_sales")),
            ("accum_exports", ("accumulatedexports", "accum_exports", "accumulated_exports")),
            ("outstanding", ("outstandingsales", "outstanding_sales")),
        ):
            value = None
            for k in keys:
                value = parse_float_amount(norm.get(k))
                if value is not None:
                    break
            series = f"usda_export:{slug}:{suffix}"
            if value is None or (series, day) in seen:
                continue
            seen.add((series, day))
            out.append(Point(series=series, obs_date=day, value=round(value, 1)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


def parse_usace_lock_queues(csv_text: str) -> List[Point]:
    """USACE lock performance CSV -> per-lock queue length and average delay.

    A barge queue at a Mississippi or Ohio lock is the physical counterpart to
    the river gauges already tracked: low water and a long queue are the same
    grain-shipment story told from two directions.
    """
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Point] = []
    seen: set = set()
    for row in reader:
        norm = _norm_row(row)
        lock = (norm.get("lock") or norm.get("lock_name") or norm.get("site") or "").strip()
        day = parse_flex_date(norm.get("date") or norm.get("report_date") or norm.get("observed_date"))
        if not lock or day is None:
            continue
        slug = "".join(ch if ch.isalnum() else "_" for ch in lock.lower()).strip("_")[:40]
        if not slug:
            continue
        for suffix, keys in (
            ("queue", ("queued_vessels", "vessels_queued", "queue", "tows_queued")),
            ("avg_delay_hr", ("average_delay_hours", "avg_delay_hr", "avg_delay", "delay_hours")),
        ):
            value = None
            for k in keys:
                value = parse_float_amount(norm.get(k))
                if value is not None:
                    break
            series = f"usace:{slug}:{suffix}"
            if value is None or value < 0 or (series, day) in seen:
                continue
            seen.add((series, day))
            out.append(Point(series=series, obs_date=day, value=round(value, 2)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


# ---------------------------------------------------------------------------
# 5. NOAA / NRCS SNOTEL snowpack & reservoirs
# ---------------------------------------------------------------------------

def parse_snotel_csv(csv_text: str) -> List[Point]:
    """NRCS SNOTEL report CSV -> snow-water equivalent, depth and percent of median.

    The report is served with a block of `#` comment lines above the header,
    which `csv.DictReader` would otherwise read as the header row.
    """
    if not csv_text or not csv_text.strip():
        return []
    body = "\n".join(
        line for line in csv_text.lstrip("\ufeff").splitlines() if line.strip() and not line.lstrip().startswith("#")
    )
    if not body:
        return []
    reader = csv.DictReader(io.StringIO(body))
    out: List[Point] = []
    seen: set = set()
    for row in reader:
        norm = _norm_row(row)
        station = (norm.get("station_name") or norm.get("station") or norm.get("site_name") or "").strip()
        day = parse_flex_date(norm.get("date") or norm.get("obs_date"))
        if not station or day is None:
            continue
        slug = "".join(ch if ch.isalnum() else "_" for ch in station.lower()).strip("_")[:40]
        if not slug:
            continue
        for suffix, keys in (
            ("swe_in", ("snow_water_equivalent_in", "swe")),
            ("depth_in", ("snow_depth_in", "snow_depth")),
            ("pct_median", ("percent_of_median", "snow_water_equivalent_percent_of_median", "pct_median")),
        ):
            value = None
            for k in keys:
                value = parse_float_amount(norm.get(k))
                if value is not None:
                    break
            series = f"snotel:{slug}:{suffix}"
            if value is None or (series, day) in seen:
                continue
            seen.add((series, day))
            out.append(Point(series=series, obs_date=day, value=round(value, 2)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


# ---------------------------------------------------------------------------
# 6. OpenAQ v3 industrial air sensors
# ---------------------------------------------------------------------------

# Parameters worth storing, and the unit each is expected in. A reading in
# another unit is dropped rather than silently mixed into the same series:
# µg/m³ and ppm differ by orders of magnitude and averaging them is nonsense.
OPENAQ_PARAMETERS: Dict[str, str] = {
    "pm25": "µg/m³",
    "pm10": "µg/m³",
    "no2": "µg/m³",
    "so2": "µg/m³",
    "o3": "µg/m³",
    "co": "µg/m³",
}


def parse_openaq_measurements(payload: Mapping[str, Any], *, obs_date: Optional[date] = None) -> List[Point]:
    """OpenAQ v3 `/measurements` (or `/latest`) JSON -> one point per parameter per location."""
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, (list, tuple)):
        return []
    out: List[Point] = []
    seen: set = set()
    for row in results:
        if not isinstance(row, Mapping):
            continue
        param_raw = row.get("parameter")
        param = param_raw.get("name") if isinstance(param_raw, Mapping) else param_raw
        name = str(param or "").strip().lower()
        if name not in OPENAQ_PARAMETERS:
            continue
        units = row.get("unit") or (param_raw.get("units") if isinstance(param_raw, Mapping) else None)
        if units and str(units).strip() not in (OPENAQ_PARAMETERS[name], "ug/m3"):
            continue
        location = str(row.get("location") or row.get("locationId") or row.get("location_id") or "").strip()
        if not location:
            continue
        period = row.get("period") if isinstance(row.get("period"), Mapping) else None
        stamp = row.get("datetime") or row.get("date") or (period or {}).get("datetimeFrom")
        if isinstance(stamp, Mapping):
            stamp = stamp.get("utc") or stamp.get("local")
        day = parse_flex_date(stamp) or obs_date
        value = parse_float_amount(row.get("value"))
        if day is None or value is None or value < 0:
            continue
        slug = "".join(ch if ch.isalnum() else "_" for ch in location.lower()).strip("_")[:40]
        series = f"openaq:{name}:{slug}"
        if not slug or (series, day) in seen:
            continue
        seen.add((series, day))
        out.append(Point(series=series, obs_date=day, value=round(value, 3)))
    return sorted(out, key=lambda p: (p.series, p.obs_date))


__all__: Sequence[str] = (
    "SANCTION_TOPICS",
    "USDA_COMMODITIES",
    "OPENAQ_PARAMETERS",
    "iter_opensanctions_owners",
    "parse_baker_hughes_rigs",
    "parse_eia_petroleum_series",
    "parse_openaq_measurements",
    "parse_opensanctions_bulk",
    "parse_opensanctions_entity",
    "parse_snotel_csv",
    "parse_uk_psc_record",
    "parse_uk_psc_snapshot",
    "parse_usace_lock_queues",
    "parse_usda_export_sales",
)

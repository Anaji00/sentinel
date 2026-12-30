"""
shared/utils/public_cyber_health_infra.py

Pure, stdlib-only parsers for Wave 4–5 corporate red flags, cybersecurity,
clinical trials, housing, aviation ADS-B, space weather/hurricanes/cables,
and live cloud/AI infrastructure outages:
  5. SEC Accounting Red Flags (NT 10-K/NT 10-Q, 8-K Item 4.01 auditor quit, 8-K 4.02 restatement)
  6. CISA Known Exploited Vulnerabilities (KEV) & HHS OCR HIPAA Data Breaches
  7. ClinicalTrials.gov v2 Phase 2/3 readouts & terminations
  8. Zillow (ZHVI/ZORI) & Redfin local housing/rent CSV/TSV
  9. FAA Aircraft Registry & Airplanes.live corporate jet / military tanker tracking
 10. NOAA Space Weather (Kp), NHC Active Hurricanes & Submarine Cable Map
 11. Statuspage Live Cloud & AI Outage Index

No network, database, or filesystem I/O here.
"""
from __future__ import annotations

import csv
import hashlib
import io
import re
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.altdata_series import Point
from shared.utils.public_accountability import match_company_table, match_company_ticker, parse_flex_date, parse_float_amount

CYBER_VENDOR_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("microsoft", "MSFT"),
    ("cisco", "CSCO"),
    ("palo alto", "PANW"),
    ("fortinet", "FTNT"),
    ("oracle", "ORCL"),
    ("apple", "AAPL"),
    ("google", "GOOGL"),
    ("crowdstrike", "CRWD"),
    ("cloudflare", "NET"),
    ("adobe", "ADBE"),
    ("sap", "SAP"),
    ("juniper", "JNPR"),
    ("vmware", "AVGO"),
    ("broadcom", "AVGO"),
    ("f5", "FFIV"),
    ("checkpoint", "CHKP"),
    ("check point", "CHKP"),
    ("zscaler", "ZS"),
    ("okta", "OKTA"),
    ("atlassian", "TEAM"),
    ("splunk", "CSCO"),
    ("servicenow", "NOW"),
    ("ibm", "IBM"),
    ("dell", "DELL"),
    ("hp", "HPQ"),
    ("hewlett packard", "HPE"),
    ("netgear", "NTGR"),
    ("ubiquiti", "UI"),
)

HEALTH_BREACH_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("unitedhealth", "UNH"),
    ("unitedhealthcare", "UNH"),
    ("optum", "UNH"),
    ("optumrx", "UNH"),
    ("optumcare", "UNH"),
    ("optumhealth", "UNH"),
    ("optuminsight", "UNH"),
    ("optum360", "UNH"),
    ("change healthcare", "UNH"),
    ("cvs", "CVS"),
    ("aetna", "CVS"),
    ("elevance", "ELV"),
    ("anthem", "ELV"),
    ("cigna", "CI"),
    ("humana", "HUM"),
    ("centene", "CNC"),
    ("hca", "HCA"),
    ("tenet health", "THC"),
    ("universal health", "UHS"),
    ("quest diagnostics", "DGX"),
    ("labcorp", "LH"),
    ("molina", "MOH"),
    ("walgreens", "WBA"),
    ("mckesson", "MCK"),
    ("cardinal health", "CAH"),
)

BIOTECH_SPONSOR_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("eli lilly", "LLY"),
    ("novo nordisk", "NVO"),
    ("pfizer", "PFE"),
    ("moderna", "MRNA"),
    ("vertex pharmaceuticals", "VRTX"),
    ("regeneron", "REGN"),
    ("amgen", "AMGN"),
    ("gilead", "GILD"),
    ("biogen", "BIIB"),
    ("bristol-myers", "BMY"),
    ("abbvie", "ABBV"),
    ("johnson & johnson", "JNJ"),
    ("janssen", "JNJ"),
    ("astrazeneca", "AZN"),
    ("merck sharp", "MRK"),
    ("merck & co", "MRK"),
    ("novartis", "NVS"),
    ("sanofi", "SNY"),
    ("roche", "RHHBY"),
    ("genentech", "RHHBY"),
    ("alnylam", "ALNY"),
    ("biomarin", "BMRN"),
    ("incyte", "INCY"),
    ("argenx", "ARGX"),
    ("crispr therapeutics", "CRSP"),
    ("biontech", "BNTX"),
)

# High-profile corporate N-numbers (tail -> (ticker, owner_label)) for immediate tracking even without full FAA ZIP.
KNOWN_CORPORATE_TAILS: Dict[str, Tuple[str, str]] = {
    "N628TS": ("TSLA", "Elon Musk / Tesla"),
    "N272BG": ("TSLA", "Tesla Executive"),
    "N1KE": ("NKE", "Nike Aviation"),
    "N100GV": ("AMZN", "Amazon Aviation"),
    "N758PB": ("AMZN", "Bezos Expeditions"),
    "N887WM": ("WMT", "Walmart Aviation"),
    "N1PG": ("PG", "Procter & Gamble"),
    "N100J": ("JPM", "JPMorgan Chase"),
    "N350G": ("GOOGL", "Google / Alphabet"),
    "N68885": ("META", "Meta Platforms"),
    "N400EX": ("XOM", "ExxonMobil Aviation"),
    "N100CV": ("CVX", "Chevron Aviation"),
    "N1LM": ("LMT", "Lockheed Martin"),
    "N888NV": ("NVDA", "NVIDIA Corporate"),
}

TRACKED_STATUSPAGES: Tuple[Tuple[str, Optional[str], str], ...] = (
    # Private companies: an investor's stock is not theirs.
    ("OpenAI", None, "https://status.openai.com/api/v2/summary.json"),
    ("Anthropic", None, "https://status.anthropic.com/api/v2/summary.json"),
    ("Cloudflare", "NET", "https://www.cloudflarestatus.com/api/v2/summary.json"),
    ("GitHub", "MSFT", "https://www.githubstatus.com/api/v2/summary.json"),
    ("Snowflake", "SNOW", "https://status.snowflake.com/api/v2/summary.json"),
    ("Atlassian", "TEAM", "https://status.atlassian.com/api/v2/summary.json"),
)
# Stripe is not here: its page has no address a program can read. What still answers, /current, says "All services are online" as of 9 February 2024.
# Datadog left Statuspage for its own page. Read only under the switch DATADOG_STATUS: an outage becomes an event about DDOG.
DATADOG_STATUS_URL = "https://status.datadoghq.com/config.json"

TRACKED_HOUSING_METROS: Tuple[str, ...] = (
    "United States",
    "New York, NY",
    "Los Angeles, CA",
    "Chicago, IL",
    "Dallas, TX",
    "Houston, TX",
    "Atlanta, GA",
    "Miami, FL",
    "Phoenix, AZ",
    "Seattle, WA",
    "Austin, TX",
    "Denver, CO",
    "Boston, MA",
    "San Francisco, CA",
    "Washington, DC",
)


def _match_table(text: Any, table: Sequence[Tuple[str, str]]) -> Optional[str]:
    return match_company_table(text, table)


# ---------------------------------------------------------------------------
# 5. SEC Accounting Red Flags (NT 10-K/Q, 8-K 4.01 Auditor Quit, 8-K 4.02 Restatement)
# ---------------------------------------------------------------------------

def _filing_items(raw: Any) -> List[str]:
    """The item numbers of one filing. SEC sends them as one comma-separated string ("4.02,9.01"); most 8-Ks report more than one."""
    parts = raw if isinstance(raw, (list, tuple)) else [raw]
    return [item.strip() for part in parts for item in str(part or "").split(",") if item.strip()]


def parse_sec_red_flags(
    submissions: Mapping[str, Any],
    *,
    ticker: str,
    cik: str,
) -> List[Dict[str, Any]]:
    """Extract NT 10-K/10-Q late filings and 8-K Item 4.01/4.02 accounting red flags from SEC submissions JSON."""
    if not isinstance(submissions, Mapping):
        return []
    recent = (submissions.get("filings") or {}).get("recent") if isinstance(submissions.get("filings"), Mapping) else None
    if not isinstance(recent, Mapping):
        return []
    forms = recent.get("form") or []
    accns = recent.get("accessionNumber") or []
    fdates = recent.get("filingDate") or []
    items_list = recent.get("items") or []
    descs = recent.get("primaryDocDescription") or []

    cik_clean = str(cik).strip().zfill(10)
    cik_int = str(int(cik_clean)) if cik_clean.isdigit() else cik_clean
    out: List[Dict[str, Any]] = []
    n = min(len(forms), len(accns), len(fdates))
    for i in range(n):
        form = str(forms[i] or "").strip().upper()
        accn = str(accns[i] or "").strip()
        fdate = parse_flex_date(fdates[i])
        if not accn or fdate is None:
            continue
        items = _filing_items(items_list[i] if i < len(items_list) else "")
        desc = str(descs[i] if i < len(descs) else "").strip()

        flag_type: Optional[str] = None
        severity = "high"
        summary = ""
        if form in ("NT 10-K", "NT 10-Q", "NT 20-F"):
            flag_type = "late_filing_nt"
            severity = "high"
            summary = f"{form}: Notice of inability to timely file periodic report"
        elif form.startswith("8-K") and "4.02" in items:
            flag_type = "restatement_4_02"
            severity = "critical"
            summary = "8-K Item 4.02: Non-reliance on previously issued financial statements"
        elif form.startswith("8-K") and "4.01" in items:
            flag_type = "auditor_change_4_01"
            severity = "high"
            summary = "8-K Item 4.01: Change in registrant's certifying accountant"
        elif form.startswith("8-K") and "3.01" in items:
            flag_type = "delisting_notice_3_01"
            severity = "high"
            summary = "8-K Item 3.01: Notice of delisting or failure to satisfy listing rule"
        else:
            continue

        accn_nodash = accn.replace("-", "")
        out.append({
            "accession": accn[:40],
            "ticker": ticker.upper(),
            "cik": cik_clean,
            "form": form[:20],
            "flag_type": flag_type,
            "severity": severity,
            "filed_date": fdate,
            "summary": (summary + (f" ({desc})" if desc else ""))[:320],
            "source_url": f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accn_nodash}/",
        })
    return out


# ---------------------------------------------------------------------------
# 6. CISA KEV & HHS OCR HIPAA Healthcare Breaches
# ---------------------------------------------------------------------------

def parse_cisa_kev(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse CISA Known Exploited Vulnerabilities JSON feed."""
    vulns = payload.get("vulnerabilities") if isinstance(payload, Mapping) else None
    if not isinstance(vulns, list):
        return []
    out: List[Dict[str, Any]] = []
    for v in vulns:
        if not isinstance(v, Mapping):
            continue
        cve = str(v.get("cveID") or "").strip()
        vendor = str(v.get("vendorProject") or "").strip()
        product = str(v.get("product") or "").strip()
        if not cve or not vendor:
            continue
        added = parse_flex_date(v.get("dateAdded"))
        due = parse_flex_date(v.get("dueDate"))
        ransom = str(v.get("knownRansomwareCampaignUse") or "").strip().lower() == "known"
        summary = f"{product}: {v.get('vulnerabilityName') or v.get('shortDescription') or cve}"
        out.append({
            "event_id": f"cisa:{cve}"[:120],
            "source": "cisa_kev",
            "ticker": _match_table(f"{vendor} {product}", CYBER_VENDOR_TICKERS),
            "entity_name": f"{vendor} ({product})"[:180],
            "event_date": added,
            "due_date": due,
            "individuals_affected": None,
            "severity": "critical" if ransom else "high",
            "summary": summary[:360],
        })
    return out


def parse_hhs_breaches_csv(csv_text: str) -> List[Dict[str, Any]]:
    """Parse HHS OCR HIPAA Breach Portal CSV export."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Dict[str, Any]] = []
    seen = set()
    for row in reader:
        norm = {str(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        entity = norm.get("name of covered entity") or norm.get("covered entity") or ""
        if not entity:
            continue
        affected = parse_float_amount(norm.get("individuals affected"))
        bdate = parse_flex_date(norm.get("breach submission date") or norm.get("date"))
        btype = norm.get("type of breach") or "Data Breach"
        loc = norm.get("location of breached information") or ""
        digest = hashlib.sha1(f"{entity.lower()}|{bdate}|{btype}|{loc}|{affected}".encode("utf-8"), usedforsecurity=False).hexdigest()[:12]
        eid = f"hhs:{entity.lower()[:40]}:{bdate.isoformat() if bdate else 'nd'}:{digest}"[:120]
        if eid in seen:
            continue
        seen.add(eid)
        out.append({
            "event_id": eid,
            "source": "hhs_hipaa",
            "ticker": _match_table(entity, HEALTH_BREACH_TICKERS),
            "entity_name": entity[:180],
            "event_date": bdate,
            "due_date": None,
            "individuals_affected": int(affected) if affected is not None and affected >= 0 else None,
            "severity": "critical" if (affected or 0) >= 500_000 else ("high" if (affected or 0) >= 50_000 else "medium"),
            "summary": f"{btype} ({loc})".strip(" ()")[:360],
        })
    return out


# ---------------------------------------------------------------------------
# 7. ClinicalTrials.gov API v2
# ---------------------------------------------------------------------------

def parse_clinical_trials_v2(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse ClinicalTrials.gov `/api/v2/studies` JSON response."""
    studies = payload.get("studies") if isinstance(payload, Mapping) else None
    if not isinstance(studies, list):
        return []
    out: List[Dict[str, Any]] = []
    for s in studies:
        proto = s.get("protocolSection") if isinstance(s, Mapping) else None
        if not isinstance(proto, Mapping):
            continue
        ident = proto.get("identificationModule") or {}
        status_mod = proto.get("statusModule") or {}
        sponsor_mod = proto.get("sponsorCollaboratorsModule") or {}
        design_mod = proto.get("designModule") or {}
        cond_mod = proto.get("conditionsModule") or {}

        nct_id = str(ident.get("nctId") or "").strip()
        sponsor = str((sponsor_mod.get("leadSponsor") or {}).get("name") or "").strip()
        if not nct_id or not sponsor:
            continue
        phases = design_mod.get("phases") or []
        phase_str = "/".join(str(p) for p in phases) if isinstance(phases, list) else str(phases)
        status = str(status_mod.get("overallStatus") or "").strip()
        comp_box = status_mod.get("primaryCompletionDateStruct") or status_mod.get("completionDateStruct") or {}
        comp_raw = str(comp_box.get("date") or "").strip()
        if len(comp_raw) == 7 and comp_raw[4] == "-":
            comp_raw = f"{comp_raw}-01"
        comp_date = parse_flex_date(comp_raw)
        enroll = parse_float_amount((design_mod.get("enrollmentInfo") or {}).get("count"))
        conditions = cond_mod.get("conditions") or []
        cond_str = ", ".join(str(c) for c in conditions[:3]) if isinstance(conditions, list) else ""
        out.append({
            "nct_id": nct_id[:24],
            "ticker": _match_table(sponsor, BIOTECH_SPONSOR_TICKERS),
            "sponsor": sponsor[:180],
            "title": str(ident.get("briefTitle") or ident.get("officialTitle") or nct_id)[:320],
            "phase": (phase_str or "N/A")[:40],
            "status": status[:48],
            "condition": cond_str[:180] or None,
            "enrollment": int(enroll) if enroll is not None and enroll >= 0 else None,
            "primary_completion_date": comp_date,
        })
    return out


# ---------------------------------------------------------------------------
# 8. Zillow (ZHVI/ZORI) & Redfin Local Housing / Rent
# ---------------------------------------------------------------------------

def parse_zillow_csv(csv_text: str, *, metric: str = "zori") -> List[Point]:
    """Parse Zillow Research wide-format metro CSV (RegionName + YYYY-MM-DD columns) into latest 6 months."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    if not reader.fieldnames:
        return []
    date_cols = [c for c in reader.fieldnames if re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(c or "").strip())]
    recent_cols = date_cols[-6:]
    if not recent_cols:
        return []
    wanted = {m.lower() for m in TRACKED_HOUSING_METROS}
    out: List[Point] = []
    for row in reader:
        region = str(row.get("RegionName") or "").strip()
        if region.lower() not in wanted:
            continue
        slug = re.sub(r"[^a-z0-9]+", "_", region.lower()).strip("_")
        for col in recent_cols:
            val = parse_float_amount(row.get(col))
            day = parse_flex_date(col)
            if val is not None and day is not None:
                out.append(Point(series=f"housing:{metric}:{slug}", obs_date=day, value=round(val, 2)))
    return out


def parse_redfin_tsv(tsv_text: str) -> List[Point]:
    """Parse Redfin weekly/monthly housing market TSV for price drops & median sale price."""
    if not tsv_text or not tsv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(tsv_text.lstrip("\ufeff")), delimiter="\t")
    out: List[Point] = []
    for row in reader:
        norm = {str(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        region = norm.get("region") or norm.get("region_name") or ""
        day = parse_flex_date(norm.get("period_end") or norm.get("period_begin"))
        if not region or day is None:
            continue
        slug = re.sub(r"[^a-z0-9]+", "_", region.lower()).strip("_")[:48]
        drops = parse_float_amount(norm.get("price_drops"))
        med = parse_float_amount(norm.get("median_sale_price"))
        if drops is not None:
            pct = drops * 100.0 if 0 <= drops <= 1.0 else drops
            out.append(Point(series=f"housing:redfin_price_drops_pct:{slug}", obs_date=day, value=round(pct, 2)))
        if med is not None and med > 0:
            out.append(Point(series=f"housing:redfin_median_usd:{slug}", obs_date=day, value=round(med, 0)))
    return out


# ---------------------------------------------------------------------------
# 9. FAA Aircraft Registry & Airplanes.live Corporate / Military ADS-B
# ---------------------------------------------------------------------------

def parse_faa_master_csv(csv_text: str) -> Dict[str, Tuple[str, str]]:
    """Build `{N_NUMBER: (ticker, owner_name)}` for listed corporations from FAA `MASTER.txt`."""
    if not csv_text or not csv_text.strip():
        return {}
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    mapping: Dict[str, Tuple[str, str]] = {}
    for row in reader:
        norm = {str(k or "").strip().upper(): (v or "").strip() for k, v in row.items()}
        n_num = norm.get("N-NUMBER") or norm.get("N_NUMBER") or ""
        owner = norm.get("NAME") or ""
        if not n_num or not owner:
            continue
        tk = match_company_ticker(owner)
        if tk:
            tail = n_num.upper() if n_num.upper().startswith("N") else f"N{n_num.upper()}"
            mapping[tail] = (tk, owner[:160])
    return mapping


def parse_airplanes_live(
    payload: Mapping[str, Any],
    *,
    kind: str = "military",
    tail_map: Optional[Mapping[str, Tuple[str, str]]] = None,
    observed_on: Optional[date] = None,
) -> List[Dict[str, Any]]:
    """Parse `api.airplanes.live/v2/mil` or `/v2/reg/{tail}` JSON into structured sightings."""
    ac_list = payload.get("ac") if isinstance(payload, Mapping) else None
    if not isinstance(ac_list, list):
        return []
    lookup = dict(KNOWN_CORPORATE_TAILS)
    if tail_map:
        lookup.update(tail_map)
    day = observed_on or date.today()
    out: List[Dict[str, Any]] = []
    for ac in ac_list:
        if not isinstance(ac, Mapping):
            continue
        hex_id = str(ac.get("hex") or "").strip().upper()
        reg = str(ac.get("r") or "").strip().upper()
        callsign = str(ac.get("flight") or "").strip().upper()
        if not hex_id:
            continue
        owner_match = lookup.get(reg)
        ticker = owner_match[0] if owner_match else None
        owner_label = owner_match[1] if owner_match else str(ac.get("ownOp") or ac.get("t") or "Military / Gov").strip()
        lat = parse_float_amount(ac.get("lat"))
        lon = parse_float_amount(ac.get("lon"))
        # A parked aircraft reports the word "ground" in place of its altitude.
        grounded = str(ac.get("alt_baro") or "").strip().lower() == "ground"
        alt = 0.0 if grounded else parse_float_amount(ac.get("alt_baro") or ac.get("alt_geom"))
        out.append({
            "sighting_id": f"{kind}:{hex_id}:{day.isoformat()}"[:100],
            "kind": kind[:24],
            "icao_hex": hex_id[:16],
            "tail_number": reg[:20] or None,
            "callsign": callsign[:24] or None,
            "aircraft_type": str(ac.get("t") or "").strip()[:24] or None,
            "ticker": ticker,
            "operator": owner_label[:160],
            "lat": lat,
            "lon": lon,
            "alt_ft": int(alt) if alt is not None else None,
            "observed_date": day,
        })
    return out


# ---------------------------------------------------------------------------
# 10. NOAA Space Weather (Kp), NHC Hurricanes & Submarine Cables
# ---------------------------------------------------------------------------

def parse_noaa_kp_index(payload: Any) -> List[Point]:
    """Parse NOAA SWPC `planetary_k_index_1m.json` or `noaa-planetary-k-index.json` into daily max Kp."""
    if not isinstance(payload, list) or not payload:
        return []
    by_day: Dict[date, float] = {}
    for row in payload:
        if isinstance(row, Mapping):
            day = parse_flex_date(row.get("time_tag"))
            val = parse_float_amount(row.get("kp_index") or row.get("Kp"))
        elif isinstance(row, list) and len(row) >= 2:
            if str(row[0]).lower().startswith("time"):
                continue
            day = parse_flex_date(row[0])
            val = parse_float_amount(row[1])
        else:
            continue
        if day is None or val is None:
            continue
        by_day[day] = max(by_day.get(day, 0.0), val)
    return [Point(series="space_weather:kp_max", obs_date=d, value=round(v, 2)) for d, v in sorted(by_day.items())]


def parse_nhc_active_storms(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse NOAA NHC `CurrentStorms.json` into active tropical cyclone hazard events."""
    storms = payload.get("activeStorms") if isinstance(payload, Mapping) else None
    if not isinstance(storms, list):
        return []
    out: List[Dict[str, Any]] = []
    for st in storms:
        if not isinstance(st, Mapping):
            continue
        sid = str(st.get("id") or st.get("binNumber") or "").strip()
        name = str(st.get("name") or "").strip()
        if not sid or not name:
            continue
        wind = parse_float_amount(st.get("intensity"))
        lat = parse_float_amount(st.get("latitudeNumeric") or st.get("lat"))
        lon = parse_float_amount(st.get("longitudeNumeric") or st.get("lon"))
        dt = parse_flex_date(st.get("lastUpdate"))
        sev = "critical" if (wind or 0) >= 96 else ("high" if (wind or 0) >= 64 else "medium")
        out.append({
            "hazard_id": f"nhc:{sid}"[:100],
            "source": "nhc_hurricane",
            "title": f"{st.get('classification') or 'Storm'} {name}"[:180],
            "region": str(st.get("basin") or "Atlantic/Pacific")[:80],
            "lat": lat,
            "lon": lon,
            "severity": sev,
            "event_date": dt or date.today(),
            "details": f"Max winds {int(wind) if wind else '?'} kt; movement {st.get('movement') or 'n/a'}"[:300],
        })
    return out


def parse_submarine_cables_geojson(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse TeleGeography submarine cable GeoJSON metadata into infrastructure catalog rows."""
    feats = payload.get("features") if isinstance(payload, Mapping) else None
    if not isinstance(feats, list):
        return []
    out: List[Dict[str, Any]] = []
    for f in feats:
        if not isinstance(f, Mapping):
            continue
        props = f.get("properties") if isinstance(f.get("properties"), Mapping) else {}
        cid = str(props.get("id") or f.get("id") or "").strip()
        name = str(props.get("name") or "").strip()
        if not cid or not name:
            continue
        out.append({
            "hazard_id": f"cable:{cid}"[:100],
            "source": "submarine_cable",
            "title": name[:180],
            "region": "Global Subsea Fiber",
            "lat": None,
            "lon": None,
            "severity": "info",
            "event_date": date.today(),
            "details": f"Subsea cable corridor (id={cid})"[:300],
        })
    return out


# ---------------------------------------------------------------------------
# 11. Statuspage Live Cloud & AI Infrastructure Outages
# ---------------------------------------------------------------------------

_DATADOG_INDICATOR = {"degraded_performance": (1, "minor"), "degraded": (1, "minor"), "partial_outage": (2, "major"), "major_outage": (3, "critical")}


def datadog_as_statuspage(payload: Any) -> Dict[str, Any]:
    """Datadog's own status file in the shape `parse_statuspage_summary` reads. Raises ValueError when it is not that file."""
    components = payload.get("components") if isinstance(payload, Mapping) else None
    incidents = payload.get("incidents") if isinstance(payload, Mapping) else None
    if not isinstance(components, list) or not components or not isinstance(incidents, list):
        raise ValueError("Datadog's status file holds no components or incidents")
    found, queue = [], list(components)
    while queue:
        part = queue.pop()
        if isinstance(part, Mapping):
            queue.extend(part.get("components") or [])                # a group of components
            found.append(_DATADOG_INDICATOR.get(str(part.get("status") or "").lower(), (0, "none")))
    return {
        "status": {"indicator": max(found)[1]},
        "incidents": [{"name": i.get("title"), "status": i.get("currentStatus")} for i in incidents
                      if isinstance(i, Mapping) and i.get("resolved") is False],
    }


def parse_statuspage_summary(
    payload: Mapping[str, Any],
    *,
    provider: str,
    ticker: Optional[str],
    observed_on: Optional[date] = None,
) -> Dict[str, Any]:
    """Parse Atlassian Statuspage `/api/v2/summary.json` into a clean outage snapshot."""
    status = payload.get("status") if isinstance(payload, Mapping) and isinstance(payload.get("status"), Mapping) else {}
    indicator = str(status.get("indicator") or "none").strip().lower()
    desc = str(status.get("description") or "All Systems Operational").strip()
    incidents = payload.get("incidents") if isinstance(payload, Mapping) and isinstance(payload.get("incidents"), list) else []
    active = [i for i in incidents if isinstance(i, Mapping) and str(i.get("status") or "").lower() not in ("resolved", "postmortem")]
    headline = str(active[0].get("name") or desc) if active else desc
    day = observed_on or date.today()
    return {
        "outage_id": f"status:{provider.lower()}:{day.isoformat()}"[:100],
        "provider": provider[:80],
        "ticker": ticker.upper() if ticker else None,
        "indicator": indicator[:24],
        "active_incidents": len(active),
        "headline": headline[:300],
        "observed_date": day,
    }

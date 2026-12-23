"""
shared/utils/courts.py

Surveillance in the federal courts (CourtListener, Free Law Project): the
cases over it, the judges assigned to them, and those judges' disclosed
financial ties to surveillance vendors. Pure; the collector fetches.

Ties are stated as what the Ethics in Government Act disclosures show: a judge
held a vendor's stock in a given year. A *possible* conflict under 28 U.S.C.
§455(b)(4) (a financial interest in a party) is flagged only when the vendor
held is itself a party to the case. Disclosures lag by a year or more and list
value ranges, not amounts; holdings through funds are not itemised.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

API = "https://www.courtlistener.com/api/rest/v4"
SITE = "https://www.courtlistener.com"
# Requests made today, one counter per spender; every spender's limit counts against the same free daily allowance.
CL_BUDGET_KEY = "sentinel:civic:courtlistener:{bucket}:{day}"

# Docket searches (RECAP): the companies and techniques the platform tracks.
CASE_QUERIES: Tuple[Tuple[str, str], ...] = (
    ('"Flock Safety" OR "Flock Group"', "plate readers"),
    ('"license plate reader" OR "license plate recognition"', "plate readers"),
    ('"Clearview AI"', "face recognition"),
    ('ShotSpotter OR SoundThinking', "gunshot detection"),
    ('"Fog Data Science" OR Venntel', "location data"),
    ('"cell-site simulator" OR stingray', "phone tracking"),
)
CASE_PAGES = 2                          # 20 dockets a page, newest first

# Surveillance vendors as they appear in disclosures, by description prefix
# (the API filters on a prefix only; "1. Axon" style numbering is missed).
VENDOR_PREFIXES: Dict[str, Tuple[str, ...]] = {
    "Axon": ("Axon", "Taser"),
    "Motorola Solutions": ("Motorola Solutions", "Motorola Sol", "Motorola Inc", "Motorola,", "Motorola ("),
    "Palantir": ("Palantir",),
    "Rekor": ("Rekor",),
    "Cellebrite": ("Cellebrite",),
    "SoundThinking": ("SoundThinking", "ShotSpotter"),
    "RELX (LexisNexis)": ("RELX", "Reed Elsevier"),
    "Thomson Reuters (CLEAR)": ("Thomson Reuters",),
}
# Names that identify a vendor as a *party* in a case caption.
VENDOR_PARTY_NAMES: Dict[str, Tuple[str, ...]] = {
    "Axon": ("axon", "taser"), "Motorola Solutions": ("motorola",), "Palantir": ("palantir",),
    "Rekor": ("rekor",), "Cellebrite": ("cellebrite",), "SoundThinking": ("soundthinking", "shotspotter"),
    "RELX (LexisNexis)": ("relx", "lexisnexis", "reed elsevier"), "Thomson Reuters (CLEAR)": ("thomson reuters",),
}

# Value codes on judicial disclosures (AO Form 10).
VALUE_CODES = {
    "J": "$15,000 or less", "K": "$15,001–50,000", "L": "$50,001–100,000", "M": "$100,001–250,000",
    "N": "$250,001–500,000", "O": "$500,001–1,000,000", "P1": "$1,000,001–5,000,000",
    "P2": "$5,000,001–25,000,000", "P3": "$25,000,001–50,000,000", "P4": "more than $50,000,000",
}

_DISCLOSURE_ID = re.compile(r"/financial-disclosures/(\d+)/?")


@dataclass
class Case:
    docket_id: int
    case_name: str
    court_id: Optional[str]
    date_filed: Optional[date]
    date_terminated: Optional[date]
    judge: Optional[str]
    judge_id: Optional[int]
    suit_nature: Optional[str]
    docket_number: Optional[str]
    url: str
    topic: str


def _d(x: Any) -> Optional[date]:
    if not x:
        return None
    try:
        return datetime.fromisoformat(str(x)[:10]).date()
    except ValueError:
        return None


def parse_search(body: Mapping[str, Any], topic: str) -> List[Case]:
    out: List[Case] = []
    for r in body.get("results") or []:
        did = r.get("docket_id")
        if not did:
            continue
        jid = r.get("assigned_to_id")
        out.append(Case(int(did), (r.get("caseName") or "").strip(), r.get("court_id"), _d(r.get("dateFiled")),
                        _d(r.get("dateTerminated")), r.get("assignedTo") or None,
                        int(jid) if isinstance(jid, int) or (isinstance(jid, str) and jid.isdigit()) else None,
                        r.get("suitNature") or None, r.get("docketNumber"),
                        SITE + (r.get("docket_absolute_url") or f"/docket/{did}/"), topic))
    return out


_CR = re.compile(r"-(?:cr|mj|po)-", re.I)
_CV = re.compile(r"-(?:cv|mc)-", re.I)


def case_kind(case_name: str, docket_number: Optional[str], suit_nature: Optional[str]) -> str:
    """'civil' or 'criminal', from the docket number's type code (1:26-cv-01234,
    2:26-cr-00042), else the caption and nature of suit."""
    dn = docket_number or ""
    if _CR.search(dn):
        return "criminal"
    if _CV.search(dn) or suit_nature:
        return "civil"
    return "criminal" if re.match(r"(?i)^(united states|usa|u\.s\.a?\.?)\s+v", case_name or "") else "civil"


def collapse(cases: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """One row per case: multi-defendant prosecutions open one docket per
    defendant under the same caption, court and day."""
    out: Dict[Tuple[str, Optional[str], Any], Dict[str, Any]] = {}
    for c in cases:
        key = ((c.get("case_name") or "").strip().lower(), c.get("court_id"), c.get("date_filed"))
        if key in out:
            out[key]["dockets"] += 1
            if not out[key].get("judge") and c.get("judge"):
                out[key].update(judge=c.get("judge"), judge_id=c.get("judge_id"))
        else:
            out[key] = {**c, "dockets": 1}
    return list(out.values())


def disclosure_id(url_or_id: Any) -> Optional[int]:
    if isinstance(url_or_id, int):
        return url_or_id
    m = _DISCLOSURE_ID.search(str(url_or_id or ""))
    return int(m.group(1)) if m else None


def vendor_of(description: str) -> Optional[str]:
    """Which tracked vendor an investment line names, if any (prefix match,
    as the API does, so lines the API returned are classified the same way)."""
    d = (description or "").strip().lower()
    for vendor, prefixes in VENDOR_PREFIXES.items():
        if any(d.startswith(p.lower()) for p in prefixes):
            return vendor
    return None


def parse_holdings(body: Mapping[str, Any]) -> List[Tuple[int, int, str, str, Optional[str]]]:
    """(investment_id, disclosure_id, vendor, description, gross_value_code)."""
    out = []
    for r in body.get("results") or []:
        v = vendor_of(r.get("description") or "")
        did = disclosure_id(r.get("financial_disclosure"))
        if v and did and not r.get("redacted"):
            out.append((int(r["id"]), did, v, (r.get("description") or "").strip(), r.get("gross_value_code") or None))
    return out


def is_party(vendor: str, case_name: str) -> bool:
    name = (case_name or "").lower()
    return any(re.search(rf"\b{re.escape(n)}\b", name) for n in VENDOR_PARTY_NAMES.get(vendor, ()))


def judge_ties(case: Mapping[str, Any], holdings: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """What a case's judge disclosed holding in surveillance vendors.

    `holdings`: rows with vendor, description, gross_value_code and year for the
    case's judge. Returns ties by vendor (latest year first) and the vendors
    that are parties to the case -- the only basis for a §455(b)(4) flag."""
    by: Dict[str, Dict[str, Any]] = {}
    for h in sorted(holdings, key=lambda h: -(h.get("year") or 0)):
        e = by.setdefault(h["vendor"], {"vendor": h["vendor"], "years": [], "latest_value": None,
                                         "description": h.get("description")})
        if h.get("year") and h["year"] not in e["years"]:
            e["years"].append(h["year"])
        if e["latest_value"] is None and h.get("gross_value_code"):
            e["latest_value"] = VALUE_CODES.get(str(h["gross_value_code"]), str(h["gross_value_code"]))
    ties = list(by.values())
    party = [t["vendor"] for t in ties if is_party(t["vendor"], case.get("case_name", ""))]
    return {"ties": ties, "party_holdings": party,
            "possible_455_conflict": bool(party),
            "note": ("The judge disclosed holding stock in a party to this case; 28 U.S.C. §455(b)(4) requires "
                     "recusal for a financial interest in a party unless divested. Check the docket for recusal or "
                     "divestment.") if party else
                    ("Holdings in surveillance vendors that are not parties to this case: context, not a "
                     "disqualifying interest.") if ties else None}


_STATES = frozenset("AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC".split())
_DISTRICT_SUFFIX = frozenset({"d", "nd", "sd", "ed", "wd", "md", "cd", "b", "nb", "sb", "eb", "wb", "mb", "cb"})


def court_state(court_id: Optional[str]) -> Optional[str]:
    """The two-letter state of a federal district or bankruptcy court from its CourtListener id (cand -> CA, nysd -> NY, deb -> DE, dcd -> DC), else None. Circuit
    courts (ca9, cadc, cafc), the JPML, the Court of Federal Claims and territories have no single state. Derived from the id, never from case text."""
    cid = str(court_id or "").strip().lower()
    if len(cid) < 3 or cid[2:] not in _DISTRICT_SUFFIX:
        return None
    state = cid[:2].upper()
    return state if state in _STATES else None


CITATION_LOOKUP_URL = f"{API}/citation-lookup/"

# Phase 5: High-materiality federal Nature-of-Suit (NOS) codes for $1B+ corporate dockets.
MATERIAL_NOS_CODES: Dict[str, Tuple[str, float]] = {
    "410": ("antitrust", 0.95),
    "830": ("patent_ip", 0.80),
    "835": ("patent_anda", 0.85),
    "850": ("securities_commodities", 0.95),
    "422": ("bankruptcy_appeal", 0.95),
    "423": ("bankruptcy_withdrawal", 0.95),
    "893": ("environmental", 0.85),
    "365": ("product_liability", 0.80),
    "367": ("product_liability_pharma", 0.90),
    "368": ("product_liability_asbestos", 0.85),
    "385": ("product_liability_property", 0.75),
    "245": ("product_liability_tort", 0.75),
    "195": ("product_liability_contract", 0.75),
}

# Federal enforcement plaintiff patterns (DOJ, FTC, SEC, CFTC, CFPB, EPA, FDA).
_ENFORCEMENT_PATTERNS: Tuple[Tuple[str, re.Pattern], ...] = (
    ("SEC", re.compile(r"\b(?:securities\s+and\s+exchange\s+commission|s\.?e\.?c\.?)\b", re.I)),
    ("FTC", re.compile(r"\b(?:federal\s+trade\s+commission|f\.?t\.?c\.?)\b", re.I)),
    ("DOJ", re.compile(r"^\s*(?:united\s+states(?:\s+of\s+america)?|u\.s\.a?\.?|department\s+of\s+justice)\s+v\.?\b", re.I)),
    ("CFTC", re.compile(r"\b(?:commodity\s+futures\s+trading\s+commission|c\.?f\.?t\.?c\.?)\b", re.I)),
    ("CFPB", re.compile(r"\b(?:consumer\s+financial\s+protection\s+bureau|c\.?f\.?p\.?b\.?)\b", re.I)),
    ("EPA", re.compile(r"\b(?:environmental\s+protection\s+agency|e\.?p\.?a\.?)\b", re.I)),
    ("FDA", re.compile(r"\b(?:food\s+and\s+drug\s+administration|f\.?d\.?a\.?)\b", re.I)),
)
_NOS_CODE_RE = re.compile(r"\b(\d{3})\b")
_PARTY_SPLIT_RE = re.compile(r"\s+v\.?\s+", re.I)


@dataclass(frozen=True)
class MaterialDocket:
    docket_id: int
    case_name: str
    court_id: Optional[str]
    date_filed: Optional[date]
    nos_code: Optional[str]
    category: str
    is_enforcement: bool
    enforcement_agency: Optional[str]
    matched_entity: Optional[str]
    parent_ticker: Optional[str]
    materiality_score: float
    is_material: bool
    url: str
    reason: str


def parse_nos_code(suit_nature: Optional[str]) -> Optional[str]:
    """Extract the 3-digit federal Nature-of-Suit code (e.g. '410 Anti-Trust' -> '410')."""
    if not suit_nature:
        return None
    m = _NOS_CODE_RE.search(str(suit_nature))
    return m.group(1) if m else None


def detect_enforcement_agency(case_name: str, suit_nature: Optional[str] = None) -> Optional[str]:
    """Identify DOJ/FTC/SEC/CFTC/CFPB/EPA/FDA enforcement actions from caption or suit nature."""
    text = str(case_name or "").strip()
    for agency, pat in _ENFORCEMENT_PATTERNS:
        if pat.search(text):
            return agency
    if suit_nature:
        sn = str(suit_nature)
        for agency, pat in _ENFORCEMENT_PATTERNS:
            if agency != "DOJ" and pat.search(sn):
                return agency
    return None


def _resolve_case_parties(case_name: str, resolver: Any = None) -> Tuple[Optional[str], Optional[str]]:
    """Split a 'Plaintiff v. Defendant' caption and resolve subsidiaries to parent public ticker."""
    if resolver is None or not case_name:
        return None, None
    parts = _PARTY_SPLIT_RE.split(case_name)
    # Check defendants first (higher legal exposure), then plaintiffs.
    candidates = list(reversed(parts))
    for part in candidates:
        for seg in re.split(r"\s*(?:,|;|\bet\s+al\b\.?|\band\b)\s*", part, flags=re.I):
            seg = seg.strip(" .")
            if not seg or len(seg) < 2:
                continue
            hit = resolver.resolve_to_parent(seg, allow_ticker=False)
            if hit and hit.parent_ticker:
                return seg, hit.parent_ticker
        whole = part.strip(" .")
        if whole:
            hit = resolver.resolve_to_parent(whole, allow_ticker=False)
            if hit and hit.parent_ticker:
                return whole, hit.parent_ticker
    return None, None


def classify_docket_materiality(
    case: Case | Mapping[str, Any],
    resolver: Any = None,
    *,
    explicit_ticker: Optional[str] = None,
) -> MaterialDocket:
    """Filter CourtListener dockets by high-materiality NOS codes and federal enforcement."""
    if isinstance(case, Case):
        docket_id = case.docket_id
        case_name = case.case_name
        court_id = case.court_id
        date_filed = case.date_filed
        suit_nature = case.suit_nature
        url = case.url
    else:
        docket_id = int(case.get("docket_id") or 0)
        case_name = str(case.get("case_name") or case.get("caseName") or "").strip()
        court_id = case.get("court_id")
        date_filed = case.get("date_filed") if isinstance(case.get("date_filed"), date) else _d(case.get("dateFiled") or case.get("date_filed"))
        suit_nature = case.get("suit_nature") or case.get("suitNature")
        url = str(case.get("url") or (SITE + (case.get("docket_absolute_url") or f"/docket/{docket_id}/")))

    nos = parse_nos_code(suit_nature)
    enforcement = detect_enforcement_agency(case_name, suit_nature)
    matched_entity, parent_ticker = _resolve_case_parties(case_name, resolver)
    if explicit_ticker and not parent_ticker:
        parent_ticker = str(explicit_ticker).strip().upper()

    if nos in MATERIAL_NOS_CODES:
        category, base_score = MATERIAL_NOS_CODES[nos]
        score = min(1.0, base_score + (0.05 if enforcement else 0.0))
        reason = f"NOS {nos} ({category})" + (f" + {enforcement} enforcement" if enforcement else "")
        is_material = True
    elif enforcement:
        category = f"enforcement_{enforcement.lower()}"
        score = 0.90
        reason = f"{enforcement} federal enforcement action"
        is_material = True
    else:
        category = "non_material"
        score = 0.0
        reason = f"NOS {nos or 'unknown'} outside high-materiality codes"
        is_material = False

    return MaterialDocket(
        docket_id=docket_id,
        case_name=case_name,
        court_id=court_id,
        date_filed=date_filed,
        nos_code=nos,
        category=category,
        is_enforcement=bool(enforcement),
        enforcement_agency=enforcement,
        matched_entity=matched_entity,
        parent_ticker=parent_ticker,
        materiality_score=round(score, 3),
        is_material=is_material,
        url=url,
        reason=reason,
    )


def parse_citation_verification(body: Any) -> Dict[str, Any]:
    """Parse CourtListener v4 `/citation-lookup/` response into verified vs unverified citations."""
    items = body if isinstance(body, list) else (body.get("results") or [] if isinstance(body, dict) else [])
    verified: List[Dict[str, Any]] = []
    unverified: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        cite = str(item.get("citation") or "").strip()
        status = int(item.get("status") or 0)
        clusters = item.get("clusters") or []
        entry = {
            "citation": cite,
            "status": status,
            "normalized": item.get("normalized_citations") or [],
            "case_names": [c.get("case_name") for c in clusters if isinstance(c, dict) and c.get("case_name")],
            "urls": [SITE + c["absolute_url"] for c in clusters if isinstance(c, dict) and c.get("absolute_url")],
        }
        if status == 200 and clusters:
            verified.append(entry)
        else:
            unverified.append(entry)
    return {
        "total": len(verified) + len(unverified),
        "verified_count": len(verified),
        "unverified_count": len(unverified),
        "all_verified": len(unverified) == 0 and len(verified) > 0,
        "verified": verified,
        "unverified": unverified,
    }


def build_docket_graph_proposals(dockets: Sequence[MaterialDocket]) -> List[Dict[str, Any]]:
    """Build Neo4j Topics.ONTOLOGY_PROPOSALS for material corporate court dockets."""
    from shared.models.ontology import VALID_PREDICATES
    from shared.utils.edge_proposals import refusal_reason

    proposals: List[Dict[str, Any]] = []
    for d in dockets:
        if not d.is_material or not d.docket_id:
            continue
        case_node = f"DOCKET:{d.docket_id}"
        if d.parent_ticker and "PARTY_TO" in VALID_PREDICATES and refusal_reason("PARTY_TO", d.parent_ticker, case_node, d.case_name) is None:
            proposals.append({
                "entity_id": d.parent_ticker,
                "action": "LINK_ENTITY",
                "source": "courtlistener_v4",
                "data": {
                    "source_label": "Company",
                    "target_id": case_node,
                    "target_label": "LegalCase",
                    "relation_type": "PARTY_TO",
                    "confidence": d.materiality_score,
                    "weight": d.materiality_score,
                    "properties": {
                        "source": "courtlistener_v4",
                        "case_name": d.case_name[:200],
                        "nos_code": d.nos_code or "",
                        "category": d.category,
                        "court_id": d.court_id or "",
                        "is_enforcement": d.is_enforcement,
                    },
                },
            })
        if d.enforcement_agency and "PARTY_TO" in VALID_PREDICATES and refusal_reason("PARTY_TO", d.enforcement_agency, case_node, d.case_name) is None:
            proposals.append({
                "entity_id": d.enforcement_agency,
                "action": "LINK_ENTITY",
                "source": "courtlistener_v4",
                "data": {
                    "source_label": "GovernmentAgency",
                    "target_id": case_node,
                    "target_label": "LegalCase",
                    "relation_type": "PARTY_TO",
                    "confidence": 0.95,
                    "weight": 0.95,
                    "properties": {"source": "courtlistener_v4", "role": "enforcement_plaintiff"},
                },
            })
    return proposals


__all__ = ["court_state", "API", "CITATION_LOOKUP_URL", "CASE_PAGES", "case_kind", "collapse", "CASE_QUERIES", "Case",
           "MATERIAL_NOS_CODES", "MaterialDocket", "SITE", "VALUE_CODES", "VENDOR_PREFIXES",
           "build_docket_graph_proposals", "classify_docket_materiality", "detect_enforcement_agency",
           "disclosure_id", "is_party", "judge_ties", "parse_citation_verification", "parse_holdings",
           "parse_nos_code", "parse_search", "vendor_of"]

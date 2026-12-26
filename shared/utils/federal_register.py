"""
shared/utils/federal_register.py

Federal Register Public Inspection API (keyless pre-publication regulatory edge).
Polls `https://www.federalregister.gov/api/v1/public-inspection-documents/current.json`
to capture proposed/final rules, BIS export controls, FDA/CMS notices, EPA actions,
and tariff/trade rulings while on public inspection — before formal publication.

Pure parsing, sector/NAICS/SIC mapping, and Neo4j proposal helpers (zero I/O).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.entity_resolution import normalize_name
from shared.utils.text import clip_words

PUBLIC_INSPECTION_URL = "https://www.federalregister.gov/api/v1/public-inspection-documents/current.json"

# High-alpha federal regulatory agencies (Federal Register agency slugs -> category, base materiality, NAICS/SIC sectors).
AGENCY_PROFILES: Dict[str, Tuple[str, float, Tuple[str, ...], Tuple[str, ...]]] = {
    "industry-and-security-bureau": ("export_controls", 0.95, ("3344", "3345", "3364"), ("3674", "3559", "3721")),
    "commerce-department": ("export_controls", 0.80, ("3344", "3311", "3364"), ("3674", "3312")),
    "international-trade-administration": ("tariff_trade", 0.85, ("3311", "3344", "3361"), ("3312", "3674", "3711")),
    "international-trade-commission": ("tariff_trade", 0.85, ("3344", "3311", "3361"), ("3674", "3312", "3711")),
    "trade-representative-office-of-united-states": ("tariff_trade", 0.95, ("3344", "3361", "4481"), ("3674", "3711", "5311")),
    "food-and-drug-administration": ("fda_cms", 0.90, ("3254", "3391"), ("2834", "2836", "3841")),
    "centers-for-medicare-medicaid-services": ("fda_cms", 0.90, ("5241", "6211", "3254"), ("6324", "8062", "2834")),
    "environmental-protection-agency": ("epa_environmental", 0.80, ("2111", "3241", "2211", "3251"), ("1311", "2911", "4911", "2821")),
    "federal-trade-commission": ("antitrust_enforcement", 0.90, ("5182", "5191", "4541"), ("7370", "7372", "5961")),
    "justice-department": ("antitrust_enforcement", 0.85, ("5182", "5191", "4811"), ("7370", "4512")),
    "foreign-assets-control-office": ("sanctions_ofac", 0.95, ("5221", "4831", "2111"), ("6021", "4412", "1311")),
    "securities-and-exchange-commission": ("financial_regulation", 0.80, ("5231", "5221"), ("6211", "6021")),
    "commodity-futures-trading-commission": ("financial_regulation", 0.80, ("5231",), ("6200", "6211")),
    "federal-communications-commission": ("energy_telecom", 0.75, ("5173", "5174"), ("4812", "4813")),
    "energy-department": ("energy_telecom", 0.75, ("2211", "2111", "3359"), ("4911", "1311", "3690")),
    "federal-aviation-administration": ("aviation_defense", 0.85, ("3364", "4811"), ("3721", "4512")),
    "defense-department": ("aviation_defense", 0.85, ("3364", "3345"), ("3721", "3760", "3812")),
}

# Departments that sign the papers of every bureau they hold: a fisheries rule is Commerce's and a drug-scheduling rule is Justice's. Where a
# bureau with no profile of its own is named beside one, the department gives the score and not the subject. The antitrust division is the subject.
_DEPARTMENTS = frozenset({"commerce-department", "justice-department"})
_SUBJECT_BUREAUS = frozenset({"antitrust-division"})

# Fallback ticker maps for sector/keyword routing when company_profile SIC table is absent.
CATEGORY_DEFAULT_TICKERS: Dict[str, Tuple[str, ...]] = {
    "export_controls": ("NVDA", "AMD", "INTC", "AVGO", "ASML", "AMAT", "LRCX", "KLAC"),
    "tariff_trade": ("AAPL", "TSLA", "CAT", "DE", "NUE", "STLD", "NKE"),
    "fda_cms": ("UNH", "HUM", "CVS", "CI", "LLY", "PFE", "JNJ", "ABBV"),
    "epa_environmental": ("XOM", "CVX", "COP", "MPC", "VLO", "NEE", "DUK"),
    "antitrust_enforcement": ("GOOGL", "AAPL", "AMZN", "META", "MSFT"),
    "sanctions_ofac": ("JPM", "BAC", "XOM", "CVX", "FRO", "STNG"),
    "aviation_defense": ("BA", "LMT", "RTX", "GD", "NOC", "LHX"),
    "energy_telecom": ("T", "VZ", "TMUS", "NEE", "CEG", "VST"),
}

_HIGH_SIGNAL_PATTERNS: Tuple[Tuple[str, re.Pattern, float], ...] = (
    ("export_controls", re.compile(r"\b(?:entity\s+list|export\s+administration\s+regulations|advanced\s+computing|semiconductor\s+manufacturing|(?-i:EAR|BIS))\b", re.I), 0.95),
    ("tariff_trade", re.compile(r"\b(?:section\s+301|section\s+232|antidumping|countervailing\s+dut(?:y|ies)|tariff|harmonized\s+tariff)\b", re.I), 0.90),
    ("fda_cms", re.compile(r"\b(?:medicare\s+advantage|reimbursement\s+rate|drug\s+pricing|inflation\s+reduction\s+act|black\s+box|advisory\s+committee|new\s+drug\s+application|biologics)\b", re.I), 0.88),
    ("epa_environmental", re.compile(r"\b(?:pfas|tailpipe\s+emissions|power\s+plant\s+emissions|clean\s+air\s+act|superfund|methane\s+rule|renewable\s+fuel\s+standard)\b", re.I), 0.85),
    ("antitrust_enforcement", re.compile(r"\b(?:hart-scott-rodino|merger\s+guidelines|antitrust|unfair\s+methods\s+of\s+competition|monopolization)\b", re.I), 0.90),
    ("sanctions_ofac", re.compile(r"\b(?:specially\s+designated\s+nationals|blocking\s+property|ofac|sanctions\s+regulations)\b", re.I), 0.95),
)

_MATERIAL_DOC_TYPES = frozenset({"RULE", "PRORULE", "PRESDOCU", "NOTICE"})


@dataclass(frozen=True)
class PublicInspectionDoc:
    document_number: str
    doc_type: str
    title: str
    agencies: Tuple[str, ...]
    agency_slugs: Tuple[str, ...]
    category: str
    publication_date: Optional[date]
    filed_at: Optional[datetime]
    pdf_url: Optional[str]
    html_url: Optional[str]
    naics_codes: Tuple[str, ...]
    sic_codes: Tuple[str, ...]
    affected_tickers: Tuple[str, ...]
    materiality_score: float
    is_material: bool
    is_prepublication: bool = True
    # The companies the title or subject names; affected_tickers may also hold a whole sector's usual names.
    named_tickers: Tuple[str, ...] = ()


def _parse_date(val: Any) -> Optional[date]:
    if not val:
        return None
    try:
        return datetime.fromisoformat(str(val)[:10]).date()
    except ValueError:
        return None


def _parse_dt(val: Any) -> Optional[datetime]:
    if not val:
        return None
    try:
        return datetime.fromisoformat(str(val).replace("Z", "+00:00"))
    except ValueError:
        return None


# A company's legal form, as it is printed after (or inside) its name.
_LEGAL_FORM = re.compile(r"[\s,]*\b(?:Inc|Incorporated|Corp|Corporation|Co|Company|LLC|L\.L\.C|Ltd|Limited|PLC|plc|LP|L\.P|N\.V|S\.A"
                         r"|AG|SE|Holdings?|Group|Fund|Trust)\b")


def _names_a_company(phrase: str, after: str) -> bool:
    """Whether a matched phrase is printed as a company. Shortened names collide with ordinary words (Mexico Fund Inc is "MEXICO",
    Korea Fund "KOREA", People Inc "PEOPLE", City Holding "CITY"), so one word alone counts only with its legal form beside it."""
    return len(normalize_name(phrase).split()) > 1 or bool(_LEGAL_FORM.search(phrase) or _LEGAL_FORM.match(after))


def _extract_named_tickers(text: str, resolver: Any) -> List[str]:
    if resolver is None or not text:
        return []
    found: List[str] = []
    # Check capitalized phrases & semicolon/comma-separated entity mentions against resolver.
    for m in re.finditer(r"\b[A-Z][A-Za-z0-9&.\-]*(?:\s+[A-Z][A-Za-z0-9&.\-]*){0,4}\b", text):
        if not _names_a_company(m.group(), text[m.end():m.end() + 20]):
            continue
        hit = resolver.resolve_to_parent(m.group(), allow_ticker=False)
        if hit and hit.parent_ticker and hit.parent_ticker not in found:
            found.append(hit.parent_ticker)
    return found


def parse_public_inspection(
    body: Mapping[str, Any],
    *,
    resolver: Any = None,
    sic_to_tickers: Optional[Mapping[str, Sequence[str]]] = None,
    min_materiality: float = 0.65,
) -> List[PublicInspectionDoc]:
    """Parse `/public-inspection-documents/current.json` into pre-publication regulatory alerts."""
    sic_to_tickers = sic_to_tickers or {}
    out: List[PublicInspectionDoc] = []

    for rec in body.get("results") or []:
        if not isinstance(rec, dict):
            continue
        doc_num = str(rec.get("document_number") or "").strip()
        title = str(rec.get("title") or "").strip()
        if not doc_num or not title:
            continue

        raw_type = str(rec.get("type") or rec.get("document_type") or "NOTICE").strip().upper()
        if raw_type == "PROPOSED RULE":
            doc_type = "PRORULE"
        elif raw_type == "PRESIDENTIAL DOCUMENT":
            doc_type = "PRESDOCU"
        elif raw_type == "RULE":
            doc_type = "RULE"
        else:
            doc_type = "NOTICE" if raw_type not in _MATERIAL_DOC_TYPES else raw_type

        raw_agencies = rec.get("agencies") or []
        agency_names: List[str] = []
        agency_slugs: List[str] = []
        for a in raw_agencies:
            if isinstance(a, dict):
                nm = str(a.get("name") or a.get("raw_name") or "").strip()
                slug = str(a.get("slug") or "").strip().lower()
                if nm:
                    agency_names.append(nm)
                if slug:
                    agency_slugs.append(slug)
            elif isinstance(a, str) and a.strip():
                agency_names.append(a.strip())

        best_cat = "other"
        best_score = 0.0
        named_by = ""
        naics: Set[str] = set()
        sics: Set[str] = set()

        for slug in agency_slugs:
            profile = AGENCY_PROFILES.get(slug)
            if profile:
                cat, score, n_codes, s_codes = profile
                naics.update(n_codes)
                sics.update(s_codes)
                if score > best_score:
                    best_cat, best_score = cat, score
                    named_by = slug
        if named_by in _DEPARTMENTS and any(s not in AGENCY_PROFILES and s not in _SUBJECT_BUREAUS for s in agency_slugs):
            best_cat = "other"

        search_text = f"{title} {rec.get('subject_1') or ''} {rec.get('subject_2') or ''} {rec.get('subject_3') or ''}"
        kw_hit = False
        for cat, pat, score in _HIGH_SIGNAL_PATTERNS:
            if pat.search(search_text):
                kw_hit = True
                if score >= best_score:
                    best_cat, best_score = cat, score

        # Rules and proposed rules from watched agencies carry higher pre-publication materiality than routine notices.
        if doc_type in ("RULE", "PRORULE", "PRESDOCU") and best_score > 0:
            best_score = min(1.0, best_score + 0.05)
        elif doc_type == "NOTICE" and not kw_hit:
            # Routine administrative notices (e.g. meeting announcements) without high-signal terms are down-weighted.
            best_score = round(best_score * 0.65, 3)

        tickers: List[str] = _extract_named_tickers(search_text, resolver)
        named = tuple(tickers[:25])
        for s in sorted(sics):
            for t in sic_to_tickers.get(s, ()):
                tu = str(t).upper()
                if tu and tu not in tickers:
                    tickers.append(tu)
        if not tickers and best_cat in CATEGORY_DEFAULT_TICKERS and (kw_hit or doc_type in ("RULE", "PRORULE", "PRESDOCU")):
            tickers.extend(CATEGORY_DEFAULT_TICKERS[best_cat])

        is_material = best_score >= min_materiality and (kw_hit or doc_type in ("RULE", "PRORULE", "PRESDOCU"))
        out.append(PublicInspectionDoc(
            document_number=doc_num,
            doc_type=doc_type,
            title=title,
            agencies=tuple(agency_names),
            agency_slugs=tuple(agency_slugs),
            category=best_cat,
            publication_date=_parse_date(rec.get("publication_date")),
            filed_at=_parse_dt(rec.get("filed_at")),
            pdf_url=rec.get("pdf_url") or None,
            html_url=rec.get("html_url") or None,
            naics_codes=tuple(sorted(naics)),
            sic_codes=tuple(sorted(sics)),
            affected_tickers=tuple(tickers[:25]),
            materiality_score=round(best_score, 3),
            is_material=is_material,
            is_prepublication=True,
            named_tickers=named,
        ))
    return out


def build_regulatory_graph_proposals(docs: Sequence[PublicInspectionDoc]) -> List[Dict[str, Any]]:
    """Build Neo4j Topics.ONTOLOGY_PROPOSALS linking affected tickers & agencies to pre-publication rules."""
    from shared.models.ontology import VALID_PREDICATES
    from shared.utils.edge_proposals import refusal_reason

    proposals: List[Dict[str, Any]] = []
    for doc in docs:
        if not doc.is_material:
            continue
        reg_node = f"FR:{doc.document_number}"
        for ticker in doc.affected_tickers:
            rel = "REGULATORY_EXPOSURE"
            if rel in VALID_PREDICATES and refusal_reason(rel, ticker, reg_node, doc.title) is None:
                proposals.append({
                    "entity_id": ticker,
                    "action": "LINK_ENTITY",
                    "source": "federal_register_public_inspection",
                    "data": {
                        "source_label": "Company",
                        "target_id": reg_node,
                        "target_label": "RegulatoryAction",
                        "relation_type": rel,
                        "confidence": doc.materiality_score,
                        "weight": doc.materiality_score,
                        "properties": {
                            "source": "federal_register_public_inspection",
                            "title": clip_words(doc.title, 200),
                            "doc_type": doc.doc_type,
                            "category": doc.category,
                            "prepublication": True,
                        },
                    },
                })
        for agency in doc.agencies[:3]:
            rel = "RELATED_TO"
            if rel in VALID_PREDICATES and refusal_reason(rel, agency, reg_node, doc.title) is None:
                proposals.append({
                    "entity_id": agency,
                    "action": "LINK_ENTITY",
                    "source": "federal_register_public_inspection",
                    "data": {
                        "source_label": "GovernmentAgency",
                        "target_id": reg_node,
                        "target_label": "RegulatoryAction",
                        "relation_type": rel,
                        "confidence": 0.95,
                        "weight": 0.95,
                        "properties": {"source": "federal_register_public_inspection", "doc_type": doc.doc_type},
                    },
                })
    return proposals


__all__ = [
    "AGENCY_PROFILES",
    "CATEGORY_DEFAULT_TICKERS",
    "PUBLIC_INSPECTION_URL",
    "PublicInspectionDoc",
    "build_regulatory_graph_proposals",
    "parse_public_inspection",
]

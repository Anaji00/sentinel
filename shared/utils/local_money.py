"""
shared/utils/local_money.py

Money where the reader lives (reports/Everyday reader features - 16 Dec.md, F3): federal spending by county (USAspending, by place of
performance) and private capital raised by companies and funds in a state (SEC Form D). Pure: API payloads and filing XML in, rows out.
services/agents/everyday_job.py makes the requests, paced and capped, and writes the keys below; services/api_gateway/routes/everyday.py
only reads them.

Privacy: a Form D names the issuer's executives and promoters with their addresses. Only the issuer, its city and state, industry, fund
type, amounts and investor count are kept here; people are not.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from datetime import date
from typing import Any, Dict, Iterable, List, Literal, Mapping, Optional, Tuple, TypedDict

# Postal code -> (two-digit FIPS, name). The 50 states, DC and Puerto Rico: the places USAspending maps by county.
STATES: Dict[str, Tuple[str, str]] = {
    "AL": ("01", "Alabama"), "AK": ("02", "Alaska"), "AZ": ("04", "Arizona"), "AR": ("05", "Arkansas"), "CA": ("06", "California"),
    "CO": ("08", "Colorado"), "CT": ("09", "Connecticut"), "DE": ("10", "Delaware"), "DC": ("11", "District of Columbia"),
    "FL": ("12", "Florida"), "GA": ("13", "Georgia"), "HI": ("15", "Hawaii"), "ID": ("16", "Idaho"), "IL": ("17", "Illinois"),
    "IN": ("18", "Indiana"), "IA": ("19", "Iowa"), "KS": ("20", "Kansas"), "KY": ("21", "Kentucky"), "LA": ("22", "Louisiana"),
    "ME": ("23", "Maine"), "MD": ("24", "Maryland"), "MA": ("25", "Massachusetts"), "MI": ("26", "Michigan"), "MN": ("27", "Minnesota"),
    "MS": ("28", "Mississippi"), "MO": ("29", "Missouri"), "MT": ("30", "Montana"), "NE": ("31", "Nebraska"), "NV": ("32", "Nevada"),
    "NH": ("33", "New Hampshire"), "NJ": ("34", "New Jersey"), "NM": ("35", "New Mexico"), "NY": ("36", "New York"),
    "NC": ("37", "North Carolina"), "ND": ("38", "North Dakota"), "OH": ("39", "Ohio"), "OK": ("40", "Oklahoma"), "OR": ("41", "Oregon"),
    "PA": ("42", "Pennsylvania"), "RI": ("44", "Rhode Island"), "SC": ("45", "South Carolina"), "SD": ("46", "South Dakota"),
    "TN": ("47", "Tennessee"), "TX": ("48", "Texas"), "UT": ("49", "Utah"), "VT": ("50", "Vermont"), "VA": ("51", "Virginia"),
    "WA": ("53", "Washington"), "WV": ("54", "West Virginia"), "WI": ("55", "Wisconsin"), "WY": ("56", "Wyoming"), "PR": ("72", "Puerto Rico"),
}
STATE_BY_FIPS = {fips: code for code, (fips, _) in STATES.items()}

MAX_FORM_D_BYTES = 512_000
MIN_FIRST_SALE_YEAR = 1990
RAISES_DAYS = 14
FORM_D_MAX_TRIES = 3

# Redis keys (JSON). A missing key means "not collected yet", never "none".
COUNTIES_KEY = "sentinel:everyday:counties:{state}:{fy}"       # {"at", "fiscal_year", "counties": [CountyRow + change_pct]}
COUNTY_KEY = "sentinel:everyday:county:{fips}:{fy}"            # {"at", "agencies", "contracts", "grants"} or {"at", "unavailable": true}
COUNTY_TRIES_KEY = "sentinel:everyday:county_tries"            # hash fips -> failed attempts
RAISES_KEY = "sentinel:everyday:formd_list:{state}"            # {"at", "from", "to", "total", "hits": [FormDHit]}
FORM_D_KEY = "sentinel:everyday:formd:"                        # + accession -> parse_form_d() facts, or {"unreadable": true}
FORM_D_TRIES_KEY = "sentinel:everyday:formd_tries"             # hash accession -> failed attempts

Category = Literal["private_equity", "venture", "hedge", "real_estate", "other_fund", "company"]
CATEGORY_WORDS: Dict[str, str] = {
    "private_equity": "Private equity fund", "venture": "Venture capital fund", "hedge": "Hedge fund", "real_estate": "Real estate",
    "other_fund": "Other investment fund", "company": "Company raising money",
}


def state_code(value: Optional[str]) -> Optional[str]:
    code = str(value or "").strip().upper()
    return code if code in STATES else None


def county_fips(value: Optional[str]) -> Optional[str]:
    """A five-digit county FIPS whose state part is known ('48453'), else None."""
    text = str(value or "").strip()
    return text if re.fullmatch(r"\d{5}", text) and text[:2] in STATE_BY_FIPS else None


def fiscal_year(today: date) -> int:
    """The latest complete federal fiscal year (October to September): FY2026 ended 30 Sep 2026."""
    return today.year if today.month >= 10 else today.year - 1


def fiscal_window(fy: int) -> Dict[str, str]:
    return {"start_date": f"{fy - 1}-10-01", "end_date": f"{fy}-09-30"}


def _float(v: Any) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f else None


def _int(v: Any) -> Optional[int]:
    f = _float(v)
    return int(f) if f is not None else None


class CountyRow(TypedDict):
    fips: str
    name: str
    amount: float
    population: Optional[int]
    per_capita: Optional[float]


def county_rows(payload: Mapping[str, Any], state: str) -> List[CountyRow]:
    """spending_by_geography (geo_layer county) results for one state, most federal dollars first.
    Rows outside the state (USAspending answers by place-of-performance filter, which can include stray codes) are dropped."""
    prefix = STATES[state][0]
    out: List[CountyRow] = []
    for r in payload.get("results") or []:
        fips = county_fips(r.get("shape_code"))
        amount = _float(r.get("aggregated_amount"))
        if fips is None or not fips.startswith(prefix) or amount is None:
            continue
        pop = _int(r.get("population"))
        per = _float(r.get("per_capita"))
        if per is None and pop:
            per = amount / pop
        out.append({"fips": fips, "name": str(r.get("display_name") or fips), "amount": round(amount, 2), "population": pop,
                    "per_capita": round(per, 2) if per is not None else None})
    out.sort(key=lambda c: (-c["amount"], c["fips"]))
    return out


def county_change(current: Optional[float], previous: Optional[float]) -> Optional[float]:
    """Percentage change from the year before; None without a positive base."""
    if current is None or previous is None or previous <= 0:
        return None
    return round((current / previous - 1.0) * 100.0, 1)


def rank_of(rows: List[CountyRow], fips: str) -> Optional[Dict[str, int]]:
    """Where a county stands in its state by dollars per resident and by total, 1 = most."""
    if not any(r["fips"] == fips for r in rows):
        return None
    by_total = sorted(rows, key=lambda r: -r["amount"])
    per = sorted((r for r in rows if r["per_capita"] is not None), key=lambda r: -r["per_capita"])
    return {"per_capita": next((i + 1 for i, r in enumerate(per) if r["fips"] == fips), 0),
            "total": next(i + 1 for i, r in enumerate(by_total) if r["fips"] == fips), "of": len(rows)}


def counties_due(by_state: Mapping[str, Iterable[Mapping[str, Any]]], have: Iterable[str], limit: int) -> List[str]:
    """The next counties whose detail to collect: those without a stored detail, at most `limit`. A county comes early if it is near the
    top by total dollars (where most readers live) or by dollars per resident (where a one-off award can make a small county look like
    the most helped, until its detail shows it): ordered by the better of its two ranks."""
    done = set(have)
    rows = [r for rows in by_state.values() for r in rows if county_fips(r.get("fips")) and r.get("fips") not in done]
    by_total = sorted(rows, key=lambda r: (-float(r.get("amount") or 0.0), str(r.get("fips"))))
    by_head = sorted((r for r in rows if r.get("per_capita") is not None), key=lambda r: (-float(r["per_capita"]), str(r.get("fips"))))
    best: Dict[str, int] = {}
    for ranked in (by_total, by_head):
        for i, r in enumerate(ranked):
            f = str(r.get("fips"))
            best[f] = min(best.get(f, i), i)
    order = sorted(best, key=lambda f: (best[f], f))
    return order[: max(0, limit)]


def give_up(tries: int) -> bool:
    """True once an item has failed FORM_D_MAX_TRIES times: it is parked rather than fetched again every run."""
    return tries >= FORM_D_MAX_TRIES


def agency_rows(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """spending_by_category/awarding_agency results: [{agency, code, amount}] largest first."""
    out = []
    for r in payload.get("results") or []:
        amount = _float(r.get("amount"))
        if amount is None:
            continue
        out.append({"agency": str(r.get("name") or "Unknown agency"), "code": r.get("code"), "amount": round(amount, 2)})
    out.sort(key=lambda r: -r["amount"])
    return out


ONE_AWARD_SHARE = 0.5
# USAspending's buckets for many small or redacted recipients: never one recipient.
_NOT_ONE_RECIPIENT = re.compile(r"MULTIPLE RECIPIENTS|REDACTED|INDIVIDUAL RECIPIENTS|MISCELLANEOUS", re.I)


def recipient_rows(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """spending_by_category/recipient results: [{name, amount}] largest first. These amounts are the year's obligations (the query's
    time period), unlike an award's lifetime value; buckets of many recipients are dropped."""
    out = []
    for r in payload.get("results") or []:
        amount = _float(r.get("amount"))
        name = str(r.get("name") or "").strip()
        if amount is None or amount <= 0 or not name or _NOT_ONE_RECIPIENT.search(name):
            continue
        out.append({"name": name, "amount": round(amount, 2)})
    out.sort(key=lambda r: -r["amount"])
    return out


def _name_key(name: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(name or "").upper())


def one_award(total: Optional[float], recipients: Iterable[Mapping[str, Any]], awards: Iterable[Mapping[str, Any]]
              ) -> Optional[Dict[str, Any]]:
    """When one recipient got more than ONE_AWARD_SHARE of the county's federal dollars this year: who, how much, what share, and that
    recipient's largest award listed for the county (id, agency, link) when one matches by name. None when no recipient dominates or the
    total is unknown."""
    if not total or total <= 0:
        return None
    top = max(recipients, key=lambda r: float(r.get("amount") or 0.0), default=None)
    if top is None or float(top.get("amount") or 0.0) <= ONE_AWARD_SHARE * total:
        return None
    key = _name_key(top.get("name"))
    match = max((a for a in awards if _name_key(a.get("recipient")) == key), key=lambda a: float(a.get("amount") or 0.0), default=None)
    return {"recipient": str(top.get("name")).title(), "amount": round(float(top["amount"]), 2),
            "share_pct": round(float(top["amount"]) / total * 100.0, 1),
            "award_id": match.get("award_id") if match else None, "agency": match.get("agency") if match else None,
            "url": match.get("url") if match else None}


SortBy = Literal["total", "per_resident"]


def sort_counties(rows: Iterable[Mapping[str, Any]], by: SortBy, checked: Mapping[str, Optional[Mapping[str, Any]]]) -> List[Dict[str, Any]]:
    """County rows for the list, each with `checked` (its detail has been read, so one_award is known) and `one_award`.

    by "total": most dollars first. by "per_resident": the dollars per resident without a dominating recipient's share, so a one-off
    award never puts a small county at the top; counties not yet checked come after the checked ones, since that can't be ruled out
    for them yet."""
    out: List[Dict[str, Any]] = []
    for r in rows:
        fips = str(r.get("fips"))
        flag = checked.get(fips)
        pop = r.get("population")
        rest = float(r.get("amount") or 0.0) - (float(flag["amount"]) if flag else 0.0)
        out.append({**r, "checked": fips in checked, "one_award": dict(flag) if flag else None,
                    "per_capita_without_one_award": round(max(rest, 0.0) / pop, 2) if flag and pop else None})
    if by == "per_resident":
        def head(c: Dict[str, Any]) -> Optional[float]:
            return c["per_capita_without_one_award"] if c["one_award"] else c.get("per_capita")
        out.sort(key=lambda c: (not c["checked"], head(c) is None, -(head(c) or 0.0), -float(c.get("amount") or 0.0)))
    else:
        out.sort(key=lambda c: (-float(c.get("amount") or 0.0), str(c.get("fips"))))
    return out


def award_rows(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """spending_by_award results: the largest awards with activity in the window. 'Award Amount' is the award's lifetime value, not the
    year's spending; the view says so."""
    out = []
    for r in payload.get("results") or []:
        amount = _float(r.get("Award Amount"))
        gid = str(r.get("generated_internal_id") or "")
        if amount is None:
            continue
        out.append({"award_id": r.get("Award ID"), "recipient": str(r.get("Recipient Name") or "Unknown recipient").title(),
                    "amount": round(amount, 2), "agency": r.get("Awarding Agency"), "description": str(r.get("Description") or "")[:240],
                    "start_date": str(r.get("Start Date") or "")[:10] or None,
                    "url": f"https://www.usaspending.gov/award/{gid}" if re.fullmatch(r"[A-Za-z0-9_\-.]+", gid) else None})
    return out


# ── Form D ────────────────────────────────────────────────────────────────────

class FormDHit(TypedDict):
    accession: str
    cik: str
    name: str
    city: Optional[str]
    state: Optional[str]
    file_date: Optional[str]
    amendment: bool


def efts_hits(payload: Mapping[str, Any]) -> Tuple[List[FormDHit], int]:
    """EDGAR full-text search results for forms=D: (one row per filing, total count EDGAR reports). The business location is
    'City, ST'; the name loses its '(CIK ...)' suffix."""
    hits = (payload.get("hits") or {})
    total_raw = hits.get("total")
    total = _int(total_raw.get("value") if isinstance(total_raw, Mapping) else total_raw) or 0
    out: List[FormDHit] = []
    seen = set()
    for h in hits.get("hits") or []:
        src = h.get("_source") or {}
        adsh = str(src.get("adsh") or str(h.get("_id") or "").split(":")[0])
        ciks = src.get("ciks") or []
        if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", adsh) or not ciks or adsh in seen:
            continue
        seen.add(adsh)
        names = src.get("display_names") or [""]
        name = re.sub(r"\s*\(CIK \d+\)\s*$", "", str(names[0])).strip()
        loc = str((src.get("biz_locations") or [""])[0] or "")
        city, _, st = loc.rpartition(",")
        out.append({"accession": adsh, "cik": str(ciks[0]).lstrip("0") or "0", "name": name or "Unnamed issuer",
                    "city": city.strip().title() or None, "state": st.strip().upper() or None,
                    "file_date": str(src.get("file_date") or "")[:10] or None,
                    "amendment": str(src.get("file_type") or src.get("form") or "").upper().endswith("/A")})
    return out, total


def form_d_doc_url(cik: str, accession: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/primary_doc.xml"


def form_d_index_url(cik: str, accession: str) -> str:
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/{accession}-index.htm"


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _find(root: ET.Element, path: str) -> Optional[ET.Element]:
    """Namespace-blind path lookup ('offeringData/industryGroup/industryGroupType')."""
    node: Optional[ET.Element] = root
    for part in path.split("/"):
        if node is None:
            return None
        node = next((c for c in node if _local(c.tag) == part), None)
    return node


def _text(root: ET.Element, path: str) -> Optional[str]:
    node = _find(root, path)
    text = (node.text or "").strip() if node is not None else ""
    return text or None


def _money(text: Optional[str]) -> Optional[float]:
    """A dollar figure; None for 'Indefinite', blank or unreadable."""
    if text is None:
        return None
    f = _float(text.replace(",", "").replace("$", ""))
    return f if f is not None and f >= 0 else None


def parse_form_d(xml_text: str) -> Optional[Dict[str, Any]]:
    """The facts of a Form D primary_doc.xml that a reader needs, or None when the document can't be read.

    Documents declaring a DTD or entities are refused unread (no entity expansion on SEC-served text), as is anything over
    MAX_FORM_D_BYTES. Related persons (names, addresses, phone) are not read.
    """
    if not xml_text or len(xml_text) > MAX_FORM_D_BYTES or re.search(r"<!(DOCTYPE|ENTITY)", xml_text, re.I):
        return None
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return None
    if _local(root.tag) != "edgarSubmission":
        return None
    industry = _text(root, "offeringData/industryGroup/industryGroupType")
    fund_type = _text(root, "offeringData/industryGroup/investmentFundInfo/investmentFundType")
    first_sale = _text(root, "offeringData/typeOfFiling/dateOfFirstSale/value")
    if first_sale and (not re.fullmatch(r"\d{4}-\d{2}-\d{2}", first_sale) or int(first_sale[:4]) < MIN_FIRST_SALE_YEAR):
        first_sale = None
    ex_node = _find(root, "offeringData/federalExemptionsExclusions")
    exemptions = [(c.text or "").strip() for c in (list(ex_node) if ex_node is not None else []) if (c.text or "").strip()]
    sec_types = []
    types_node = _find(root, "offeringData/typesOfSecuritiesOffered")
    for c in types_node if types_node is not None else []:
        name = _local(c.tag)
        if name.startswith("is") and (c.text or "").strip().lower() == "true":
            sec_types.append(re.sub(r"(?<!^)(?=[A-Z])", " ", name[2:]).replace(" Type", "").lower())
    other = _text(root, "offeringData/typesOfSecuritiesOffered/descriptionOfOtherType")
    record = {
        "name": _text(root, "primaryIssuer/entityName"),
        "city": (_text(root, "primaryIssuer/issuerAddress/city") or "").title() or None,
        "state": _text(root, "primaryIssuer/issuerAddress/stateOrCountry"),
        "entity_type": _text(root, "primaryIssuer/entityType"),
        "year_of_inc": _text(root, "primaryIssuer/yearOfInc/value"),
        "industry": industry,
        "fund_type": fund_type,
        "amendment": (_text(root, "offeringData/typeOfFiling/newOrAmendment/isAmendment") or "").lower() == "true",
        "first_sale": first_sale,
        "offering_amount": _money(_text(root, "offeringData/offeringSalesAmounts/totalOfferingAmount")),
        "amount_sold": _money(_text(root, "offeringData/offeringSalesAmounts/totalAmountSold")),
        "investors": _int(_text(root, "offeringData/investors/totalNumberAlreadyInvested")),
        "non_accredited": (_text(root, "offeringData/investors/hasNonAccreditedInvestors") or "").lower() == "true",
        "minimum_investment": _money(_text(root, "offeringData/minimumInvestmentAccepted")),
        "exemptions": exemptions,
        "securities": sec_types + ([other[:80]] if other else []),
        "revenue_range": _text(root, "offeringData/issuerSize/revenueRange"),
    }
    record["category"] = categorise(industry, fund_type)
    return record


def categorise(industry: Optional[str], fund_type: Optional[str]) -> Category:
    """Private equity, venture, hedge, real estate, other pooled fund, or an operating company raising money."""
    ft = (fund_type or "").lower()
    ind = (industry or "").lower()
    if "private equity" in ft:
        return "private_equity"
    if "venture" in ft:
        return "venture"
    if "hedge" in ft:
        return "hedge"
    if "real estate" in ft or ind in ("reits and finance", "residential", "commercial", "construction", "other real estate"):
        return "real_estate"
    if "pooled investment fund" in ind or ft:
        return "other_fund"
    return "company"


def summarise_raises(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """Counts and dollars sold by city and by category, over filings whose document was read. Amendments count once each, like the
    filings themselves; their amount is the offering's running total, so dollars are summed over new filings only."""
    by_city: Dict[str, Dict[str, Any]] = {}
    by_cat: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        city = r.get("city") or "Unknown city"
        cat = r.get("category") or "company"
        sold = r.get("amount_sold") if not r.get("amendment") else None
        for bucket, key in ((by_city, city), (by_cat, cat)):
            b = bucket.setdefault(key, {"count": 0, "amount_sold": 0.0})
            b["count"] += 1
            b["amount_sold"] += float(sold or 0.0)
    cities = sorted(({"city": k, **v} for k, v in by_city.items()), key=lambda x: (-x["count"], -x["amount_sold"]))
    cats = sorted(({"category": k, "label": CATEGORY_WORDS.get(k, k), **v} for k, v in by_cat.items()), key=lambda x: -x["count"])
    return {"by_city": cities, "by_category": cats}

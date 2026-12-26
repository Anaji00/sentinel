"""
shared/utils/public_consumer_corp.py

Pure, stdlib-only parsers and signal calculators for free public consumer,
corporate-governance, product-safety, workforce, and innovation feeds:
  7. CFPB Consumer Complaints + 90-day velocity z-score anomaly detector
  8. SEC DEF 14A Executive Pay / CEO Pay Ratio & 8-K Item 5.07 Say-on-Pay votes
  9. NHTSA Vehicle Recalls + openFDA Drug/Device/Food Enforcement Recalls
 10. DOL H-1B LCA Hiring Disclosures & State WARN Act Layoff Notices
 11. FCC Equipment Authorizations (FCC ID) & USPTO PatentsView Grants

No network, database, or filesystem I/O here.
"""
from __future__ import annotations

import csv
import hashlib
import io
import math
import re
from collections import defaultdict
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.public_accountability import match_company_table, parse_flex_date, parse_float_amount

# CFPB canonical company names -> US listed ticker.
CFPB_COMPANY_TICKERS: Dict[str, str] = {
    "JPMORGAN CHASE & CO.": "JPM",
    "BANK OF AMERICA, NATIONAL ASSOCIATION": "BAC",
    "WELLS FARGO & COMPANY": "WFC",
    "CITIBANK, N.A.": "C",
    "CAPITAL ONE FINANCIAL CORPORATION": "COF",
    "SYNCHRONY FINANCIAL": "SYF",
    "AMERICAN EXPRESS COMPANY": "AXP",
    "DISCOVER BANK": "DFS",
    "U.S. BANCORP": "USB",
    "PNC Bank N.A.": "PNC",
    "TRUIST FINANCIAL CORPORATION": "TFC",
    "PAYPAL HOLDINGS, INC.": "PYPL",
    "Block, Inc.": "XYZ",
    "COINBASE, INC.": "COIN",
    "Affirm Holdings, Inc.": "AFRM",
    "SoFi Technologies, Inc.": "SOFI",
    "EQUIFAX, INC.": "EFX",
    "TRANSUNION INTERMEDIATE HOLDINGS, INC.": "TRU",
    "Experian Information Solutions Inc.": "EXPGY",
    "GOLDMAN SACHS BANK USA": "GS",
    "ALLY FINANCIAL INC.": "ALLY",
    "Bread Financial Holdings, Inc.": "BFH",
    "CARVANA CO.": "CVNA",
    "SANTANDER CONSUMER USA HOLDINGS INC.": "SAN",
    "Navient Solutions, LLC.": "NAVI",
    "SLM CORPORATION": "SLM",
    "ROBINHOOD MARKETS, INC.": "HOOD",
    "CHIME FINANCIAL, INC.": "CHYM",
}

_CFPB_FRAGMENTS: Tuple[Tuple[str, str], ...] = (
    ("jpmorgan", "JPM"),
    ("jpmorganchase", "JPM"),
    ("chase", "JPM"),
    ("bank of america", "BAC"),
    ("wells fargo", "WFC"),
    ("citibank", "C"),
    ("citigroup", "C"),
    ("capital one", "COF"),
    ("synchrony", "SYF"),
    ("american express", "AXP"),
    ("discover", "DFS"),
    ("u.s. bancorp", "USB"),
    ("pnc bank", "PNC"),
    ("truist", "TFC"),
    ("paypal", "PYPL"),
    ("block, inc", "XYZ"),
    ("square, inc", "XYZ"),
    ("coinbase", "COIN"),
    ("affirm", "AFRM"),
    ("sofi", "SOFI"),
    ("equifax", "EFX"),
    ("transunion", "TRU"),
    ("goldman sachs", "GS"),
    ("ally financial", "ALLY"),
    ("robinhood", "HOOD"),
    ("carvana", "CVNA"),
)

AUTO_AND_SAFETY_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("tesla", "TSLA"),
    ("ford motor", "F"),
    ("general motors", "GM"),
    ("chevrolet", "GM"),
    ("cadillac", "GM"),
    ("toyota", "TM"),
    ("lexus", "TM"),
    ("honda", "HMC"),
    ("stellantis", "STLA"),
    ("chrysler", "STLA"),
    ("fca us", "STLA"),
    ("rivian", "RIVN"),
    ("lucid", "LCID"),
    ("volkswagen", "VWAGY"),
    ("bmw", "BMWYY"),
    ("mercedes", "MBGYY"),
    ("hyundai", "HYMTF"),
    ("kia", "KIMTF"),
    ("subaru", "FUJHY"),
    ("nissan", "NSANY"),
    ("medtronic", "MDT"),
    ("abbott", "ABT"),
    ("boston scientific", "BSX"),
    ("stryker", "SYK"),
    ("intuitive surgical", "ISRG"),
    ("baxter", "BAX"),
    ("becton, dickinson", "BDX"),
    ("bd", "BDX"),
    ("dexcom", "DXCM"),
    ("johnson & johnson", "JNJ"),
    ("pfizer", "PFE"),
    ("eli lilly", "LLY"),
    ("merck", "MRK"),
    ("bristol-myers", "BMY"),
    ("abbvie", "ABBV"),
    ("amgen", "AMGN"),
    ("gilead", "GILD"),
    ("novartis", "NVS"),
    ("novo nordisk", "NVO"),
    ("sanofi", "SNY"),
    ("astrazeneca", "AZN"),
    ("procter & gamble", "PG"),
    ("pepsico", "PEP"),
    ("coca-cola", "KO"),
    ("kraft heinz", "KHC"),
    ("general mills", "GIS"),
    ("tyson", "TSN"),
    ("conagra", "CAG"),
    ("walmart", "WMT"),
    ("costco", "COST"),
    ("kroger", "KR"),
    ("target", "TGT"),
    ("boeing", "BA"),
    ("ge aerospace", "GE"),
    ("ge healthcare", "GEHC"),
    ("philips", "PHG"),
    ("resmed", "RMD"),
)

TECH_INNOVATION_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("apple", "AAPL"),
    ("nvidia", "NVDA"),
    ("meta platforms", "META"),
    ("facebook", "META"),
    ("google", "GOOGL"),
    ("alphabet", "GOOGL"),
    ("microsoft", "MSFT"),
    ("amazon", "AMZN"),
    ("qualcomm", "QCOM"),
    ("broadcom", "AVGO"),
    ("intel", "INTC"),
    ("advanced micro devices", "AMD"),
    ("tesla", "TSLA"),
    ("axon enterprise", "AXON"),
    ("motorola solutions", "MSI"),
    ("garmin", "GRMN"),
    ("sonos", "SONO"),
    ("roku", "ROKU"),
    ("cisco", "CSCO"),
    ("arista", "ANET"),
    ("ubiquiti", "UI"),
    ("honeywell", "HON"),
    ("dell", "DELL"),
    ("hp inc", "HPQ"),
    ("ibm", "IBM"),
    ("international business machines", "IBM"),
    ("oracle", "ORCL"),
    ("salesforce", "CRM"),
    ("palantir", "PLTR"),
    ("rocket lab", "RKLB"),
    ("intuitive surgical", "ISRG"),
    ("dexcom", "DXCM"),
    ("abbott", "ABT"),
    ("medtronic", "MDT"),
)


def _match_from_table(name: Any, table: Sequence[Tuple[str, str]]) -> Optional[str]:
    return match_company_table(name, table)


# ---------------------------------------------------------------------------
# 7. CFPB Consumer Complaints & Velocity Z-Score
# ---------------------------------------------------------------------------

def map_cfpb_company_ticker(company: Any) -> Optional[str]:
    raw = str(company or "").strip()
    if not raw:
        return None
    if raw in CFPB_COMPANY_TICKERS:
        return CFPB_COMPANY_TICKERS[raw]
    return _match_from_table(raw, _CFPB_FRAGMENTS)


def compute_complaint_velocity(counts: Sequence[float]) -> Optional[float]:
    """Compute z-score of the latest count relative to preceding baseline points.

    Requires at least 5 baseline observations and non-zero std (or positive latest
    when baseline is flat zero, capped cleanly at 6.0).
    """
    vals = [float(x) for x in counts if x is not None and math.isfinite(float(x))]
    if len(vals) < 6:
        return None
    baseline = vals[:-1]
    latest = vals[-1]
    mean = sum(baseline) / len(baseline)
    var = sum((x - mean) ** 2 for x in baseline) / max(1, len(baseline) - 1)
    std = math.sqrt(var)
    if std < 1e-6:
        if latest > mean:
            return round(min(6.0, latest - mean), 3)
        return 0.0
    return round((latest - mean) / std, 3)


def parse_cfpb_complaints(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse CFPB Search API `/api/v1/` JSON response into daily ticker complaint buckets."""
    if not isinstance(payload, Mapping):
        return []
    hits_box = payload.get("hits")
    hits = hits_box.get("hits") if isinstance(hits_box, Mapping) else payload.get("results")
    if not isinstance(hits, list):
        return []

    buckets: Dict[Tuple[date, str, str], Dict[str, Any]] = {}
    for item in hits:
        src = item.get("_source") if isinstance(item, Mapping) and isinstance(item.get("_source"), Mapping) else item
        if not isinstance(src, Mapping):
            continue
        company = str(src.get("company") or "").strip()
        day = parse_flex_date(src.get("date_received"))
        if not company or day is None:
            continue
        ticker = map_cfpb_company_ticker(company)
        if not ticker:
            continue
        product = str(src.get("product") or "General").strip()[:120]
        timely = str(src.get("timely") or "").strip().lower() in ("yes", "true", "1")
        key = (day, ticker, product)
        acc = buckets.setdefault(key, {"company": company[:160], "count": 0, "timely": 0})
        acc["count"] += 1
        if timely:
            acc["timely"] += 1

    # Group by (ticker, product) chronologically to compute velocity z-score.
    series_map: Dict[Tuple[str, str], List[Tuple[date, str, Dict[str, Any]]]] = defaultdict(list)
    for (day, ticker, product), acc in sorted(buckets.items()):
        series_map[(ticker, product)].append((day, acc["company"], acc))

    out: List[Dict[str, Any]] = []
    for (ticker, product), items in series_map.items():
        history: List[float] = []
        for day, company, acc in items:
            cnt = int(acc["count"])
            history.append(float(cnt))
            z = compute_complaint_velocity(history[-90:])
            timely_pct = round(100.0 * acc["timely"] / cnt, 1) if cnt > 0 else None
            out.append({
                "day": day,
                "ticker": ticker,
                "company_name": company,
                "product": product,
                "complaint_count": cnt,
                "timely_pct": timely_pct,
                "velocity_z": z,
            })
    return out


def cfpb_product_counts(payload: Any) -> Optional[Dict[str, int]]:
    """Complaints per product from one search answer's aggregations; None when the answer carries none."""
    node: Any = payload
    for key in ("aggregations", "product", "product", "buckets"):
        node = node.get(key) if isinstance(node, Mapping) else None
    if not isinstance(node, list):
        return None
    return {str(b["key"]).strip()[:120]: int(b["doc_count"]) for b in node if isinstance(b, Mapping) and b.get("key") and b.get("doc_count")}


def cfpb_rows_from_counts(company: str, daily: Mapping[date, Mapping[str, int]]) -> List[Dict[str, Any]]:
    """Daily rows for a company with too many complaints to read one by one. Every counted day is in the baseline, days without a complaint
    included, and the spread is never taken as smaller than the chance variation of a count."""
    ticker = map_cfpb_company_ticker(company)
    if not ticker:
        return []
    days = sorted(daily)
    out: List[Dict[str, Any]] = []
    for product in sorted({p for counts in daily.values() for p in counts}):
        series = [int(daily[d].get(product, 0)) for d in days]
        for i, day in enumerate(days):
            if not series[i]:
                continue
            base, z = series[:i], None
            if len(base) >= 5:
                mean = sum(base) / len(base)
                std = math.sqrt(sum((x - mean) ** 2 for x in base) / (len(base) - 1))
                z = round((series[i] - mean) / max(std, math.sqrt(mean), 1.0), 3)
            out.append({"day": day, "ticker": ticker, "company_name": company[:160], "product": product, "complaint_count": series[i],
                        "timely_pct": None, "velocity_z": z})
    return out


def cfpb_with_quiet_days(company: str, rows: Sequence[Mapping[str, Any]], since: date) -> List[Dict[str, Any]]:
    """parse_cfpb_complaints rows of one company's complete list since `since`, scored again with every day counted. Days without a complaint
    were left out of the baseline, so a firm with one complaint a week was compared with its complaint days alone."""
    if not rows:
        return []
    daily: Dict[date, Dict[str, int]] = {since + timedelta(days=i): {} for i in range((max(r["day"] for r in rows) - since).days + 1)}
    for r in rows:
        daily.setdefault(r["day"], {})[r["product"]] = int(r["complaint_count"])
    timely = {(r["day"], r["product"]): r["timely_pct"] for r in rows}
    return [{**r, "timely_pct": timely.get((r["day"], r["product"]))} for r in cfpb_rows_from_counts(company, daily)]


# ---------------------------------------------------------------------------
# 8. SEC DEF 14A Executive Pay & 8-K Item 5.07 Say-on-Pay
# ---------------------------------------------------------------------------

def parse_def14a_exec_pay(
    company_facts: Mapping[str, Any],
    *,
    ticker: str,
    cik: str,
) -> List[Dict[str, Any]]:
    """Extract CEO pay / Pay-versus-Performance (`ecd` XBRL taxonomy) from SEC companyfacts JSON."""
    if not isinstance(company_facts, Mapping):
        return []
    facts = company_facts.get("facts")
    if not isinstance(facts, Mapping):
        return []
    ecd = facts.get("ecd")
    if not isinstance(ecd, Mapping):
        return []

    by_year: Dict[int, Dict[str, Any]] = {}

    def _pull(
        tag: str,
        field: str,
        unit_pref: Tuple[str, ...] = ("USD", "pure"),
        *,
        overwrite: bool = True,
    ) -> None:
        node = ecd.get(tag)
        if not isinstance(node, Mapping):
            return
        units = node.get("units")
        if not isinstance(units, Mapping):
            return
        entries: List[Mapping[str, Any]] = []
        for u in unit_pref:
            if isinstance(units.get(u), list):
                entries = units[u]
                break
        if not entries and units:
            first_val = next(iter(units.values()))
            if isinstance(first_val, list):
                entries = first_val
        for e in entries:
            if not isinstance(e, Mapping):
                continue
            fy = e.get("fy")
            val = parse_float_amount(e.get("val"))
            if fy is None or val is None:
                continue
            try:
                fy_int = int(fy)
            except (TypeError, ValueError):
                continue
            filed = parse_flex_date(e.get("filed"))
            accn = str(e.get("accn") or "").strip() or None
            rec = by_year.setdefault(fy_int, {
                "ticker": ticker.upper(),
                "cik": str(cik).zfill(10),
                "fiscal_year": fy_int,
                "ceo_name": None,
                "ceo_comp_usd": None,
                "median_worker_usd": None,
                "pay_ratio": None,
                "say_on_pay_for_pct": None,
                "filed_date": filed,
                "accession": accn,
            })
            if not overwrite and rec[field] is not None:
                continue
            # Prefer latest filed value for each fiscal year.
            if filed and (rec["filed_date"] is None or filed >= rec["filed_date"]):
                rec["filed_date"] = filed
                if accn:
                    rec["accession"] = accn
                rec[field] = round(val, 2)
            elif rec[field] is None:
                rec[field] = round(val, 2)

    _pull("PeoTotalCompAmt", "ceo_comp_usd", ("USD",), overwrite=True)
    _pull("PeoActuallyPaidCompAmt", "ceo_comp_usd", ("USD",), overwrite=False)
    _pull("MedianEmployeeCompAmt", "median_worker_usd", ("USD",), overwrite=True)
    _pull("CeoPayRatio", "pay_ratio", ("pure", "USD"), overwrite=True)

    out: List[Dict[str, Any]] = []
    for fy in sorted(by_year):
        rec = by_year[fy]
        if rec["pay_ratio"] is None and rec["ceo_comp_usd"] and rec["median_worker_usd"] and rec["median_worker_usd"] > 0:
            rec["pay_ratio"] = round(rec["ceo_comp_usd"] / rec["median_worker_usd"], 1)
        if rec["ceo_comp_usd"] is not None or rec["pay_ratio"] is not None:
            out.append(rec)
    return out


_SAY_ON_PAY_RE = re.compile(
    r"(?:advisory\s+vote\s+on\s+executive\s+compensation|say[\-\s]on[\-\s]pay|named\s+executive\s+officers)",
    re.IGNORECASE,
)
_VOTE_NUM_RE = re.compile(r"(?:for|votes\s+for)[^0-9]{0,24}([0-9,]{4,})\s+[^0-9]{0,24}(?:against|votes\s+against)[^0-9]{0,24}([0-9,]{3,})", re.IGNORECASE)


def parse_say_on_pay_8k(
    text: str,
    *,
    ticker: str,
    cik: str,
    filed_date: Any,
    accession: str,
    fiscal_year: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """Extract Say-on-Pay approval % from an SEC 8-K Item 5.07 filing body."""
    if not text or not _SAY_ON_PAY_RE.search(text):
        return None
    m = _VOTE_NUM_RE.search(text)
    if not m:
        return None
    votes_for = parse_float_amount(m.group(1))
    votes_against = parse_float_amount(m.group(2))
    if not votes_for or votes_against is None or (votes_for + votes_against) <= 0:
        return None
    fdate = parse_flex_date(filed_date)
    fy = fiscal_year or (fdate.year if fdate else date.today().year)
    pct = round(100.0 * votes_for / (votes_for + votes_against), 2)
    return {
        "ticker": ticker.upper(),
        "cik": str(cik).zfill(10),
        "fiscal_year": fy,
        "ceo_name": None,
        "ceo_comp_usd": None,
        "median_worker_usd": None,
        "pay_ratio": None,
        "say_on_pay_for_pct": pct,
        "filed_date": fdate,
        "accession": accession[:40],
    }


# ---------------------------------------------------------------------------
# 9. NHTSA Vehicle Recalls & openFDA Drug / Device / Food Enforcement Recalls
# ---------------------------------------------------------------------------

def _day_first(raw: Any) -> Optional[date]:
    """NHTSA writes 09/05/2025 for 9 May, alone among these sources."""
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", str(raw or "").strip())
    return parse_flex_date(f"{m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d}" if m else raw)


def _told_to_park(row: Mapping[str, Any]) -> bool:
    """NHTSA's own fields, parkIt (do not drive) and parkOutSide (fire risk while parked)."""
    return any(str(row.get(k) or "").strip().lower() in ("true", "yes", "1") for k in ("parkIt", "parkOutSide"))


def parse_nhtsa_recalls(payload: Mapping[str, Any], *, do_not_drive: bool = False) -> List[Dict[str, Any]]:
    """Parse NHTSA `/recalls/recallsByVehicle` or `/recalls` JSON response.

    `do_not_drive` (switch RECALLS_DO_NOT_DRIVE): a warning to park the car makes a recall severe whatever its size.
    """
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in results:
        if not isinstance(row, Mapping):
            continue
        cid = str(row.get("NHTSACampaignNumber") or row.get("CampaignNumber") or "").strip()
        maker = str(row.get("Manufacturer") or row.get("Make") or "").strip()
        if not cid or not maker:
            continue
        rdate = _day_first(row.get("ReportReceivedDate")) or parse_flex_date(row.get("RecallDate"))
        units = parse_float_amount(row.get("PotentialNumberOfUnitsAffected") or row.get("UnitsAffected"))
        summary = str(row.get("Summary") or row.get("Consequence") or row.get("Component") or "").strip()
        severity = "high" if ((do_not_drive and _told_to_park(row)) or (units and units >= 100_000)) else "medium"
        out.append({
            "source": "nhtsa",
            "recall_id": f"nhtsa:{cid}"[:100],
            "ticker": _match_from_table(maker, AUTO_AND_SAFETY_TICKERS),
            "company_name": maker[:180],
            "category": "vehicle",
            "hazard_summary": summary[:360] or None,
            "affected_units": int(units) if units is not None and units >= 0 else None,
            "recall_date": rdate,
            "severity": severity,
        })
    return out


def parse_openfda_recalls(payload: Mapping[str, Any], *, category: str = "device") -> List[Dict[str, Any]]:
    """Parse openFDA `/{drug,device,food}/enforcement.json` response."""
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in results:
        if not isinstance(row, Mapping):
            continue
        rid = str(row.get("recall_number") or row.get("event_id") or "").strip()
        firm = str(row.get("recalling_firm") or "").strip()
        if not rid or not firm:
            continue
        raw_dt = str(row.get("report_date") or row.get("recall_initiation_date") or "").strip()
        rdate = (
            date(int(raw_dt[:4]), int(raw_dt[4:6]), int(raw_dt[6:8]))
            if len(raw_dt) == 8 and raw_dt.isdigit()
            else parse_flex_date(raw_dt)
        )
        cls = str(row.get("classification") or "").strip()
        severity = "high" if "Class I" in cls and "Class II" not in cls and "Class III" not in cls else (
            "medium" if "Class II" in cls else "low"
        )
        reason = str(row.get("reason_for_recall") or row.get("product_description") or "").strip()
        out.append({
            "source": f"openfda_{category}",
            "recall_id": f"fda:{category}:{rid}"[:100],
            "ticker": _match_from_table(firm, AUTO_AND_SAFETY_TICKERS),
            "company_name": firm[:180],
            "category": category[:32],
            "hazard_summary": reason[:360] or None,
            "affected_units": None,
            "recall_date": rdate,
            "severity": severity,
        })
    return out


# ---------------------------------------------------------------------------
# 10. DOL H-1B LCA Hiring Disclosures & State WARN Act Layoff Notices
# ---------------------------------------------------------------------------

def parse_h1b_lca_csv(csv_text: str) -> List[Dict[str, Any]]:
    """Aggregate DOL OFLC H-1B LCA disclosure CSV rows by (employer, state, month)."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    groups: Dict[Tuple[str, str, date], Dict[str, Any]] = {}
    for row in reader:
        norm = {str(k or "").strip().upper(): (v or "").strip() for k, v in row.items()}
        status = norm.get("CASE_STATUS", "CERTIFIED").upper()
        if status and "CERTIFIED" not in status:
            continue
        employer = norm.get("EMPLOYER_NAME") or norm.get("EMPLOYER")
        state = (norm.get("WORKSITE_STATE") or norm.get("EMPLOYER_STATE") or "").upper()[:8]
        dt = parse_flex_date(norm.get("DECISION_DATE") or norm.get("RECEIVED_DATE"))
        if not employer or not dt:
            continue
        month_day = dt.replace(day=1)
        workers = int(parse_float_amount(norm.get("TOTAL_WORKER_POSITIONS") or 1) or 1)
        wage = parse_float_amount(norm.get("WAGE_RATE_OF_PAY_FROM") or norm.get("PREVAILING_WAGE"))
        unit = (norm.get("WAGE_UNIT_OF_PAY") or "Year").lower()
        if wage is not None and "hour" in unit:
            wage *= 2080.0
        elif wage is not None and "month" in unit:
            wage *= 12.0
        key = (employer[:160], state or "US", month_day)
        acc = groups.setdefault(key, {"headcount": 0, "wages": [], "city": norm.get("WORKSITE_CITY") or ""})
        acc["headcount"] += max(1, workers)
        if wage is not None and 20_000 <= wage <= 2_000_000:
            acc["wages"].append(wage)

    out: List[Dict[str, Any]] = []
    for (employer, state, month_day), acc in sorted(groups.items()):
        wages = sorted(acc["wages"])
        median_wage = round(wages[len(wages) // 2], 2) if wages else None
        ticker = _match_from_table(employer, TECH_INNOVATION_TICKERS)
        out.append({
            "source": "dol_h1b_lca",
            "record_id": f"h1b:{employer.lower()[:60]}:{state}:{month_day.isoformat()}"[:140],
            "ticker": ticker,
            "company_name": employer,
            "state": state,
            "city": acc["city"][:80] or None,
            "headcount": acc["headcount"],
            "wage_median_usd": median_wage,
            "effective_date": month_day,
            "kind": "hiring_h1b",
        })
    return out


def parse_warn_notices_csv(csv_text: str, *, state: str) -> List[Dict[str, Any]]:
    """Parse state WARN Act mass-layoff CSV notice tables."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Dict[str, Any]] = []
    seen = set()
    for row in reader:
        norm = {str(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        company = (
            norm.get("company")
            or norm.get("employer")
            or norm.get("company name")
            or norm.get("business name")
            or ""
        )
        if not company:
            continue
        hc = parse_float_amount(
            norm.get("no. of employees")
            or norm.get("employees")
            or norm.get("number affected")
            or norm.get("workers")
            or norm.get("headcount")
        )
        eff = parse_flex_date(
            norm.get("effective date")
            or norm.get("layoff date")
            or norm.get("notice date")
            or norm.get("received date")
        )
        city = norm.get("city") or norm.get("county") or norm.get("location") or ""
        st = (norm.get("state") or state or "US").upper()[:8]
        if eff:
            rec_id = f"warn:{st.lower()}:{company.lower()[:50]}:{eff.isoformat()}"[:140]
        else:
            digest = hashlib.sha1(f"{st}|{company.lower()}|{city.lower()}|{hc}".encode("utf-8"), usedforsecurity=False).hexdigest()[:12]
            rec_id = f"warn:{st.lower()}:{company.lower()[:40]}:{digest}"[:140]
        if rec_id in seen:
            continue
        seen.add(rec_id)
        out.append({
            "source": f"warn_{st.lower()}",
            "record_id": rec_id,
            "ticker": _match_from_table(company, TECH_INNOVATION_TICKERS),
            "company_name": company[:180],
            "state": st,
            "city": city[:80] or None,
            "headcount": int(hc) if hc is not None and hc >= 0 else None,
            "wage_median_usd": None,
            "effective_date": eff,
            "kind": "layoff_warn",
        })
    return out


# ---------------------------------------------------------------------------
# 11. FCC Equipment Authorizations (FCC ID) & USPTO PatentsView Grants
# ---------------------------------------------------------------------------

def parse_fcc_filings(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse FCC OET Equipment Authorization JSON search results."""
    rows = (
        payload.get("results")
        or payload.get("grants")
        or payload.get("items")
        if isinstance(payload, Mapping)
        else None
    )
    if not isinstance(rows, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        fcc_id = str(row.get("fcc_id") or row.get("fccId") or row.get("grantee_code") or "").strip()
        applicant = str(row.get("applicant") or row.get("grantee_name") or row.get("company") or "").strip()
        if not fcc_id or not applicant:
            continue
        title = str(row.get("equipment_description") or row.get("product_description") or row.get("title") or "RF Device").strip()
        fdate = parse_flex_date(row.get("grant_date") or row.get("date") or row.get("filed_date"))
        out.append({
            "source": "fcc_id",
            "filing_id": f"fcc:{fcc_id}"[:100],
            "ticker": _match_from_table(applicant, TECH_INNOVATION_TICKERS),
            "assignee": applicant[:180],
            "title": title[:300],
            "category": str(row.get("equipment_class") or "hardware_rf")[:64],
            "filed_date": fdate,
        })
    return out


def parse_patentsview_grants(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse USPTO PatentsView v1 `/patent/` JSON response."""
    patents = payload.get("patents") if isinstance(payload, Mapping) else None
    if not isinstance(patents, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in patents:
        if not isinstance(row, Mapping):
            continue
        pid = str(row.get("patent_id") or row.get("patent_number") or "").strip()
        title = str(row.get("patent_title") or "").strip()
        if not pid or not title:
            continue
        assignees = row.get("assignees") or []
        org = ""
        if isinstance(assignees, list) and assignees and isinstance(assignees[0], Mapping):
            org = str(assignees[0].get("assignee_organization") or assignees[0].get("assignee_last_name") or "").strip()
        if not org:
            org = str(row.get("assignee") or "Unknown Assignee").strip()
        cpc_list = row.get("cpc_current") or []
        cpc = ""
        if isinstance(cpc_list, list) and cpc_list and isinstance(cpc_list[0], Mapping):
            cpc = str(cpc_list[0].get("cpc_group_id") or cpc_list[0].get("cpc_section_id") or "").strip()
        fdate = parse_flex_date(row.get("patent_date"))
        out.append({
            "source": "uspto_patentsview",
            "filing_id": f"uspto:{pid}"[:100],
            "ticker": _match_from_table(org, TECH_INNOVATION_TICKERS),
            "assignee": org[:180],
            "title": title[:300],
            "category": (cpc or "patent")[:64],
            "filed_date": fdate,
        })
    return out

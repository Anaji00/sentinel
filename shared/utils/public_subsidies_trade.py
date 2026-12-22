"""
shared/utils/public_subsidies_trade.py

Pure, stdlib-only parsers for Wave 6 federal subsidies, healthcare money flows,
export-control sanctions, Congressional bills, and unionization drives:
 12. USAspending Federal Grants & Direct Loans (CHIPS Act, IRA, DOE Loan Programs)
 13. CMS Open Payments ("Dollars for Docs") & Medicare Part D Drug Spend
 14. Trade.gov Consolidated Screening List (BIS/OFAC/UFLPA), Congress.gov Bills, & NLRB Union Drives

No network, database, or filesystem I/O here.
"""
from __future__ import annotations

import csv
import hashlib
import io
import re
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.public_accountability import match_company_ticker, parse_flex_date, parse_float_amount
from shared.utils.public_cyber_health_infra import BIOTECH_SPONSOR_TICKERS

SUBSIDY_RECIPIENT_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("intel", "INTC"),
    ("taiwan semiconductor", "TSM"),
    ("tsmc", "TSM"),
    ("micron", "MU"),
    ("texas instruments", "TXN"),
    ("globalfoundries", "GFS"),
    ("samsung", "SSNLF"),
    ("wolfspeed", "WOLF"),
    ("amkor", "AMKR"),
    ("microchip technology", "MCHP"),
    ("first solar", "FSLR"),
    ("rivian", "RIVN"),
    ("plug power", "PLUG"),
    ("ford motor", "F"),
    ("blueoval", "F"),
    ("general motors", "GM"),
    ("boeing", "BA"),
    ("lockheed martin", "LMT"),
    ("raytheon", "RTX"),
    ("ge vernova", "GEV"),
    ("nextera", "NEE"),
    ("albemarle", "ALB"),
    ("lithium americas", "LAC"),
    ("mp materials", "MP"),
    ("corning", "GLW"),
)

LABOR_EMPLOYER_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("starbucks", "SBUX"),
    ("amazon", "AMZN"),
    ("whole foods", "AMZN"),
    ("walmart", "WMT"),
    ("target", "TGT"),
    ("apple", "AAPL"),
    ("tesla", "TSLA"),
    ("ups", "UPS"),
    ("united parcel", "UPS"),
    ("fedex", "FDX"),
    ("boeing", "BA"),
    ("delta air", "DAL"),
    ("united airlines", "UAL"),
    ("american airlines", "AAL"),
    ("southwest airlines", "LUV"),
    ("home depot", "HD"),
    ("lowe's", "LOW"),
    ("costco", "COST"),
    ("kroger", "KR"),
    ("chipotle", "CMG"),
    ("mcdonald", "MCD"),
    ("alphabet", "GOOGL"),
    ("microsoft", "MSFT"),
    ("activision", "MSFT"),
    ("wells fargo", "WFC"),
    ("verizon", "VZ"),
    ("at&t", "T"),
)

MEDTECH_PHARMA_TICKERS: Tuple[Tuple[str, str], ...] = BIOTECH_SPONSOR_TICKERS + (
    ("medtronic", "MDT"),
    ("abbott", "ABT"),
    ("boston scientific", "BSX"),
    ("stryker", "SYK"),
    ("intuitive surgical", "ISRG"),
    ("zimmer biomet", "ZBH"),
    ("edwards lifesciences", "EW"),
    ("becton", "BDX"),
    ("dexcom", "DXCM"),
    ("baxter", "BAX"),
)


def _match(text: Any, table: Sequence[Tuple[str, str]]) -> Optional[str]:
    low = re.sub(r"\s+", " ", str(text or "").strip().lower())
    if not low:
        return None
    for frag, ticker in table:
        if frag in low:
            return ticker
    return match_company_ticker(low)


# ---------------------------------------------------------------------------
# 12. USAspending Federal Grants & Direct Loans (CHIPS / IRA / DOE)
# ---------------------------------------------------------------------------

def parse_usaspending_grants(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse USAspending `/api/v2/search/spending_by_award/` results for grants & loans."""
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in results:
        if not isinstance(row, Mapping):
            continue
        aid = str(row.get("Award ID") or row.get("generated_internal_id") or "").strip()
        recip = str(row.get("Recipient Name") or "").strip()
        if not aid or not recip:
            continue
        amt = parse_float_amount(row.get("Award Amount") or row.get("Loan Value"))
        sdate = parse_flex_date(row.get("Start Date") or row.get("Last Modified Date"))
        atype = str(row.get("Award Type") or "Grant").strip()
        agency = str(row.get("Awarding Agency") or "Federal Agency").strip()
        desc = str(row.get("Description") or "").strip()
        out.append({
            "award_id": f"usa:{aid}"[:120],
            "recipient": recip[:180],
            "ticker": _match(recip, SUBSIDY_RECIPIENT_TICKERS),
            "agency": agency[:160],
            "award_kind": "loan" if "loan" in atype.lower() else "grant",
            "amount_usd": round(amt, 2) if amt is not None else None,
            "start_date": sdate,
            "description": desc[:320] or None,
        })
    return out


# ---------------------------------------------------------------------------
# 13. CMS Open Payments ("Dollars for Docs") & Medicare Drug Spend
# ---------------------------------------------------------------------------

def parse_cms_open_payments(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse CMS Open Payments datastore JSON rows into physician-payment records."""
    rows = payload.get("results") if isinstance(payload, Mapping) else (payload if isinstance(payload, list) else None)
    if not isinstance(rows, list):
        return []
    out: List[Dict[str, Any]] = []
    seen = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        maker = str(
            row.get("applicable_manufacturer_or_applicable_gpo_making_payment_name")
            or row.get("manufacturer")
            or ""
        ).strip()
        amt = parse_float_amount(row.get("total_amount_of_payment_usdollars") or row.get("amount"))
        if not maker or amt is None:
            continue
        pdate = parse_flex_date(row.get("date_of_payment"))
        yr = row.get("program_year")
        try:
            year_int = int(yr) if yr else (pdate.year if pdate else date.today().year)
        except ValueError:
            year_int = date.today().year
        product = str(
            row.get("name_of_drug_or_biological_or_device_or_medical_supply_1")
            or row.get("nature_of_payment_or_transfer_of_value")
            or ""
        ).strip()
        raw_rid = str(row.get("record_id") or "").strip()
        if raw_rid:
            rec_id = f"cmsop:{raw_rid}"[:120]
        else:
            digest = hashlib.sha1(f"{maker.lower()}|{product.lower()}|{pdate}|{amt:.2f}".encode("utf-8")).hexdigest()[:14]
            rec_id = f"cmsop:{maker.lower()[:28]}:{digest}"[:120]
        if rec_id in seen:
            continue
        seen.add(rec_id)
        out.append({
            "record_id": rec_id,
            "source": "cms_open_payments",
            "ticker": _match(maker, MEDTECH_PHARMA_TICKERS),
            "manufacturer": maker[:180],
            "drug_or_product": product[:180] or None,
            "program_year": year_int,
            "amount_usd": round(amt, 2),
            "beneficiaries": None,
            "summary": str(row.get("nature_of_payment_or_transfer_of_value") or "Physician payment")[:300],
        })
    return out


def parse_cms_medicare_drugs(payload: Any) -> List[Dict[str, Any]]:
    """Parse CMS Medicare Part D Spending by Drug JSON array with stable natural keys."""
    rows = payload if isinstance(payload, list) else (payload.get("data") if isinstance(payload, Mapping) else None)
    if not isinstance(rows, list):
        return []
    best: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        brand = str(row.get("Brnd_Name") or row.get("brand_name") or "").strip()
        maker = str(row.get("Mftr_Name") or row.get("manufacturer") or "").strip()
        if not brand or maker.lower() == "overall":
            continue
        # Pick newest year spending column present (e.g., Tot_Spndng_2023, Tot_Spndng_2022).
        spend_cols = sorted(
            (k for k in row.keys() if re.fullmatch(r"Tot_Spndng_\d{4}", str(k))),
            reverse=True,
        )
        amt: Optional[float] = None
        year_int = date.today().year - 1
        if spend_cols:
            year_int = int(spend_cols[0].split("_")[-1])
            amt = parse_float_amount(row.get(spend_cols[0]))
        else:
            amt = parse_float_amount(row.get("total_spending"))
        if amt is None or amt <= 0:
            continue
        benes = parse_float_amount(row.get(f"Tot_Benes_{year_int}") or row.get("beneficiaries"))
        rec_id = f"medicare:{brand.lower()[:45]}:{maker.lower()[:35]}:{year_int}"[:120]
        rec = {
            "record_id": rec_id,
            "source": "cms_medicare_partd",
            "ticker": _match(maker, MEDTECH_PHARMA_TICKERS),
            "manufacturer": (maker or brand)[:180],
            "drug_or_product": brand[:180],
            "program_year": year_int,
            "amount_usd": round(amt, 2),
            "beneficiaries": int(benes) if benes is not None and benes >= 0 else None,
            "summary": f"Medicare Part D annual spend on {brand} ({row.get('Gnrc_Name') or 'rx'})"[:300],
        }
        prev = best.get(rec_id)
        if prev is None or rec["amount_usd"] > prev["amount_usd"]:
            best[rec_id] = rec
    return list(best.values())


# ---------------------------------------------------------------------------
# 14. Trade.gov Sanctions, Congress.gov Bills, & NLRB Union Drives
# ---------------------------------------------------------------------------

def parse_trade_screening_list(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse Trade.gov Consolidated Screening List (BIS Entity List / OFAC / UFLPA)."""
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in results:
        if not isinstance(row, Mapping):
            continue
        rid = str(row.get("id") or "").strip()
        name = str(row.get("name") or "").strip()
        if not rid or not name:
            continue
        src_list = str(row.get("source") or "Consolidated Screening List").strip()
        sdate = parse_flex_date(row.get("start_date"))
        countries = row.get("country") or row.get("addresses") or []
        country = ""
        if isinstance(countries, list) and countries:
            first = countries[0]
            country = str(first.get("country") if isinstance(first, Mapping) else first)
        out.append({
            "event_id": f"csl:{rid}"[:120],
            "source": "trade_sanctions",
            "ticker": match_company_ticker(name),
            "entity_or_subject": name[:180],
            "category": src_list[:80],
            "jurisdiction": country[:48] or None,
            "event_date": sdate,
            "summary": f"{src_list}: {row.get('remarks') or name}"[:320],
            "url": str(row.get("source_list_url") or "").strip()[:400] or None,
        })
    return out


def parse_congress_bills(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse Congress.gov API v3 `/bill` JSON into legislative policy events."""
    bills = payload.get("bills") if isinstance(payload, Mapping) else None
    if not isinstance(bills, list):
        return []
    out: List[Dict[str, Any]] = []
    for b in bills:
        if not isinstance(b, Mapping):
            continue
        congress = str(b.get("congress") or "").strip()
        btype = str(b.get("type") or "").strip().upper()
        bnum = str(b.get("number") or "").strip()
        title = str(b.get("title") or "").strip()
        if not bnum or not title:
            continue
        latest = b.get("latestAction") if isinstance(b.get("latestAction"), Mapping) else {}
        adate = parse_flex_date(latest.get("actionDate") or b.get("updateDate"))
        action_txt = str(latest.get("text") or "").strip()
        out.append({
            "event_id": f"bill:{congress}:{btype}:{bnum}"[:120],
            "source": "congress_bill",
            "ticker": match_company_ticker(title),
            "entity_or_subject": f"{btype} {bnum} ({congress}th)"[:180],
            "category": str(b.get("originChamber") or "Congress")[:80],
            "jurisdiction": "US",
            "event_date": adate,
            "summary": f"{title} — {action_txt}".strip(" —")[:320],
            "url": str(b.get("url") or "").strip()[:400] or None,
        })
    return out


def parse_nlrb_cases_csv(csv_text: str) -> List[Dict[str, Any]]:
    """Parse NLRB public union-election & unfair-labor-practice (ULP) CSV rows."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Dict[str, Any]] = []
    seen = set()
    for row in reader:
        norm = {str(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        employer = norm.get("case name") or norm.get("employer") or norm.get("charged party") or ""
        if not employer:
            continue
        fdate = parse_flex_date(norm.get("date filed") or norm.get("filing date"))
        state = (norm.get("state") or "").upper()[:16] or None
        raw_case = (norm.get("case number") or norm.get("case_number") or "").strip()
        if raw_case:
            case_num = raw_case
        else:
            digest = hashlib.sha1(f"{employer.lower()}|{state}|{fdate}".encode("utf-8")).hexdigest()[:12]
            case_num = f"hash-{digest}"
        eid = f"nlrb:{case_num}"[:120]
        if eid in seen:
            continue
        seen.add(eid)
        ctype = norm.get("case type") or ("RC" if "-RC-" in case_num.upper() else "CA")
        out.append({
            "event_id": eid,
            "source": "nlrb_labor",
            "ticker": _match(employer, LABOR_EMPLOYER_TICKERS),
            "entity_or_subject": employer[:180],
            "category": ("Union Election" if "RC" in ctype.upper() else "Unfair Labor Practice")[:80],
            "jurisdiction": state,
            "event_date": fdate,
            "summary": f"NLRB {case_num}: {employer} ({norm.get('status') or 'Active'})"[:320],
            "url": f"https://www.nlrb.gov/case/{case_num}" if raw_case else None,
        })
    return out

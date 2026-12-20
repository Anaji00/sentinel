"""
shared/utils/local_stakes.py

Activist and large stakes near the reader (reports/Everyday reader features - 16 Dec.md, F4): the 13D and 13G events the platform
already stores (events, source sec_13d), placed by the issuer's business address from EDGAR's submissions file.

Pure: event rows and submissions JSON in, rows and a summary out. services/agents/everyday_job.py reads the addresses into Redis;
services/api_gateway/routes/everyday.py joins them to the stored events. Display only: nothing here feeds an alert, a score or the
trader.
"""
from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils import local_money as lm

STAKE_DAYS = 30
ISSUERS_PER_RUN = 200
ADDRESS_KEY = "sentinel:everyday:issuer:"            # + CIK (no leading zeros) -> parse_address() result, or {"unknown": true}
ADDRESS_TRIES_KEY = "sentinel:everyday:issuer_tries"  # hash CIK -> failed attempts


# The stored 13D/13G events, newest first, bounded by time and rows (a month at most; never the whole archive).
STAKES_SQL = """
    SELECT occurred_at, headline, filing_data->>'cik' AS cik, filing_data->>'ticker' AS ticker,
           filing_data->>'company_name' AS company_name, filing_data->>'form_type' AS form_type,
           filing_data->>'filing_date' AS filing_date, filing_data->>'primary_doc_url' AS primary_doc_url,
           filing_data->>'accession_number' AS accession_number
    FROM events
    WHERE type = 'filing' AND source = 'sec_13d' AND occurred_at > now() - make_interval(days => $1)
    ORDER BY occurred_at DESC LIMIT 2000
"""


def submissions_url(cik: str) -> str:
    return f"https://data.sec.gov/submissions/CIK{int(cik):010d}.json"


def cik_of(value: Any) -> Optional[str]:
    """A CIK without leading zeros, or None."""
    text = str(value or "").strip()
    if not re.fullmatch(r"\d{1,10}", text):
        return None
    return text.lstrip("0") or None


def parse_address(payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    """The business address from data.sec.gov/submissions: {name, city, state, zip, us}. `state` is a US postal code only for a US
    address; anything else (a foreign country code, or no address) has us=False and state None, so it is never placed in a state."""
    addresses = payload.get("addresses")
    business = addresses.get("business") if isinstance(addresses, Mapping) else None
    if not isinstance(business, Mapping):
        return None
    code = str(business.get("stateOrCountry") or "").strip().upper()
    state = lm.state_code(code) if not business.get("isForeignLocation") else None
    city = str(business.get("city") or "").strip()
    return {"name": str(payload.get("name") or "").strip() or None, "city": city.title() or None, "state": state,
            "zip": str(business.get("zipCode") or "").strip()[:5] or None, "us": state is not None}


_PCT = re.compile(r"reports\s+(\d{1,3}(?:\.\d+)?)%")
_PRIOR = re.compile(r"\(from\s+(\d{1,3}(?:\.\d+)?)%\)")
_HOLDER = re.compile(r"^[^:]*:\s*(.+?)\s+reports\s+(?:\d|a stake)", re.S)


def _float(text: Optional[str]) -> Optional[float]:
    try:
        return float(text) if text is not None else None
    except ValueError:
        return None


def _iso(value: Any) -> Optional[str]:
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value) if value else None


def stake_row(event: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    """One stored sec_13d event as a display row: {accession, cik, ticker, company, form, activist, amendment, holder, pct, prior_pct,
    filed, occurred_at, url}. None when it has no issuer CIK. The filing fields come flat (STAKES_SQL selects them out of filing_data)
    or nested under filing_data. The stake is read from the headline the collector wrote ("Activist 13D: Saba Capital ... reports 28.93%
    of GF (from 26.69%)"); a headline without one leaves it None rather than guessed."""
    nested = event.get("filing_data")
    fd: Mapping[str, Any] = nested if isinstance(nested, Mapping) else event
    cik = cik_of(fd.get("cik"))
    if cik is None:
        return None
    form_raw = str(fd.get("form_type") or "").upper()
    base = "13D" if "13D" in form_raw else "13G" if "13G" in form_raw else None
    if base is None:
        return None
    amendment = form_raw.endswith("/A")
    headline = str(event.get("headline") or "")
    pct, prior = _PCT.search(headline), _PRIOR.search(headline)
    holder = _HOLDER.search(headline)
    return {"accession": str(fd.get("accession_number") or "") or None, "cik": cik, "ticker": fd.get("ticker") or None,
            "company": str(fd.get("company_name") or "").strip() or None, "form": base + ("/A" if amendment else ""),
            "activist": base == "13D", "amendment": amendment, "holder": holder.group(1).strip() if holder else None,
            "pct": _float(pct.group(1)) if pct else None, "prior_pct": _float(prior.group(1)) if prior else None,
            "filed": str(fd.get("filing_date") or "")[:10] or None, "occurred_at": _iso(event.get("occurred_at")),
            "url": fd.get("primary_doc_url") or None}


def issuers_due(rows: Iterable[Mapping[str, Any]], have: Iterable[str], limit: int) -> List[str]:
    """CIKs with no stored address, most recently filed first, at most `limit`."""
    done = set(have)
    out: List[str] = []
    for r in sorted(rows, key=lambda r: str(r.get("occurred_at") or ""), reverse=True):
        cik = r.get("cik")
        if cik and cik not in done and cik not in out:
            out.append(cik)
    return out[: max(0, limit)]


def stakes_for_state(rows: Iterable[Mapping[str, Any]], addresses: Mapping[str, Optional[Mapping[str, Any]]],
                     state: str) -> Tuple[List[Dict[str, Any]], int]:
    """(rows whose issuer is headquartered in `state`, newest first, one per filing; how many rows' issuers have no address yet)."""
    out: List[Dict[str, Any]] = []
    seen = set()
    pending = 0
    for r in rows:
        addr = addresses.get(r["cik"])
        if addr is None:
            pending += 1
            continue
        key = r.get("accession") or (r["cik"], r.get("holder"), r.get("filed"))
        if addr.get("state") != state or key in seen:
            continue
        seen.add(key)
        out.append({**r, "city": addr.get("city"), "zip": addr.get("zip")})
    out.sort(key=lambda r: str(r.get("occurred_at") or ""), reverse=True)
    return out, pending


def summarise_stakes(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """{by_city: [{city, filings, activist, companies}], activist, passive, companies} for one state's rows."""
    cities: Dict[str, Dict[str, Any]] = {}
    activist = passive = 0
    companies = set()
    for r in rows:
        c = cities.setdefault(r.get("city") or "City not stated", {"city": r.get("city") or "City not stated", "filings": 0,
                                                                     "activist": 0, "_co": set()})
        c["filings"] += 1
        c["activist"] += 1 if r.get("activist") else 0
        c["_co"].add(r["cik"])
        companies.add(r["cik"])
        activist += 1 if r.get("activist") else 0
        passive += 0 if r.get("activist") else 1
    by_city = [{"city": c["city"], "filings": c["filings"], "activist": c["activist"], "companies": len(c["_co"])} for c in cities.values()]
    by_city.sort(key=lambda c: (-c["filings"], c["city"]))
    return {"by_city": by_city, "activist": activist, "passive": passive, "companies": len(companies)}

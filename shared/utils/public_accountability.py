"""
shared/utils/public_accountability.py

Pure, stdlib-only parsers and entity mappers for free public accountability
and political-money feeds:
  1. STOCK Act Congressional PTRs (House Clerk XML index + Senate eFD rows)
  2. OpenFEC Corporate PAC Contributions
  3. DOJ FARA Foreign Agents & Foreign Principals bulk CSVs
  4. Municipal Surveillance & Police Contracts (Socrata Open Checkbooks + MuckRock FOIA)
  5. EPA ECHO Environmental Violations & DOL OSHA Severe Inspections
  6. IRS Form 990 Nonprofits & Foundations (ProPublica Nonprofit Explorer)

No network, database, or filesystem I/O here; every function is deterministic
and unit-testable.
"""
from __future__ import annotations

import csv
import io
import logging
import re
import xml.etree.ElementTree as ET
import zlib
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("shared.public_accountability")

# Committee keywords -> stock tickers with direct oversight overlap.
COMMITTEE_SECTOR_TICKERS: Dict[str, Tuple[str, ...]] = {
    "armed services": ("LMT", "RTX", "NOC", "GD", "LHX", "BA", "PLTR", "KTOS", "HII", "LDOS", "AXON"),
    "intelligence": ("PLTR", "BAH", "LDOS", "SAIC", "CACI", "CRWD", "PANW", "MSFT", "AMZN", "GOOGL"),
    "energy and commerce": ("XOM", "CVX", "NEE", "CEG", "VST", "META", "GOOGL", "AMZN", "T", "VZ", "TMUS"),
    "energy and natural resources": ("XOM", "CVX", "COP", "SLB", "NEE", "CEG", "VST", "CCJ", "FCX"),
    "financial services": ("JPM", "BAC", "WFC", "C", "GS", "MS", "BLK", "COF", "V", "MA", "COIN", "PYPL"),
    "banking": ("JPM", "BAC", "WFC", "C", "GS", "MS", "BLK", "COF", "COIN", "SQ", "XYZ", "PYPL"),
    "health": ("UNH", "CVS", "CI", "ELV", "HUM", "LLY", "JNJ", "PFE", "MRK", "ABBV", "AMGN", "GILD"),
    "agriculture": ("DE", "ADM", "BG", "CTVA", "CF", "MOS", "NTR", "TSN", "CAG"),
    "transportation": ("UNP", "CSX", "NSC", "UPS", "FDX", "DAL", "UAL", "AAL", "LUV", "BA", "TSLA", "F", "GM"),
    "judiciary": ("GOOGL", "META", "AMZN", "AAPL", "MSFT", "AXON", "MSI", "GEO", "CXW"),
    "homeland security": ("PLTR", "AXON", "MSI", "LDOS", "BAH", "GEO", "CXW", "CRWD", "PANW", "NET"),
}

# Surveillance / public-safety / police-tech vendor keywords -> listed ticker (or None if private).
SURVEILLANCE_VENDOR_TICKERS: Tuple[Tuple[str, Optional[str], str], ...] = (
    ("axon enterprise", "AXON", "Axon Enterprise"),
    ("taser", "AXON", "Axon Enterprise"),
    ("axon", "AXON", "Axon Enterprise"),
    ("motorola solutions", "MSI", "Motorola Solutions"),
    ("vigilant solutions", "MSI", "Motorola Solutions (Vigilant)"),
    ("avigilon", "MSI", "Motorola Solutions (Avigilon)"),
    ("soundthinking", "SSTI", "SoundThinking (ShotSpotter)"),
    ("shotspotter", "SSTI", "SoundThinking (ShotSpotter)"),
    ("palantir", "PLTR", "Palantir Technologies"),
    ("cellebrite", "CLBT", "Cellebrite"),
    ("flock group", None, "Flock Safety"),
    ("flock safety", None, "Flock Safety"),
    ("clearview ai", None, "Clearview AI"),
    ("verkada", None, "Verkada"),
    ("skydio", None, "Skydio"),
    ("brinc drones", None, "BRINC Drones"),
    ("veritone", "VERI", "Veritone"),
    ("clear secure", "YOU", "CLEAR Secure"),
    ("geo group", "GEO", "GEO Group"),
    ("corecivic", "CXW", "CoreCivic"),
    ("l3harris", "LHX", "L3Harris Technologies"),
    ("stingray", "LHX", "L3Harris Technologies"),
    ("booz allen", "BAH", "Booz Allen Hamilton"),
    ("leidos", "LDOS", "Leidos"),
    ("saic", "SAIC", "SAIC"),
    ("caci", "CACI", "CACI International"),
    ("rekognition", "AMZN", "Amazon (Ring/Rekognition)"),
    ("ring llc", "AMZN", "Amazon (Ring)"),
)

# Corporate PAC / EPA / OSHA common parent name fragments -> ticker.
CORPORATE_NAME_TICKERS: Tuple[Tuple[str, str], ...] = (
    ("lockheed martin", "LMT"),
    ("raytheon", "RTX"),
    ("rtx corp", "RTX"),
    ("northrop grumman", "NOC"),
    ("general dynamics", "GD"),
    ("boeing", "BA"),
    ("palantir", "PLTR"),
    ("axon enterprise", "AXON"),
    ("motorola solutions", "MSI"),
    # EPA and OSHA register the refineries under the fused brand, and the phrase
    # match is whole-word on both sides, so "exxon" alone never saw EXXONMOBIL
    # BAYTOWN REFINERY: the enforcement rows came through with no ticker at all.
    ("exxonmobil", "XOM"),
    ("exxon", "XOM"),
    ("chevron", "CVX"),
    ("conocophillips", "COP"),
    ("marathon petroleum", "MPC"),
    ("valero", "VLO"),
    ("phillips 66", "PSX"),
    ("nextera", "NEE"),
    ("duke energy", "DUK"),
    ("southern company", "SO"),
    ("constellation energy", "CEG"),
    ("alphabet", "GOOGL"),
    ("google", "GOOGL"),
    ("meta platforms", "META"),
    ("amazon", "AMZN"),
    ("microsoft", "MSFT"),
    ("apple", "AAPL"),
    ("nvidia", "NVDA"),
    ("intel", "INTC"),
    ("jpmorgan", "JPM"),
    ("jpmorganchase", "JPM"),
    ("jp morgan", "JPM"),
    ("bank of america", "BAC"),
    ("wells fargo", "WFC"),
    ("citigroup", "C"),
    ("goldman sachs", "GS"),
    ("morgan stanley", "MS"),
    ("blackrock", "BLK"),
    ("coinbase", "COIN"),
    ("unitedhealth", "UNH"),
    ("unitedhealthcare", "UNH"),
    ("pfizer", "PFE"),
    ("eli lilly", "LLY"),
    ("johnson & johnson", "JNJ"),
    ("merck", "MRK"),
    ("walmart", "WMT"),
    ("home depot", "HD"),
    ("target corp", "TGT"),
    ("tesla", "TSLA"),
    ("ford motor", "F"),
    ("general motors", "GM"),
    ("union pacific", "UNP"),
    ("norfolk southern", "NSC"),
    ("csx", "CSX"),
    ("tyson foods", "TSN"),
    ("dow chemical", "DOW"),
    ("dupont", "DD"),
    ("3m ", "MMM"),
    ("honeywell", "HON"),
    ("caterpillar", "CAT"),
    ("deere & co", "DE"),
    ("john deere", "DE"),
    ("nucor", "NUE"),
    ("freeport-mcmoran", "FCX"),
    ("alcoa", "AA"),
    ("ups", "UPS"),
    ("fedex", "FDX"),
    ("delta air", "DAL"),
    ("united airlines", "UAL"),
    ("american airlines", "AAL"),
    ("comcast", "CMCSA"),
    ("verizon", "VZ"),
    ("at&t", "T"),
)

SURVEILLANCE_CONTRACT_KEYWORDS: Tuple[str, ...] = (
    "axon", "taser", "body worn", "body-worn", "bodycam", "flock", "alpr",
    "license plate reader", "shotspotter", "soundthinking", "gunshot detection",
    "cellebrite", "palantir", "clearview", "facial recognition", "surveillance",
    "stingray", "cell-site simulator", "drone", "skydio", "motorola solutions",
    "vigilant", "avigilon", "verkada", "real time crime", "predictive policing",
)

_TICKER_RE = re.compile(r"\b([A-Z]{1,5})\b")
_DATE_FMTS = (
    "%Y-%m-%d",
    "%m/%d/%Y",
    "%m/%d/%y",
    "%Y/%m/%d",
    "%d-%b-%Y",
    "%Y-%m-%dT%H:%M:%S",
)


def parse_flex_date(raw: Any) -> Optional[date]:
    """Parse common government CSV/XML/JSON date strings into a date object."""
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    if isinstance(raw, datetime):
        return raw.date()
    text = str(raw or "").strip()
    if not text:
        return None
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        try:
            return date.fromisoformat(text[:10])
        except ValueError as _exc:
            # The explicit formats below still get their turn; this only counts a
            # date that looked ISO-shaped and was not.
            swallowed("utils.public_accountability.iso_date", _exc, logger)
    for fmt in _DATE_FMTS:
        try:
            return datetime.strptime(text[:19], fmt).date()
        except ValueError:
            continue
    return None


def parse_float_amount(raw: Any) -> Optional[float]:
    """Parse dollar strings like '$1,250,000.50' or '(500)' into float."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if val == val else None
    text = str(raw).strip()
    if not text:
        return None
    neg = text.startswith("(") and text.endswith(")")
    cleaned = re.sub(r"[^0-9.\-]", "", text)
    if not cleaned or cleaned in ("-", "."):
        return None
    try:
        val = float(cleaned)
        return -abs(val) if neg else val
    except ValueError:
        return None


def _has_phrase(text: str, phrase: str) -> bool:
    p = phrase.strip()
    if not p:
        return False
    return re.search(rf"(?<!\w){re.escape(p)}(?!\w)", text, re.IGNORECASE) is not None


_SIDE_BUY_RE = re.compile(r"\b(?:purchase|buy|bought|p)\b", re.IGNORECASE)
_SIDE_SELL_RE = re.compile(r"\b(?:sale|sell|sold|dispose|disposal|s)\b", re.IGNORECASE)


def match_company_ticker(name: Any, extra_map: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """Map a company, PAC, facility, or employer name to a listed US ticker."""
    text = re.sub(r"\s+", " ", str(name or "").strip())
    if not text:
        return None
    if extra_map:
        for k, v in extra_map.items():
            if _has_phrase(text, k):
                return str(v).upper()
    for frag, ticker in CORPORATE_NAME_TICKERS:
        if _has_phrase(text, frag):
            return ticker
    return None


def match_company_table(name: Any, table: Sequence[Tuple[str, str]]) -> Optional[str]:
    """The ticker of the first `table` name found in `name` as whole words, else match_company_ticker's answer.

    Whole words only: a plain substring test gave "Upstate Medical Group" to UPS and "Pineapple Express" to Apple. A brand that registers under a
    longer single word (EXXONMOBIL, MCDONALDS) needs its own entry."""
    text = re.sub(r"\s+", " ", str(name or "").strip())
    for frag, ticker in table:
        if _has_phrase(text, frag):
            return ticker
    return match_company_ticker(text)


def resolve_surveillance_vendor(vendor_text: Any) -> Tuple[Optional[str], Optional[str]]:
    """Return (canonical_vendor_name, ticker_or_None) if text names a tracked surveillance vendor."""
    text = re.sub(r"\s+", " ", str(vendor_text or "").strip())
    if not text:
        return (None, None)
    for frag, ticker, canonical in SURVEILLANCE_VENDOR_TICKERS:
        if _has_phrase(text, frag):
            return (canonical, ticker)
    return (None, None)


def tag_committee_conflict(committees: Sequence[str], ticker: Optional[str]) -> Optional[str]:
    """Return the first committee name with direct sector oversight over `ticker`, or None."""
    sym = str(ticker or "").strip().upper()
    if not sym:
        return None
    for committee in committees or ():
        text = str(committee or "").strip()
        for key, tickers in COMMITTEE_SECTOR_TICKERS.items():
            if sym in tickers and _has_phrase(text, key):
                return text
    return None


def _normalize_side(raw: Any) -> str:
    low = str(raw or "").strip().lower()
    has_buy = bool(_SIDE_BUY_RE.search(low))
    has_sell = bool(_SIDE_SELL_RE.search(low))
    if has_buy and not has_sell:
        return "buy"
    if has_sell:
        return "sell"
    if "exchange" in low:
        return "exchange"
    return "disclosure"


def _extract_ticker(raw_ticker: Any, asset_desc: Any = "") -> Optional[str]:
    cand = str(raw_ticker or "").strip().upper().lstrip("$")
    if cand and cand not in ("--", "N/A", "NONE", "NULL") and re.fullmatch(r"[A-Z]{1,5}(?:\.[A-Z])?", cand):
        return cand
    desc = str(asset_desc or "")
    paren = re.search(r"\(([A-Z]{1,5})\)", desc)
    if paren:
        return paren.group(1)
    return match_company_ticker(desc)


# ---------------------------------------------------------------------------
# 1. STOCK Act Congressional Financial Disclosures (House XML + Senate rows)
# ---------------------------------------------------------------------------

def parse_house_fd_xml(
    xml_text: str,
    *,
    year: int,
    filing_types: Tuple[str, ...] = ("P",),
) -> List[Dict[str, Any]]:
    """Parse House Clerk `{year}FD.xml` financial disclosure index entries.

    FilingType 'P' = Periodic Transaction Report (STOCK Act trade disclosure).
    Returns normalized dicts ready for `congress_trades` (or PDF follow-up).
    """
    if not xml_text or not xml_text.strip():
        return []
    try:
        root = ET.fromstring(xml_text.lstrip("\ufeff").strip())
    except ET.ParseError:
        return []
    allowed = {t.upper() for t in filing_types}
    out: List[Dict[str, Any]] = []
    for elem in root.findall(".//Member"):
        ftype = (elem.findtext("FilingType") or "").strip().upper()
        if allowed and ftype not in allowed:
            continue
        doc_id = (elem.findtext("DocID") or "").strip()
        if not doc_id:
            continue
        first = (elem.findtext("First") or "").strip()
        last = (elem.findtext("Last") or "").strip()
        member = " ".join(p for p in (first, last) if p) or "Unknown Member"
        state_dst = (elem.findtext("StateDst") or "").strip().upper()
        state = state_dst[:2] if len(state_dst) >= 2 else None
        filed = parse_flex_date(elem.findtext("FilingDate"))
        if filed is None:
            continue
        source_url = (
            f"https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/{year}/{doc_id}.pdf"
            if ftype == "P"
            else f"https://disclosures-clerk.house.gov/public_disc/financial-pdfs/{year}/{doc_id}.pdf"
        )
        out.append({
            "doc_id": f"house:{year}:{doc_id}",
            "member": member,
            "chamber": "House",
            "party": None,
            "state": state,
            "ticker": None,
            "asset_description": f"House PTR #{doc_id}",
            "side": "disclosure",
            "amount_range": None,
            "traded_date": filed,
            "filed_date": filed,
            "committee_conflict": None,
            "source_url": source_url,
        })
    return out


# High-visibility Congressional committee assignments (lowercase last-name fragment -> committees).
# Used as a deterministic fallback when House Clerk XML does not embed committee rosters.
KNOWN_MEMBER_COMMITTEES: Dict[str, Tuple[str, ...]] = {
    "pelosi": ("Financial Services", "Intelligence"),
    "gottheimer": ("Financial Services", "Intelligence"),
    "khanna": ("Armed Services",),
    "mccaul": ("Homeland Security", "Foreign Affairs"),
    "green": ("Homeland Security", "Energy and Commerce"),
    "crenshaw": ("Energy and Commerce", "Intelligence"),
    "hern": ("Ways and Means", "Energy and Commerce"),
    "allen": ("Energy and Commerce",),
    "wittman": ("Armed Services",),
    "rogers": ("Armed Services",),
    "hill": ("Financial Services",),
    "meuser": ("Financial Services",),
    "scott": ("Banking", "Agriculture"),
    "tuberville": ("Armed Services", "Agriculture"),
    "mullin": ("Armed Services", "Health"),
    "boozman": ("Agriculture",),
    "cassidy": ("Health", "Energy and Natural Resources"),
    "capito": ("Transportation", "Environment"),
    "shelley": ("Transportation",),
    "wyden": ("Intelligence", "Energy and Natural Resources"),
    "warner": ("Intelligence", "Banking"),
    "whitehouse": ("Judiciary", "Finance"),
}


def resolve_member_committees(member: str) -> Tuple[str, ...]:
    low = str(member or "").strip().lower()
    if not low:
        return ()
    for frag, comms in KNOWN_MEMBER_COMMITTEES.items():
        if re.search(rf"\b{re.escape(frag)}\b", low):
            return comms
    return ()


_PTR_LINE_RE = re.compile(
    r"(?P<asset>[^\n$]{3,120}?)\s*\((?P<ticker>(?-i:[A-Z]{1,5}(?:\.[A-Z])?))\)"
    r"(?:[^\n$]{0,80}?|\s+)"
    r"\b(?P<side>P|S|Purchase|Sale(?:\s*\(partial\))?|Buy|Sell)\b"
    r"[\s\S]{0,60}?(?P<tdate>\d{1,2}/\d{1,2}/\d{4})"
    r"(?:[\s\S]{0,40}?\d{1,2}/\d{1,2}/\d{4})?"
    r"[\s\S]{0,50}?(?P<amt>\$[0-9,]+\s*-\s*\$[0-9,]+)",
    re.IGNORECASE,
)


def _scan_pdf_literal_strings(text: str) -> List[str]:
    """Extract PDF literal strings `(...)`, preserving line breaks on PDF text-move operators (`Td`/`TD`/`T*`/`ET`)."""
    out: List[str] = []
    n = len(text)
    i = 0
    while i < n:
        if text[i] != "(":
            # Detect PDF row-advance operators between literal strings.
            if text[i:i + 2] in ("T*", "ET") and (i == 0 or not text[i - 1].isalpha()):
                if out and out[-1] != "\n":
                    out.append("\n")
                i += 2
                continue
            i += 1
            continue
        depth = 1
        i += 1
        buf: List[str] = []
        while i < n and depth > 0:
            ch = text[i]
            if ch == "\\" and i + 1 < n:
                nxt = text[i + 1]
                if nxt in ("(", ")", "\\"):
                    buf.append(nxt)
                elif nxt == "n":
                    buf.append("\n")
                elif nxt == "t":
                    buf.append(" ")
                i += 2
                continue
            if ch == "(":
                depth += 1
                buf.append(ch)
            elif ch == ")":
                depth -= 1
                if depth > 0:
                    buf.append(ch)
            else:
                buf.append(ch)
            i += 1
        token = "".join(buf).strip()
        if token:
            out.append(token)
    return out


def extract_pdf_text_stdlib(pdf_bytes: bytes) -> str:
    """Best-effort PDF text extraction (uses `pypdf` if installed, else stdlib FlateDecode stream scan)."""
    if not pdf_bytes:
        return ""
    try:
        import pypdf  # type: ignore
    except ImportError:
        pypdf = None
    if pypdf is not None:
        try:
            reader = pypdf.PdfReader(io.BytesIO(pdf_bytes))
            return "\n".join((p.extract_text() or "") for p in reader.pages)
        except Exception as exc:
            swallowed("utils.public_accountability.pypdf_parse", exc, logger)
    # Pure stdlib fallback: decompress FlateDecode PDF streams and join inline table cells with spaces.
    chunks: List[str] = []
    for m in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", pdf_bytes, re.DOTALL):
        raw = m.group(1)
        try:
            data = zlib.decompress(raw)
        except zlib.error:
            data = raw
        text = data.decode("latin-1", errors="ignore")
        pieces = _scan_pdf_literal_strings(text)
        if pieces:
            lines: List[str] = []
            cur: List[str] = []
            for p in pieces:
                if p == "\n":
                    if cur:
                        lines.append(" ".join(cur))
                        cur = []
                else:
                    cur.append(p)
            if cur:
                lines.append(" ".join(cur))
            chunks.append("\n".join(lines))
    return "\n".join(chunks)


def parse_house_ptr_pdf_text(
    text: str,
    *,
    doc_id: str,
    member: str,
    state: Optional[str],
    filed_date: date,
    source_url: Optional[str] = None,
    committees: Sequence[str] = (),
) -> List[Dict[str, Any]]:
    """Extract individual `(ticker, side, traded_date, amount_range)` trades from a House PTR PDF text dump."""
    if not text or not text.strip():
        return []
    resolved_committees = list(committees) if committees else list(resolve_member_committees(member))
    out: List[Dict[str, Any]] = []
    for idx, m in enumerate(_PTR_LINE_RE.finditer(text)):
        ticker = m.group("ticker").upper()
        side = _normalize_side(m.group("side"))
        tdate = parse_flex_date(m.group("tdate")) or filed_date
        amt = re.sub(r"\s+", " ", m.group("amt")).strip()
        asset = re.sub(r"\s+", " ", m.group("asset")).strip(" -|•")
        conflict = tag_committee_conflict(resolved_committees, ticker)
        out.append({
            "doc_id": f"{doc_id}:tx{idx + 1}"[:160],
            "member": member[:120],
            "chamber": "House",
            "party": None,
            "state": state[:2].upper() if state else None,
            "ticker": ticker,
            "asset_description": f"{asset} ({ticker})"[:240],
            "side": side,
            "amount_range": amt[:80],
            "traded_date": tdate,
            "filed_date": filed_date,
            "committee_conflict": conflict[:120] if conflict else None,
            "source_url": source_url[:400] if source_url else None,
        })
    return out


def parse_senate_ptr_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    member_committees: Optional[Mapping[str, Sequence[str]]] = None,
) -> List[Dict[str, Any]]:
    """Normalize structured STOCK Act trade rows (Senate eFD / House PTR parsed JSON)."""
    out: List[Dict[str, Any]] = []
    for idx, row in enumerate(rows or ()):
        if not isinstance(row, Mapping):
            continue
        member = str(
            row.get("member")
            or row.get("representative")
            or row.get("senator")
            or row.get("politician")
            or ""
        ).strip()
        if not member:
            continue
        asset = str(row.get("asset_description") or row.get("asset") or "").strip()
        ticker = _extract_ticker(row.get("ticker") or row.get("symbol"), asset)
        traded = parse_flex_date(row.get("transaction_date") or row.get("traded_date") or row.get("tx_date"))
        filed = parse_flex_date(row.get("disclosure_date") or row.get("filed_date") or row.get("report_date")) or traded
        if filed is None:
            continue
        traded = traded or filed
        side = _normalize_side(row.get("type") or row.get("side") or row.get("transaction_type"))
        chamber_raw = str(row.get("chamber") or ("Senate" if row.get("senator") else "House")).strip()
        chamber = "Senate" if "sen" in chamber_raw.lower() else "House"
        party_raw = str(row.get("party") or "").strip().upper()
        party = party_raw[:1] if party_raw[:1] in ("D", "R", "I") else None
        state_raw = str(row.get("state") or row.get("district") or "").strip().upper()
        state = state_raw[:2] if len(state_raw) >= 2 and state_raw[:2].isalpha() else None
        amount_range = str(row.get("amount") or row.get("amount_range") or "").strip() or None
        source_url = str(row.get("ptr_link") or row.get("source_url") or row.get("link") or "").strip() or None
        committees = (member_committees or {}).get(member) or row.get("committees") or ()
        conflict = tag_committee_conflict(list(committees), ticker)
        doc_key = str(row.get("doc_id") or "").strip()
        if not doc_key:
            doc_key = f"{chamber.lower()}:{member.lower()}:{ticker or 'UNK'}:{traded.isoformat()}:{side}:{idx}"
        out.append({
            "doc_id": doc_key[:160],
            "member": member[:120],
            "chamber": chamber,
            "party": party,
            "state": state,
            "ticker": ticker,
            "asset_description": asset[:240] or None,
            "side": side,
            "amount_range": amount_range[:80] if amount_range else None,
            "traded_date": traded,
            "filed_date": filed,
            "committee_conflict": conflict[:120] if conflict else None,
            "source_url": source_url[:400] if source_url else None,
        })
    return out


# ---------------------------------------------------------------------------
# 2. OpenFEC Campaign Finance & Corporate PAC Contributions
# ---------------------------------------------------------------------------

def parse_fec_contributions(
    payload: Mapping[str, Any],
    *,
    ticker: Optional[str] = None,
    committee_ticker_map: Optional[Mapping[str, str]] = None,
) -> List[Dict[str, Any]]:
    """Parse OpenFEC `/schedules/schedule_b/` (committee disbursements to candidates)."""
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in results:
        if not isinstance(row, Mapping):
            continue
        comm = row.get("committee") if isinstance(row.get("committee"), Mapping) else {}
        committee_id = str(row.get("committee_id") or comm.get("committee_id") or "").strip()
        committee_name = str(comm.get("name") or row.get("committee_name") or "").strip()
        recipient_name = str(row.get("recipient_name") or row.get("candidate_name") or "").strip()
        amount = parse_float_amount(row.get("disbursement_amount") or row.get("contribution_receipt_amount"))
        cdate = parse_flex_date(row.get("disbursement_date") or row.get("contribution_receipt_date"))
        if not committee_id or not recipient_name or amount is None or cdate is None:
            continue
        resolved_ticker = (
            (ticker.upper() if ticker else None)
            or (committee_ticker_map or {}).get(committee_id)
            or match_company_ticker(committee_name)
        )
        sub_id = str(row.get("sub_id") or f"{committee_id}:{recipient_name[:40]}:{cdate.isoformat()}:{amount:.2f}")
        cycle = row.get("two_year_transaction_period")
        try:
            cycle_int = int(cycle) if cycle is not None else (cdate.year + (cdate.year % 2))
        except (TypeError, ValueError):
            cycle_int = cdate.year + (cdate.year % 2)
        out.append({
            "sub_id": sub_id[:120],
            "committee_id": committee_id[:24],
            "committee_name": (committee_name or committee_id)[:180],
            "ticker": resolved_ticker,
            "recipient_name": recipient_name[:180],
            "recipient_party": str(row.get("candidate_party") or "").strip()[:16] or None,
            "recipient_office": str(row.get("candidate_office") or row.get("recipient_state") or "").strip()[:32] or None,
            "amount_usd": round(amount, 2),
            "contribution_date": cdate,
            "cycle": cycle_int,
        })
    return out


# ---------------------------------------------------------------------------
# 3. DOJ FARA (Foreign Agents Registration Act) bulk CSVs
# ---------------------------------------------------------------------------

def parse_fara_principals(csv_text: str) -> List[Dict[str, Any]]:
    """Parse DOJ FARA `FARA_All_ForeignPrincipals.csv` bulk export."""
    if not csv_text or not csv_text.strip():
        return []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    out: List[Dict[str, Any]] = []
    for row in reader:
        norm = {str(k or "").strip().lower(): (v or "").strip() for k, v in row.items()}
        reg_num = norm.get("registration number") or norm.get("reg_num") or norm.get("registration_number")
        registrant = norm.get("registrant name") or norm.get("registrant_name") or norm.get("registrant")
        principal = norm.get("foreign principal") or norm.get("foreign_principal")
        country = norm.get("country/location represented") or norm.get("country") or norm.get("location")
        if not reg_num or not principal:
            continue
        reg_date = parse_flex_date(norm.get("foreign principal registration date") or norm.get("registration date"))
        term_date = parse_flex_date(norm.get("foreign principal termination date") or norm.get("termination date"))
        address = norm.get("address 1") or norm.get("state") or ""
        out.append({
            "reg_num": reg_num[:32],
            "registrant_name": (registrant or f"Registrant #{reg_num}")[:200],
            "foreign_principal": principal[:200],
            "country": (country or "Unknown")[:80],
            "reg_date": reg_date,
            "terminated_date": term_date,
            "activity_summary": address[:240] or None,
        })
    return out


# ---------------------------------------------------------------------------
# 4. Municipal Surveillance Contracts (Socrata Checkbooks + MuckRock FOIA)
# ---------------------------------------------------------------------------

def parse_socrata_contracts(
    rows: Sequence[Mapping[str, Any]],
    *,
    city: str,
    state: str,
    surveillance_only: bool = True,
) -> List[Dict[str, Any]]:
    """Parse Socrata Open Checkbook / city procurement JSON rows for surveillance/police-tech spend."""
    out: List[Dict[str, Any]] = []
    for idx, row in enumerate(rows or ()):
        if not isinstance(row, Mapping):
            continue
        vendor_raw = str(
            row.get("vendor_name")
            or row.get("vendor")
            or row.get("payee_name")
            or row.get("supplier")
            or row.get("prime_contractor")
            or ""
        ).strip()
        desc = str(
            row.get("purpose")
            or row.get("description")
            or row.get("contract_description")
            or row.get("commodity")
            or row.get("short_title")
            or ""
        ).strip()
        agency = str(
            row.get("agency")
            or row.get("department")
            or row.get("department_name")
            or row.get("agency_name")
            or f"{city} Municipal"
        ).strip()
        haystack = f"{vendor_raw} {desc} {agency}".lower()
        canonical_vendor, ticker = resolve_surveillance_vendor(f"{vendor_raw} {desc}")
        is_surv = canonical_vendor is not None or any(kw in haystack for kw in SURVEILLANCE_CONTRACT_KEYWORDS)
        if surveillance_only and not is_surv:
            continue
        amount = parse_float_amount(
            row.get("amount")
            or row.get("contract_amount")
            or row.get("current_contract_amount")
            or row.get("award_amount")
            or row.get("total_payments")
        )
        award_date = parse_flex_date(
            row.get("award_date")
            or row.get("start_date")
            or row.get("check_date")
            or row.get("issue_date")
            or row.get("approval_date")
        )
        raw_id = str(
            row.get("contract_id")
            or row.get("document_id")
            or row.get("po_number")
            or row.get(":id")
            or f"{city.lower()}:{idx}:{vendor_raw[:24]}"
        ).strip()
        out.append({
            "source": "socrata",
            "record_id": f"{city.lower()}:{raw_id}"[:140],
            "city": city[:80],
            "state": state[:16].upper(),
            "agency": agency[:160],
            "vendor": (canonical_vendor or vendor_raw or "Unknown")[:160],
            "ticker": ticker,
            "amount_usd": round(amount, 2) if amount is not None else None,
            "award_date": award_date,
            "description": desc[:320] or None,
            "url": str(row.get("url") or row.get("link") or "").strip()[:400] or None,
        })
    return out


def parse_muckrock_foia(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse MuckRock `/api_v1/foia/` JSON responses for police/surveillance FOIA releases."""
    results = payload.get("results") if isinstance(payload, Mapping) else None
    if not isinstance(results, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in results:
        if not isinstance(row, Mapping):
            continue
        foia_id = row.get("id")
        title = str(row.get("title") or "").strip()
        if not foia_id or not title:
            continue
        agency_raw = row.get("agency")
        agency = str(agency_raw.get("name") if isinstance(agency_raw, Mapping) else agency_raw or "Public Agency").strip()
        vendor, ticker = resolve_surveillance_vendor(f"{title} {row.get('communications_summary') or ''}")
        dt = parse_flex_date(row.get("datetime_done") or row.get("datetime_submitted") or row.get("date_updated"))
        rel_url = str(row.get("absolute_url") or "").strip()
        full_url = f"https://www.muckrock.com{rel_url}" if rel_url.startswith("/") else (rel_url or None)
        out.append({
            "source": "muckrock",
            "record_id": f"muckrock:{foia_id}",
            "city": str(row.get("jurisdiction_name") or "").strip()[:80] or None,
            "state": str(row.get("state") or "").strip()[:16].upper() or None,
            "agency": agency[:160],
            "vendor": (vendor or "FOIA Surveillance Record")[:160],
            "ticker": ticker,
            "amount_usd": None,
            "award_date": dt,
            "description": title[:320],
            "url": full_url[:400] if full_url else None,
        })
    return out


# ---------------------------------------------------------------------------
# 5. EPA ECHO Environmental Violations & DOL OSHA Severe Inspections
# ---------------------------------------------------------------------------

def parse_epa_echo(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Parse EPA ECHO Facility/Enforcement JSON payloads (`Results.Facilities` or `Facilities`)."""
    if not isinstance(payload, Mapping):
        return []
    res = payload.get("Results") if isinstance(payload.get("Results"), Mapping) else payload
    facilities = res.get("Facilities") or res.get("ClusterOutput") or []
    if not isinstance(facilities, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in facilities:
        if not isinstance(row, Mapping):
            continue
        case_id = str(row.get("RegistryID") or row.get("SourceID") or row.get("CaseNumber") or "").strip()
        fac_name = str(row.get("FacName") or row.get("FacilityName") or "").strip()
        if not case_id or not fac_name:
            continue
        penalty = parse_float_amount(row.get("FacTotalPenalties") or row.get("FedPenalty") or row.get("Penalty"))
        lat = parse_float_amount(row.get("FacLat") or row.get("Latitude83"))
        lon = parse_float_amount(row.get("FacLong") or row.get("Longitude83"))
        vdate = parse_flex_date(row.get("FacDateLastFormalAction") or row.get("FacDateLastInspection"))
        state = str(row.get("FacState") or "").strip().upper()[:8] or None
        snc = str(row.get("FacSNCFlg") or "").strip().upper()
        qtrs = str(row.get("FacQtrsWithNC") or "").strip()
        summary = f"EPA ECHO: SNC={snc or 'N'}, Qtrs in non-compliance={qtrs or '0'}"
        out.append({
            "source": "epa_echo",
            "case_id": f"epa:{case_id}"[:120],
            "ticker": match_company_ticker(fac_name),
            "company_name": fac_name[:180],
            "facility_name": fac_name[:180],
            "state": state,
            "lat": lat,
            "lon": lon,
            "penalty_usd": round(penalty, 2) if penalty is not None else None,
            "violation_date": vdate,
            "summary": summary[:300],
        })
    return out


def parse_osha_inspections(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Parse DOL OSHA enforcement inspection / severe injury JSON or CSV dict rows."""
    out: List[Dict[str, Any]] = []
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        activity = str(row.get("activity_nr") or row.get("id") or row.get("inspection_id") or "").strip()
        estab = str(row.get("estab_name") or row.get("employer") or row.get("company") or "").strip()
        if not activity or not estab:
            continue
        penalty = parse_float_amount(row.get("total_current_penalty") or row.get("initial_penalty") or row.get("penalty"))
        vdate = parse_flex_date(row.get("open_date") or row.get("event_date") or row.get("case_mod_date"))
        state = str(row.get("site_state") or row.get("state") or "").strip().upper()[:8] or None
        insp_type = str(row.get("insp_type") or row.get("nature_title") or "Inspection").strip()
        summary = f"OSHA {insp_type}: {row.get('final_narrative') or row.get('sic_code') or estab}".strip()
        out.append({
            "source": "osha",
            "case_id": f"osha:{activity}"[:120],
            "ticker": match_company_ticker(estab),
            "company_name": estab[:180],
            "facility_name": str(row.get("site_city") or estab)[:180],
            "state": state,
            "lat": parse_float_amount(row.get("latitude")),
            "lon": parse_float_amount(row.get("longitude")),
            "penalty_usd": round(penalty, 2) if penalty is not None else None,
            "violation_date": vdate,
            "summary": summary[:300],
        })
    return out


# ---------------------------------------------------------------------------
# 6. IRS Form 990 Nonprofits & Foundations (ProPublica Nonprofit Explorer)
# ---------------------------------------------------------------------------

def parse_irs_990_orgs(
    payload: Mapping[str, Any],
    *,
    linked_ticker: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Parse ProPublica Nonprofit Explorer `/search.json` or `/organizations/{ein}.json`."""
    if not isinstance(payload, Mapping):
        return []
    orgs: List[Mapping[str, Any]] = []
    if isinstance(payload.get("organizations"), list):
        orgs.extend(o for o in payload["organizations"] if isinstance(o, Mapping))
    elif isinstance(payload.get("organization"), Mapping):
        org = dict(payload["organization"])
        filings = payload.get("filings_with_data")
        if isinstance(filings, list) and filings and isinstance(filings[0], Mapping):
            latest = filings[0]
            org.setdefault("tax_prd_yr", latest.get("tax_prd_yr"))
            org.setdefault("totrevenue", latest.get("totrevenue"))
            org.setdefault("totassetsend", latest.get("totassetsend"))
            org.setdefault("grntstogovt", latest.get("totfuncexpns"))
        orgs.append(org)

    out: List[Dict[str, Any]] = []
    for org in orgs:
        ein = re.sub(r"[^0-9]", "", str(org.get("ein") or ""))
        name = str(org.get("name") or "").strip()
        if not ein or not name:
            continue
        tax_year_raw = org.get("tax_prd_yr") or org.get("tax_period")
        try:
            tax_year = int(str(tax_year_raw)[:4]) if tax_year_raw else None
        except ValueError:
            tax_year = None
        revenue = parse_float_amount(org.get("totrevenue") or org.get("income_amount"))
        assets = parse_float_amount(org.get("totassetsend") or org.get("asset_amount"))
        grants = parse_float_amount(org.get("grntstogovt") or org.get("totfuncexpns"))
        resolved = (linked_ticker.upper() if linked_ticker else None) or match_company_ticker(name)
        out.append({
            "ein": ein[:16],
            "org_name": name[:200],
            "ntee_code": str(org.get("ntee_code") or "").strip()[:16] or None,
            "linked_ticker": resolved,
            "tax_year": tax_year,
            "revenue_usd": round(revenue, 2) if revenue is not None else None,
            "assets_usd": round(assets, 2) if assets is not None else None,
            "grants_usd": round(grants, 2) if grants is not None else None,
            "city": str(org.get("city") or "").strip()[:80] or None,
            "state": str(org.get("state") or "").strip().upper()[:16] or None,
        })
    return out

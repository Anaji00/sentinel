"""
services/collector-filings/thirteen_f.py

PROMINENT 13F INSTITUTIONAL HOLDINGS & CONSENSUS ANALYTICS
==========================================================
Fetches and parses official SEC EDGAR Form 13F-HR filings from the SEC Submissions
and Archives APIs. Dynamically extracts XML Information Tables:
- <nameOfIssuer>, <titleOfClass>, <cusip>, <value>, <sshPrnamt>
- Dynamically resolves CIKs, CUSIPs, and company titles via official SEC EDGAR company tickers registry
- Computes quarter-over-quarter position differentials (NEW, EXITED, INCREASED, DECREASED)
- Computes top 10 concentration and cross-manager consensus flow
- Enforces strict provenance: verified live telemetry vs disclosed empty placeholder
"""

import asyncio
import json
import logging
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any, Tuple

import os

import aiohttp
from pydantic import BaseModel, Field
from shared.utils.collector_metrics import parser_skip
from shared.utils.quiet_failures import swallowed
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.filings.13f")

# Read, not hardcoded.
#
# `main.py` takes this from SEC_USER_AGENT and warns on every boot while it is
# still the placeholder; this copy was a literal, so setting the environment
# fixed the filing feed and left the 13F path still announcing
# research@sentinel.local to EDGAR. SEC fair access wants a contact that is
# read, and blocks by IP for repeated anonymous traffic -- so the one path that
# kept the placeholder was the one that could get the whole host blocked.
SEC_HEADERS = {
    "User-Agent": os.getenv(
        "SEC_USER_AGENT", "Sentinel-Intelligence-Platform/1.0 research@sentinel.local"
    ),
    "Accept-Encoding": "gzip, deflate",
}

# Premier Institutional Filers tracked on official SEC EDGAR
# Hand-maintained, and therefore decaying.
#
# Every value below is a constant asserted about a real firm and a real person,
# and nothing revalidates any of it. Two decayed silently and were found only by
# reading the output: Renaissance's entry named a manager who died in 2024, and
# Appaloosa's newest available filing is dated 2015 -- which the collector now
# treats as a dormant filer rather than as news (see MAX_13F_AGE_DAYS).
#
# A fund that dissolves, deregisters or changes hands does not announce it here.
# The staleness gate in the collector is what catches that, because it asks a
# question this table cannot: when did this filer last actually file?
PROMINENT_FILERS: Dict[str, Dict[str, Any]] = {
    "0001067983": {
        "id": "berkshire_hathaway",
        "name": "Berkshire Hathaway Inc",
        # Greg Abel became CEO on 1 Jan 2026; Warren Buffett stays chairman. Checked 6 Nov 2026
        # (board announcement, widely reported). One outlet says Buffett is now chairman emeritus: unconfirmed.
        "manager": "Greg Abel / Warren Buffett (chair)",
        "cik": "0001067983",
        "style": "Deep Value / Long Horizon",
    },
    "0001350694": {
        "id": "bridgewater",
        "name": "Bridgewater Associates, LP",
        # Ray Dalio has fully exited the firm. Bob Prince is co-CIO and chairs the board, beside co-CIOs
        # Greg Jensen and Karen Karniol-Tambour. Checked 6 Nov 2026.
        "manager": "Bob Prince / Greg Jensen / Karen Karniol-Tambour",
        "cik": "0001350694",
        "style": "Global Macro / Risk Parity",
    },
    "0001423053": {
        "id": "citadel",
        "name": "Citadel Advisors LLC",
        "manager": "Ken Griffin",
        "cik": "0001423053",
        "style": "Multi-Strategy / Quantitative",
    },
    # The listed parent has filed the holdings since the June 2026 quarter; Pershing Square Capital Management
    # (0001336528) now files only a notice naming it. Checked 26 Dec 2026.
    "0002026053": {
        "id": "pershing_square",
        "name": "Pershing Square Inc.",
        "manager": "Bill Ackman",
        "cik": "0002026053",
        "style": "Concentrated Activist",
    },
    "0001037389": {
        "id": "renaissance",
        "name": "Renaissance Technologies LLC",
        # Jim Simons died in May 2024. Removed rather than left to be
        # asserted in a headline about a 2026 filing.
        # Peter Brown is CEO; David Lippe was named co-CEO, but the date was not confirmed on 6 Nov 2026,
        # so only the CEO who is certain is named.
        "manager": "Peter Brown",
        "cik": "0001037389",
        "style": "Quantitative Systematic",
    },
    "0001006438": {
        "id": "appaloosa",
        "name": "Appaloosa LP",
        "manager": "David Tepper",
        "cik": "0001006438",
        "style": "Distressed Debt / Equity Macro",
    },
    "0001697748": {
        "id": "ark_invest",
        "name": "ARK Investment Management LLC",
        "manager": "Cathie Wood",
        "cik": "0001697748",
        "style": "Disruptive Innovation Growth",
    },
    "0001040273": {
        "id": "third_point",
        "name": "Third Point LLC",
        "manager": "Dan Loeb",
        "cik": "0001040273",
        "style": "Event-Driven / Activist",
    },
    "0001536411": {
        "id": "duquesne",
        "name": "Duquesne Family Office LLC",
        "manager": "Stanley Druckenmiller",
        "cik": "0001536411",
        "style": "Top-Down Macro / Concentrated Growth",
    },
    "0001540531": {
        "id": "coatue",
        "name": "Coatue Management LLC",
        "manager": "Philippe Laffont",
        "cik": "0001540531",
        "style": "TMT / Thematic Growth",
    },
}

# Dynamic in-memory SEC Company Registry cache
_DYNAMIC_TITLE_TO_TICKER: Dict[str, str] = {}
_DYNAMIC_CIK_TO_TICKER: Dict[str, str] = {}
# Registry titles with the corporate suffixes removed. Built once with the
# registry so the resolver does not strip 12,000 titles on every holding.
_STRIPPED_TITLE_TO_TICKER: Dict[str, str] = {}


def _rebuild_stripped_index() -> None:
    """Derive the suffix-stripped index from whatever is in the title map."""
    _STRIPPED_TITLE_TO_TICKER.clear()
    for title, ticker in _DYNAMIC_TITLE_TO_TICKER.items():
        t_base, t_class = _normalize_issuer(_registry_key(title))
        if t_base:
            _STRIPPED_TITLE_TO_TICKER.setdefault(f"{t_base}|{t_class}", ticker)


async def load_sec_company_tickers(session: aiohttp.ClientSession, redis_client: Any = None) -> Dict[str, str]:
    """
    Dynamically loads the official SEC EDGAR company tickers database:
    https://www.sec.gov/files/company_tickers.json
    Caches the mapping in Redis and in-memory for zero hardcoded mappings.
    """
    global _DYNAMIC_TITLE_TO_TICKER, _DYNAMIC_CIK_TO_TICKER

    if _DYNAMIC_TITLE_TO_TICKER:
        return _DYNAMIC_TITLE_TO_TICKER

    # Try Redis cache first
    if redis_client:
        try:
            raw_redis = getattr(redis_client, "raw", redis_client)
            cached = await raw_redis.get(_REGISTRY_CACHE_KEY)
            if cached:
                data = json.loads(cached.decode("utf-8") if isinstance(cached, bytes) else str(cached))
                _DYNAMIC_TITLE_TO_TICKER = data.get("title_to_ticker", {})
                _DYNAMIC_CIK_TO_TICKER = data.get("cik_to_ticker", {})
                if _DYNAMIC_TITLE_TO_TICKER:
                    _rebuild_stripped_index()
                    return _DYNAMIC_TITLE_TO_TICKER
        except Exception as _exc:
            swallowed("collector_filings.thirteen_f.load_sec_company_tickers", _exc, logger)

    # Fetch from official SEC EDGAR
    try:
        url = "https://www.sec.gov/files/company_tickers.json"
        await sec_slot()
        async with session.get(url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                data = await resp.json()
                for _, item in data.items():
                    ticker = str(item.get("ticker", "")).upper()
                    title = str(item.get("title", "")).upper()
                    cik = str(item.get("cik_str", ""))
                    if ticker and title:
                        clean_title = _registry_key(title)
                        # setdefault, not assignment: first listing wins.
                        #
                        # SEC lists Alphabet four times under one title --
                        # GOOGL, GOOG, GOOGM, GOOGN, in that order -- and plain
                        # assignment kept the last, so `ALPHABET INC` resolved
                        # to GOOGN. That is a real SEC-registered security and
                        # not a tradeable common line, and it is what the 13F
                        # holdings were being tagged with.
                        #
                        # The stripped index below already used setdefault for
                        # exactly this reason, with a comment saying so. These
                        # two maps had opposite precedence rules and this one is
                        # consulted first, so its answer won.
                        _DYNAMIC_TITLE_TO_TICKER.setdefault(clean_title, ticker)
                        _DYNAMIC_TITLE_TO_TICKER.setdefault(title, ticker)
                        t_base, t_class = _normalize_issuer(clean_title)  # already keyed
                        # First writer wins: the registry lists share classes in
                        # order, so "ALPHABET" resolves to GOOGL rather than to
                        # whichever class was enumerated last.
                        if t_base:
                            _STRIPPED_TITLE_TO_TICKER.setdefault(f"{t_base}|{t_class}", ticker)
                    if ticker and cik:
                        # First writer wins here too: the registry lists a
                        # company's common stock first and its preferreds and
                        # notes after it. Last-writer-wins filed JPM under
                        # JPM-PM, and 229 issuers -- most large banks among
                        # them -- had their filings and financials keyed to a
                        # preferred series instead of the common stock.
                        _DYNAMIC_CIK_TO_TICKER.setdefault(cik, ticker)
                        _DYNAMIC_CIK_TO_TICKER.setdefault(cik.zfill(10), ticker)

                if redis_client and _DYNAMIC_TITLE_TO_TICKER:
                    try:
                        raw_redis = getattr(redis_client, "raw", redis_client)
                        payload = json.dumps({
                            "title_to_ticker": _DYNAMIC_TITLE_TO_TICKER,
                            "cik_to_ticker": _DYNAMIC_CIK_TO_TICKER,
                        })
                        await raw_redis.set(_REGISTRY_CACHE_KEY, payload, ex=86400 * 7)
                    except Exception as _exc:
                        swallowed("collector_filings.thirteen_f.load_sec_company_tickers", _exc, logger)
    except Exception as e:
        logger.debug(f"Notice fetching SEC company tickers: {e}")

    return _DYNAMIC_TITLE_TO_TICKER


# SEC appends the state of incorporation to a registered name: the registry
# holds "VERISIGN INC/CA", and a 13F reports the issuer as "VERISIGN INC".
# Versioned, because the cached map is a *derived* structure and the rule that
# derives it changed.
#
# The old cache holds the collapsed title->ticker map built under last-write-wins,
# so it already contains GOOGN for Alphabet and HTZWW for Hertz -- the first
# listing is gone and cannot be recovered from it. The loader returns early when
# that cache is warm, so without a new key the fix would sit inert behind a
# seven-day TTL on every deployment that already has one.
# v3: the CIK map keeps the first-listed (common) ticker; v2 kept the last.
_REGISTRY_CACHE_KEY = "sentinel:sec:company_tickers:map:v3"


_STATE_SUFFIX = re.compile(r"/[A-Z]{2,3}(?![A-Z])")


def _registry_key(name: str) -> str:
    """The spelling both sides of a ticker lookup have to agree on.

    Used for the registry titles *and* the issuer names, because the two were
    normalised differently and so could not match. Two measured failures it
    fixes, out of 33 unresolved holdings in 100:

      "Amazon.com Inc" -> the old rule deleted the period rather than
      replacing it, giving AMAZONCOM, while the registry's "AMAZON COM INC"
      reduced to AMAZON. Punctuation now becomes a space.

      "VERISIGN INC" -> the registry lists "VERISIGN INC/CA", and the state
      suffix survived every strip. It is removed before anything else.
    """
    if not name:
        return ""
    text = _STATE_SUFFIX.sub(" ", str(name).upper())
    text = re.sub(r"[^A-Z0-9]+", " ", text)
    return " ".join(text.split())


def resolve_ticker_dynamically(issuer_name: Optional[str], cusip: Optional[str] = None) -> Optional[str]:
    """
    Resolves an issuer name or CUSIP to its official ticker symbol using
    the dynamically loaded SEC EDGAR company database.
    """
    if not issuer_name:
        return None

    clean_name = issuer_name.strip().upper()
    if clean_name in _DYNAMIC_TITLE_TO_TICKER:
        return _DYNAMIC_TITLE_TO_TICKER[clean_name]

    alphanumeric_name = _registry_key(clean_name)
    if alphanumeric_name in _DYNAMIC_TITLE_TO_TICKER:
        return _DYNAMIC_TITLE_TO_TICKER[alphanumeric_name]

    # Same name with the corporate suffixes dropped. "ALPHABET INC" and
    # "ALPHABET INC." and "ALPHABET INCORPORATED" are one company.
    base, share_class = _normalize_issuer(alphanumeric_name)
    if base:
        exact = _STRIPPED_TITLE_TO_TICKER.get(f"{base}|{share_class}")
        if exact:
            return exact
        # A class the registry does not list separately resolves to the
        # primary listing rather than to some other company's class.
        primary = _STRIPPED_TITLE_TO_TICKER.get(f"{base}|")
        if primary:
            return primary

    # Longest anchored match, not the first substring hit.
    #
    # This was an unanchored `title in name or name in title` over ~12,000
    # registry titles, returning whichever matched first in dict insertion
    # order. Two things went wrong with it. A registry title that happens to be
    # a substring of an unrelated issuer wins on position rather than on fit --
    # that is where GOOGN came from, a title sharing a prefix with the Alphabet
    # entries and reached first. And `name in title` fires when the issuer name
    # is merely a fragment of a much longer, different company's title.
    #
    # A match now has to begin at a word boundary and cover most of the name,
    # and among the candidates the longest -- most specific -- one wins.
    best_ticker: Optional[str] = None
    best_len = 0
    for title, ticker in _DYNAMIC_TITLE_TO_TICKER.items():
        if len(title) < _MIN_ANCHORED_TITLE_LEN or len(title) <= best_len:
            continue
        if alphanumeric_name == title or alphanumeric_name.startswith(title + " "):
            best_ticker, best_len = ticker, len(title)
    if best_ticker:
        return best_ticker

    # Last resort: the 13F name is a truncation of a registry title.
    #
    # SEC caps `nameOfIssuer` in the 13F schema, so long names arrive cut off
    # mid-word: "Taiwan Semiconductor Manufac" against the registry's "TAIWAN
    # SEMICONDUCTOR MANUFACTURING CO LTD". No amount of suffix stripping closes
    # that, because the truncation is inside a word.
    #
    # Two guards, because a prefix match is otherwise an excellent way to
    # resolve one company to another. The prefix must be long enough that it
    # cannot be a short common name, and it must match exactly one registry
    # entry -- if two companies share it, the name genuinely does not identify
    # one of them and None is the honest answer.
    if len(alphanumeric_name) >= _MIN_TRUNCATION_PREFIX_LEN:
        # No word boundary is required, because the cut lands mid-word:
        # "TAIWAN SEMICONDUCTOR MANUFAC" against "...MANUFACTURING CO LTD".
        #
        # Uniqueness is measured over registry *titles*, not tickers. One
        # company can hold several tickers -- TSM and TSMWF are both Taiwan
        # Semiconductor -- and requiring a unique ticker would reject exactly
        # the large multiply-listed companies this is for. A unique title means
        # one company, and the map already holds that company's primary
        # listing because the loader keeps the first.
        matches = {
            title for title in _DYNAMIC_TITLE_TO_TICKER
            if title.startswith(alphanumeric_name)
        }
        if len(matches) == 1:
            return _DYNAMIC_TITLE_TO_TICKER[matches.pop()]

    return None


# A registry title shorter than this cannot identify a company by containment;
# it is an abbreviation that collides with ordinary words.
_MIN_ANCHORED_TITLE_LEN = 4

# How much of a name must survive truncation before a prefix match is allowed.
# Twenty characters is comfortably past the point where a prefix could be an
# ordinary short company name, and well inside SEC's field cap.
_MIN_TRUNCATION_PREFIX_LEN = 20

# Suffixes that carry no identity. Order matters only in that they are stripped
# repeatedly from the end until none match.
_CORPORATE_SUFFIXES = (
    "INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY", "LTD",
    "LIMITED", "PLC", "LLC", "LP", "LLP", "SA", "NV", "AG", "SE", "AB", "ASA",
    "HOLDING", "HOLDINGS", "GROUP", "COM", "NEW", "THE", "TRUST",
    "ADR", "SPONSORED", "SHS", "ORD",
    # Abbreviations a 13F uses where the registry spells the word out.
    # "CROWDSTRIKE HLDGS INC" against "CrowdStrike Holdings, Inc." failed on
    # this alone.
    "HLDG", "HLDGS", "CP", "CORPS", "COS", "LTDA",
)

# The share-class marker, which is identity and must not be stripped away with
# the rest: "ALPHABET INC CL A" is GOOGL and "ALPHABET INC CL C" is GOOG. Both
# reduce to "ALPHABET" once the class is separated out, and the class then
# selects between them.
_CLASS_MARKERS = ("CL", "CLASS", "SER", "SERIES")


def _normalize_issuer(name: str) -> Tuple[str, str]:
    """Split an issuer name into (base name, share class).

    Share class is "" when the name names no class, which is the registry's
    primary listing.
    """
    tokens = name.split()
    share_class = ""
    while tokens and tokens[-1] in _CORPORATE_SUFFIXES:
        tokens.pop()
    if (
        len(tokens) >= 2
        and len(tokens[-1]) == 1
        and tokens[-1].isalpha()
        and tokens[-2] in _CLASS_MARKERS
    ):
        share_class = tokens.pop()
        tokens.pop()
    elif tokens and tokens[-1] in _CLASS_MARKERS:
        tokens.pop()
    while tokens and tokens[-1] in _CORPORATE_SUFFIXES:
        tokens.pop()
    return " ".join(tokens), share_class


def _strip_corporate_suffixes(name: str) -> str:
    """Backwards-compatible base-name view of :func:`_normalize_issuer`."""
    return _normalize_issuer(name)[0]


class ThirteenFPositionRecord(BaseModel):
    ticker: Optional[str] = None
    cusip: Optional[str] = None
    issuer_name: str
    class_title: str = "COM"
    market_value_usd: float = 0.0
    shares: float = 0.0
    weight_pct: float = 0.0
    change_type: str = "MAINTAINED"  # "NEW", "INCREASED", "DECREASED", "EXITED", "MAINTAINED"
    change_pct: float = 0.0
    prev_shares: Optional[float] = None


class ThirteenFPortfolioReport(BaseModel):
    filer_id: str
    filer_name: str
    manager_name: str
    cik: str
    style: str
    report_period: str
    filed_at: str
    total_portfolio_value_usd: float
    total_positions_count: int
    top_10_concentration_pct: float
    new_positions: List[ThirteenFPositionRecord] = Field(default_factory=list)
    exited_positions: List[ThirteenFPositionRecord] = Field(default_factory=list)
    increased_positions: List[ThirteenFPositionRecord] = Field(default_factory=list)
    decreased_positions: List[ThirteenFPositionRecord] = Field(default_factory=list)
    top_holdings: List[ThirteenFPositionRecord] = Field(default_factory=list)
    filing_url: Optional[str] = None
    is_synthetic: bool = False
    source_type: str = "LIVE_MEASUREMENT"


def parse_13f_xml_table(xml_content: str) -> List[Dict[str, Any]]:
    """
    Parses official SEC EDGAR 13F Information Table XML (Form 13F-HR).
    Extracts nameOfIssuer, titleOfClass, cusip, value, sshPrnamt.
    """
    holdings: List[Dict[str, Any]] = []
    if not xml_content or not xml_content.strip():
        return holdings

    try:
        root = ET.fromstring(xml_content)
        for elem in root.iter():
            tag = elem.tag.split("}")[-1] if "}" in elem.tag else elem.tag
            if tag.lower() == "infotable":
                name = ""
                title = "COM"
                cusip = ""
                value = 0.0
                shares = 0.0
                for child in elem:
                    c_tag = child.tag.split("}")[-1].lower() if "}" in child.tag else child.tag.lower()
                    text = (child.text or "").strip()
                    if c_tag == "nameofissuer":
                        name = text
                    elif c_tag == "titleofclass":
                        title = text
                    elif c_tag == "cusip":
                        cusip = text
                    elif c_tag == "value":
                        try:
                            # Raw, in whatever unit this filing reports. The unit
                            # is decided once for the whole table below -- it is a
                            # property of the filing, not of the number.
                            value = float(text.replace(",", ""))
                        except ValueError:
                            value = 0.0
                    elif c_tag in ("shrsorprnamt", "shrsprnamt"):
                        for sub in child:
                            s_tag = sub.tag.split("}")[-1].lower() if "}" in sub.tag else sub.tag.lower()
                            if s_tag == "sshprnamt":
                                try:
                                    shares = float((sub.text or "").strip().replace(",", ""))
                                except ValueError:
                                    shares = 0.0

                ticker = resolve_ticker_dynamically(name, cusip)
                if name or cusip or ticker:
                    holdings.append({
                        "ticker": ticker,
                        "cusip": cusip,
                        "issuer_name": name,
                        "class_title": title,
                        "shares": shares,
                        "market_value_usd": value,
                    })
    except Exception as e:
        logger.debug(f"Error parsing 13F XML table: {e}")

    scale = _value_scale_for_table(holdings)
    if scale != 1.0:
        for h in holdings:
            h["market_value_usd"] = h["market_value_usd"] * scale
    return _aggregate_by_security(holdings)


# The SEC amended Form 13F effective 2023-01-03: <value> changed from thousands
# of dollars to whole dollars. Both conventions are in the archive, and nothing
# in the information table says which one a given filing used.
#
# The previous rule was `v * 1000.0 if v < 1e11 else v` -- a guess from the
# magnitude of a single holding, with a cut three orders of magnitude above any
# real position, so it multiplied by 1000 essentially always. Every
# post-2023 filing was inflated 1000x, which is every filing this collector
# fetches, and portfolio totals read in the hundreds of trillions.
#
# The filing answers the question itself. Each row carries shares alongside
# value, so value/shares is an implied price per share, and a share price is a
# quantity with a known range. Decide once per table, on the median, so one odd
# lot or one warrant line cannot flip the unit for the whole portfolio.
_MIN_PLAUSIBLE_SHARE_PRICE = 1.0


def _value_scale_for_table(rows: List[Dict[str, Any]]) -> float:
    """1.0 if the table reports whole dollars, 1000.0 if it reports thousands."""
    implied = [
        r["market_value_usd"] / r["shares"]
        for r in rows
        if r.get("shares") and r["shares"] > 0 and r.get("market_value_usd", 0.0) > 0
    ]
    if not implied:
        # Nothing measurable. Leave the numbers as filed rather than inventing a
        # factor of a thousand in either direction.
        return 1.0
    implied.sort()
    median = implied[len(implied) // 2]
    if median < _MIN_PLAUSIBLE_SHARE_PRICE:
        logger.info(
            "13F table reports values in thousands (median implied price $%.4f/share "
            "across %d holdings); scaling to whole dollars.", median, len(implied),
        )
        return 1000.0
    return 1.0


def _aggregate_by_security(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Collapse the information table to one row per security.

    A 13F information table has one row per *position*, not per security: the
    same CUSIP appears once for each other manager and each investment
    discretion category the filer splits it across. Berkshire's AAPL is four
    rows. Everything downstream treated each row as a separate holding, so
    position counts were inflated, weight_pct was computed against a fragment
    of the real position, and the quarter-over-quarter diff compared one
    arbitrary fragment against another and reported the difference as a trade.

    CUSIP is the security identifier and is what the filing is keyed on; issuer
    name is only a fallback for the rare row that omits it.
    """
    merged: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    for r in rows:
        cusip = (r.get("cusip") or "").strip().upper()
        # CUSIP 9 identifies the exact security including class; 8 is the same
        # thing without its check digit, which some filers omit.
        key = cusip[:8] if len(cusip) >= 8 else (
            (r.get("ticker") or r.get("issuer_name") or "").strip().upper()
        )
        if not key:
            continue
        if key not in merged:
            merged[key] = dict(r)
            order.append(key)
            continue
        acc = merged[key]
        acc["shares"] = acc.get("shares", 0.0) + r.get("shares", 0.0)
        acc["market_value_usd"] = acc.get("market_value_usd", 0.0) + r.get("market_value_usd", 0.0)
        # Keep whichever fragment carried the identifiers.
        if not acc.get("ticker") and r.get("ticker"):
            acc["ticker"] = r["ticker"]
        if not acc.get("cusip") and r.get("cusip"):
            acc["cusip"] = r["cusip"]
        if not acc.get("issuer_name") and r.get("issuer_name"):
            acc["issuer_name"] = r["issuer_name"]
    return [merged[k] for k in order]


def compute_portfolio_differential(
    current_holdings: List[Dict[str, Any]],
    previous_holdings: List[Dict[str, Any]],
    filer_meta: Dict[str, Any],
    report_period: str,
    filing_url: Optional[str] = None,
) -> ThirteenFPortfolioReport:
    """
    Computes quarter-over-quarter position changes across two 13F filings.
    """
    prev_by_key = {}
    for p in previous_holdings:
        key = (p.get("ticker") or p.get("cusip") or p.get("issuer_name", "")).upper()
        if key:
            prev_by_key[key] = p

    total_value = sum(float(h.get("market_value_usd", 0.0)) for h in current_holdings)
    if total_value == 0:
        total_value = sum(float(h.get("shares", 0.0)) * 100.0 for h in current_holdings)

    all_current_keys = set()
    all_positions: List[ThirteenFPositionRecord] = []
    new_pos = []
    inc_pos = []
    dec_pos = []
    exit_pos = []

    for item in current_holdings:
        t = item.get("ticker")
        c = item.get("cusip")
        name = item.get("issuer_name", "Unknown Issuer")
        key = (t or c or name).upper()
        all_current_keys.add(key)

        shares = float(item.get("shares", 0.0))
        val_usd = float(item.get("market_value_usd", 0.0))
        weight = (val_usd / total_value * 100.0) if total_value > 0 else 0.0

        prev_item = prev_by_key.get(key)
        if not prev_item:
            chg_type = "NEW"
            chg_pct = 100.0
            prev_sh = 0.0
            pos = ThirteenFPositionRecord(
                ticker=t, cusip=c, issuer_name=name,
                market_value_usd=val_usd, shares=shares, weight_pct=round(weight, 2),
                change_type=chg_type, change_pct=chg_pct, prev_shares=prev_sh
            )
            new_pos.append(pos)
        else:
            prev_sh = float(prev_item.get("shares", 0.0))
            if prev_sh > 0:
                sh_diff = shares - prev_sh
                chg_pct = round((sh_diff / prev_sh) * 100.0, 2)
            else:
                chg_pct = 100.0

            if chg_pct > 0.5:
                chg_type = "INCREASED"
                pos = ThirteenFPositionRecord(
                    ticker=t, cusip=c, issuer_name=name,
                    market_value_usd=val_usd, shares=shares, weight_pct=round(weight, 2),
                    change_type=chg_type, change_pct=chg_pct, prev_shares=prev_sh
                )
                inc_pos.append(pos)
            elif chg_pct < -0.5:
                chg_type = "DECREASED"
                pos = ThirteenFPositionRecord(
                    ticker=t, cusip=c, issuer_name=name,
                    market_value_usd=val_usd, shares=shares, weight_pct=round(weight, 2),
                    change_type=chg_type, change_pct=chg_pct, prev_shares=prev_sh
                )
                dec_pos.append(pos)
            else:
                chg_type = "MAINTAINED"
                pos = ThirteenFPositionRecord(
                    ticker=t, cusip=c, issuer_name=name,
                    market_value_usd=val_usd, shares=shares, weight_pct=round(weight, 2),
                    change_type=chg_type, change_pct=0.0, prev_shares=prev_sh
                )

        all_positions.append(pos)

    # Check exited positions (in previous but not in current)
    for k, prev_item in prev_by_key.items():
        if k not in all_current_keys:
            prev_sh = float(prev_item.get("shares", 0.0))
            pos = ThirteenFPositionRecord(
                ticker=prev_item.get("ticker"),
                cusip=prev_item.get("cusip"),
                issuer_name=prev_item.get("issuer_name", "Exited Issuer"),
                market_value_usd=0.0,
                shares=0.0,
                weight_pct=0.0,
                change_type="EXITED",
                change_pct=-100.0,
                prev_shares=prev_sh,
            )
            exit_pos.append(pos)

    # Sort all current positions by value descending
    all_positions.sort(key=lambda x: x.market_value_usd, reverse=True)
    top_10 = all_positions[:10]
    top_10_val = sum(p.market_value_usd for p in top_10)
    top_10_conc = round((top_10_val / total_value * 100.0) if total_value > 0 else 0.0, 2)

    return ThirteenFPortfolioReport(
        filer_id=filer_meta.get("id", "unknown"),
        filer_name=filer_meta.get("name", "Unknown Filer"),
        manager_name=filer_meta.get("manager", "Unknown Manager"),
        cik=filer_meta.get("cik", "0000000000"),
        style=filer_meta.get("style", "General Institutional"),
        report_period=report_period,
        filed_at=datetime.now(timezone.utc).isoformat(),
        total_portfolio_value_usd=round(total_value, 2),
        total_positions_count=len(all_positions),
        top_10_concentration_pct=top_10_conc,
        new_positions=new_pos,
        exited_positions=exit_pos,
        increased_positions=inc_pos,
        decreased_positions=dec_pos,
        top_holdings=top_10,
        filing_url=filing_url,
        is_synthetic=False,
        source_type="LIVE_MEASUREMENT",
    )


async def _fetch_13f_xml_holdings(
    session: aiohttp.ClientSession,
    cik_num: str,
    acc_num: str,
    acc_nodash: str,
    primary_doc: str,
) -> List[Dict[str, Any]]:
    """Fetches and parses the 13F XML infotable file from SEC EDGAR Archives."""
    index_url = f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/index.json"
    xml_filename = None
    try:
        await sec_slot()
        async with session.get(index_url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                idx_data = await resp.json()
                items = idx_data.get("directory", {}).get("item", [])
                for it in items:
                    fn = it.get("name", "")
                    if fn.endswith(".xml") and ("infotable" in fn.lower() or "informationtable" in fn.lower() or "form13f" in fn.lower() or fn.lower() == "infotable.xml"):
                        xml_filename = fn
                        break
                if not xml_filename:
                    for it in items:
                        fn = it.get("name", "")
                        if fn.endswith(".xml") and not fn.endswith("primary_doc.xml") and not fn.startswith("edgar"):
                            xml_filename = fn
                            break
    except Exception as _exc:
        swallowed("collector_filings.thirteen_f._fetch_13f_xml_holdings", _exc, logger)

    candidates = [xml_filename] if xml_filename else ["infotable.xml", "informationtable.xml", "13f_infotable.xml", f"{acc_num}.xml"]

    for cand in candidates:
        if not cand:
            continue
        xml_url = f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{cand}"
        try:
            await sec_slot()
            async with session.get(xml_url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    text = await resp.text()
                    holdings = await asyncio.to_thread(parse_13f_xml_table, text)
                    if holdings:
                        return holdings
        except Exception:
            parser_skip("collector-filings", "fetch_13f_xml_holdings")
            continue

    if primary_doc:
        doc_url = f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{primary_doc}"
        try:
            await sec_slot()
            async with session.get(doc_url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    text = await resp.text()
                    if "<informationTable" in text or "<infoTable" in text:
                        return await asyncio.to_thread(parse_13f_xml_table, text)
        except Exception as _exc:
            swallowed("collector_filings.thirteen_f._fetch_13f_xml_holdings", _exc, logger)

    return []


async def fetch_live_13f_from_edgar(
    session: aiohttp.ClientSession,
    cik: str,
    filer_meta: Dict[str, Any],
) -> Optional[ThirteenFPortfolioReport]:
    """
    Dynamically fetches and parses official SEC EDGAR 13F-HR filings for a given CIK.
    1. Queries SEC EDGAR Submissions API: https://data.sec.gov/submissions/CIK{cik_10_digits}.json
    2. Identifies the two most recent 13F-HR (or 13F-HR/A) filings.
    3. Retrieves and parses their XML information tables.
    4. Computes quarter-over-quarter holdings changes.
    """
    # Ensure dynamic SEC company tickers registry is loaded
    await load_sec_company_tickers(session)

    cik_padded = str(cik).zfill(10)
    cik_num = str(int(cik))
    sub_url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"

    try:
        await sec_slot()
        async with session.get(sub_url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status != 200:
                logger.info(f"SEC EDGAR submissions query for CIK {cik} returned HTTP {resp.status}")
                return None
            data = await resp.json()

        recent = data.get("filings", {}).get("recent", {})
        forms = recent.get("form", [])
        accessions = recent.get("accessionNumber", [])
        report_dates = recent.get("reportDate", [])
        filing_dates = recent.get("filingDate", [])
        primary_docs = recent.get("primaryDocument", [])

        thirteen_f_indices = [
            i for i, f in enumerate(forms)
            if f.upper() in ("13F-HR", "13F-HR/A")
        ]

        if not thirteen_f_indices:
            logger.info(f"No 13F-HR filings found in SEC EDGAR recent filings for CIK {cik}")
            return None

        # The newest quarter, not the newest filing: Pershing Square amended June on the day it filed September.
        idx_curr = max(thirteen_f_indices, key=lambda i: str(report_dates[i]) if i < len(report_dates) else "")
        acc_curr = accessions[idx_curr]
        acc_curr_nodash = acc_curr.replace("-", "")
        period_curr = report_dates[idx_curr] if idx_curr < len(report_dates) else filing_dates[idx_curr]
        primary_doc_curr = primary_docs[idx_curr] if idx_curr < len(primary_docs) else ""

        curr_holdings = await _fetch_13f_xml_holdings(session, cik_num, acc_curr, acc_curr_nodash, primary_doc_curr)

        prev_holdings = []
        # An original report for an earlier quarter: an amendment can hold only the lines it adds.
        idx_prev = next((i for i in thirteen_f_indices if forms[i].upper() == "13F-HR" and i < len(report_dates) and report_dates[i] < period_curr), None)
        if idx_prev is not None:
            acc_prev = accessions[idx_prev]
            acc_prev_nodash = acc_prev.replace("-", "")
            primary_doc_prev = primary_docs[idx_prev] if idx_prev < len(primary_docs) else ""
            prev_holdings = await _fetch_13f_xml_holdings(session, cik_num, acc_prev, acc_prev_nodash, primary_doc_prev)

        filing_url = f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_curr_nodash}/{primary_doc_curr}"

        report = compute_portfolio_differential(
            current_holdings=curr_holdings,
            previous_holdings=prev_holdings,
            filer_meta=filer_meta,
            report_period=period_curr,
            filing_url=filing_url,
        )
        report.is_synthetic = False
        report.source_type = "LIVE_MEASUREMENT"
        return report

    except Exception as e:
        logger.warning(f"Failed to fetch live 13F for CIK {cik}: {e}")
        return None


def generate_curated_seed_13f(cik: str, period: str = "2026-Q2") -> ThirteenFPortfolioReport:
    """
    Returns an explicit placeholder report when offline or before live network sync.
    Zero fabricated position numbers are synthesized.
    """
    meta = PROMINENT_FILERS.get(cik) or PROMINENT_FILERS["0001067983"]
    filing_url = f"https://www.sec.gov/edgar/browse/?CIK={cik}"

    report = ThirteenFPortfolioReport(
        filer_id=meta.get("id", "unknown"),
        filer_name=meta.get("name", "Unknown Filer"),
        manager_name=meta.get("manager", "Unknown Manager"),
        cik=meta.get("cik", "0000000000"),
        style=meta.get("style", "General Institutional"),
        report_period=period,
        filed_at=datetime.now(timezone.utc).isoformat(),
        total_portfolio_value_usd=0.0,
        total_positions_count=0,
        top_10_concentration_pct=0.0,
        new_positions=[],
        exited_positions=[],
        increased_positions=[],
        decreased_positions=[],
        top_holdings=[],
        filing_url=filing_url,
        is_synthetic=True,
        source_type="DISCLOSED_PLACEHOLDER",
    )
    return report

"""
SEC enforcement feeds: litigation releases, administrative proceedings, trading suspensions.

Terms read 5 Dec 2026 (sec.gov/privacy, /about/developer-resources): sec.gov content is public information that may be copied
without permission (cite the SEC); automated access is allowed with a declared User-Agent at no more than 10 requests a second,
and "unclassified" bots that crawl the site are not, so this reads only the three RSS feeds listed on sec.gov/about/secrss.shtml
and, per new litigation release that names an issuer, that one release page, all through sec_slot().
Pure parsing and matching only; the I/O shell is services/collector-civic/regulatory_feeds.py. Record only: nothing here feeds a
score, an alert or a model.

A feed item carries only the respondents' names, a document number, a link and a date. A name that resolves to a listed issuer is
therefore only a candidate; the issuer is credited when a second field of the release agrees (a ticker beside an exchange, or the
release calling that same name an issuer or public company). The administrative-proceeding and suspension links are PDFs that
cannot be read here, so they stay candidates and credit nothing.
"""
from __future__ import annotations

import html
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, List, Literal, Optional, Sequence, Tuple

from pydantic import BaseModel, Field, ValidationError

FEEDS = {
    "litigation_release": "https://www.sec.gov/enforcement-litigation/litigation-releases/rss",
    "administrative_proceeding": "https://www.sec.gov/enforcement-litigation/administrative-proceedings/rss",
    "trading_suspension": "https://www.sec.gov/enforcement-litigation/trading-suspensions/rss",
}
Kind = Literal["litigation_release", "administrative_proceeding", "trading_suspension"]

MIN_NAME_CHARS = 5          # "LP", "Inc" and initials are not company names
_SPLIT = re.compile(r"\s*(?:;|,|\bet\s+al\b\.?|\band\b)\s*", re.I)
_LEGAL_ONLY = re.compile(r"^(?:inc|llc|llp|lp|ltd|limited|corp|corporation|co|company|plc|the|jr|sr|ii|iii)\.?$", re.I)
_EXCHANGE_TICKER = re.compile(r"(?:NYSE|NASDAQ|Nasdaq|OTC)[A-Za-z ]{0,15}[:\s]\s*([A-Z]{1,5})\b")
_ISSUER_WORDS = re.compile(
    r"(?:a |an )?(?:u\.s\. |us )?(?:publicly[- ]traded|public company|public issuer|issuer\b|reporting company|listed on)", re.I)
ISSUER_WINDOW = 160         # characters after the name in which the release must say it is an issuer


class EnforcementItem(BaseModel):
    kind: Kind
    doc_id: str = Field(min_length=1)
    title: str = Field(min_length=1)
    link: str = Field(min_length=1)
    published: datetime
    parties: List[str]


class Credit(BaseModel):
    party: str
    ticker: str
    cik: Optional[str] = None
    matched_via: str
    corroboration: Optional[str] = None     # None: a candidate only, nothing credited


_BARE_AMP = re.compile(r"&(?!(?:#\d+|#x[0-9a-fA-F]+|[A-Za-z][A-Za-z0-9]*);)")


def split_parties(title: str) -> List[str]:
    """Respondent names in a feed title, which joins them with commas, semicolons and 'and'."""
    out: List[str] = []
    for seg in _SPLIT.split(html.unescape(str(title or ""))):
        seg = seg.strip(" .")
        if len(seg) >= MIN_NAME_CHARS and not _LEGAL_ONLY.match(seg):
            out.append(seg)
    return out


def parse_feed(xml_text: str, kind: Kind) -> Tuple[List[EnforcementItem], int]:
    """(items, rejected). A feed that does not parse raises ValueError; an item that does not validate is counted."""
    try:
        # The administrative-proceedings feed puts a raw "&" in titles ("R.R. Donnelley & Sons Company"), which is not well-formed XML.
        root = ET.fromstring(_BARE_AMP.sub("&amp;", xml_text))
    except ET.ParseError as e:
        raise ValueError(f"{kind} feed is not XML: {e}") from e
    dc = "{http://purl.org/dc/elements/1.1/}creator"
    items: List[EnforcementItem] = []
    rejected = 0
    for node in root.iter("item"):
        try:
            title = html.unescape((node.findtext("title") or "").strip())
            when = parsedate_to_datetime((node.findtext("pubDate") or "").strip())
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            items.append(EnforcementItem(
                kind=kind,
                doc_id=(node.findtext(dc) or "").strip(),
                title=title,
                link=(node.findtext("link") or "").strip(),
                published=when.astimezone(timezone.utc),
                parties=split_parties(title),
            ))
        except (ValidationError, TypeError, ValueError):
            rejected += 1
    return items, rejected


def candidate(parties: Sequence[str], resolver: Any) -> Optional[Credit]:
    """The first respondent whose name is, exactly once normalised, a listed issuer or a curated alias of one.

    Token-fingerprint and phonetic matches are not used: a feed title has no second field to rescue a near match.
    """
    for party in parties:
        hit = resolver.resolve_to_parent(party, allow_ticker=False)
        if hit and hit.parent_ticker and hit.matched_via == "exact_normalized" and hit.entity_type == "Company":
            return Credit(party=party, ticker=hit.parent_ticker, cik=hit.identifiers.get("CIK"), matched_via=hit.matched_via)
    return None


def page_text(page_html: str) -> str:
    """The visible text of the main part of a release page."""
    m = re.search(r"<main.*?</main>", page_html or "", flags=re.S | re.I)
    body = m.group(0) if m else page_html or ""
    body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", body, flags=re.S | re.I)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", body))).strip()


def corroboration(text: str, party: str, ticker: str) -> Optional[str]:
    """Why the release text agrees that `party` is the issuer `ticker`: 'ticker_with_exchange' or 'issuer_language'."""
    if not text or not party:
        return None
    for m in _EXCHANGE_TICKER.finditer(text):
        if m.group(1).upper() == ticker.upper():
            return "ticker_with_exchange"
    pattern = r"\s+".join(re.escape(w) for w in party.split())
    for m in re.finditer(pattern, text, flags=re.I):
        if _ISSUER_WORDS.search(text[m.end():m.end() + ISSUER_WINDOW]):
            return "issuer_language"
    return None


def credit(cand: Optional[Credit], text: Optional[str]) -> Optional[Credit]:
    """`cand` with its corroboration filled in from the release text; unchanged (uncredited) when the text does not agree."""
    if cand is None:
        return None
    return cand.model_copy(update={"corroboration": corroboration(text or "", cand.party, cand.ticker)})

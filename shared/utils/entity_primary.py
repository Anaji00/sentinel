"""P7 (owner-approved 21 Nov 2026): choose the primary entity of a news headline, and type it honestly.

The old rule took the first token and typed it `company` whenever it was upper-case, ended in a corporate word or held two words. That put Gaza, the NSA, "FINANCIAL STOCKS"
and a first word that is also a ticker (III, RIP, LNG) on the correlation join as companies, and missed Lowe's, Home Depot and Kraft Heinz. The golden set
(tests/data/entity_golden.py) scored it 9 of 41. The rule here: a name is typed `company` only when it maps to a listed issuer; a place or agency is typed `country`;
anything else is `unknown`. Pure: no I/O.
"""
from __future__ import annotations

import re
from typing import Dict, Iterable, List, Sequence, Tuple

from shared.utils.subjects import is_non_company_subject

# Curated headline spellings that map to one listed issuer, beyond the SEC alias registry (which needs Redis). Keys are upper-case, apostrophes dropped.
HEADLINE_COMPANIES: Dict[str, str] = {
    "NVIDIA": "NVDA", "HOME DEPOT": "HD", "LOWE": "LOW", "KRAFT HEINZ": "KHC", "VODAFONE": "VOD", "SERVICENOW": "NOW",
    "FREEPORT INDONESIA": "FCX", "FREEPORT MCMORAN": "FCX", "FREEPORT": "FCX",
    "AMAZON": "AMZN", "GOOGLE": "GOOGL", "ALPHABET": "GOOGL", "MICROSOFT": "MSFT", "APPLE": "AAPL", "TESLA": "TSLA", "NETFLIX": "NFLX",
    "JPMORGAN": "JPM", "JPMORGAN CHASE": "JPM", "GOLDMAN SACHS": "GS", "MORGAN STANLEY": "MS", "WELLS FARGO": "WFC", "BANK OF AMERICA": "BAC",
    "EXXON MOBIL": "XOM", "CHEVRON": "CVX", "BOEING": "BA", "WALMART": "WMT", "COSTCO": "COST", "TARGET": "TGT", "STARBUCKS": "SBUX",
    "GENERAL MOTORS": "GM", "FORD MOTOR": "F", "INTEL": "INTC", "BROADCOM": "AVGO", "QUALCOMM": "QCOM", "MICRON": "MU", "SALESFORCE": "CRM",
    "PALANTIR": "PLTR", "COINBASE": "COIN", "BERKSHIRE HATHAWAY": "BRK.B", "ELI LILLY": "LLY", "PHILIP MORRIS": "PM", "PFIZER": "PFE", "MODERNA": "MRNA",
}

# Names that are also ordinary words, places or people: a match is refused when the headline carries one of these contexts ("Apple cider", "Target date funds",
# "price target", "Rob Lowe", "Amazon rainforest", "Freeport, Texas"). Deny contexts, not required finance words: "Apple unveils new iPhone" must still map (review R6, 22 Nov).
DENY_CONTEXT: Dict[str, "re.Pattern[str]"] = {
    "APPLE": re.compile(r"\bapple (cider|pie|juice|tree|trees|orchard|sauce|crisp|fritter|picking)\b"),
    "TARGET": re.compile(r"\b((?:price|sales|revenue|profit|earnings|growth|delivery|production|inflation) target|target price|target date|target audience|target range|target rate|target market|target zone)\b"),
    "INTEL": re.compile(r"\b(us|u\.s\.|western|military|foreign|british|russian|chinese|israeli) intel\b|\bintel (agency|agencies|chief|report|reports|officials|community|sources|assessment)\b"),
    "AMAZON": re.compile(r"\bamazon (rainforest|river|basin|jungle|forest|region|tribe|tribes|indigenous|fires|deforestation)\b"),
    "ORACLE": re.compile(r"\boracle (bone|bones|of delphi)\b"),
    "ALPHABET": re.compile(r"\balphabet soup\b"),
    "FREEPORT": re.compile(r"\bfreeport,? (texas|tx|bahamas|ny|new york|illinois|il|maine|lng)\b|\bfreeport lng\b"),
    "LOWE": re.compile(r"\b(rob|chad|nick|peter|david|adam|andy|daniel|zane|jude) lowe\b|\blowe,? (said|says|told)\b"),
}

# Places, blocs, central banks and agencies: legitimate subjects of macro and geopolitical stories, never a company. Upper-case.
PLACES_AND_AGENCIES = frozenset({
    "US", "USA", "UK", "EU", "UN", "NATO", "FED", "SEC", "ECB", "IMF", "OPEC", "NSA", "CIA", "FBI", "ITF", "WHO", "WTO", "CISA", "FOMC", "PENTAGON",
    "KREMLIN", "WHITE HOUSE", "TREASURY", "UNITED STATES", "UNITED KINGDOM", "CHINA", "RUSSIA", "UKRAINE", "IRAN", "ISRAEL", "TAIWAN", "GAZA",
    "SAUDI ARABIA", "YEMEN", "INDIA", "JAPAN", "KOREA", "NORTH KOREA", "SOUTH KOREA", "GERMANY", "FRANCE", "INDONESIA", "SINGAPORE", "MALAYSIA",
})

# Real ticker symbols that headlines use as ordinary words or acronyms (World War III, RIP, LNG, MRO, GAAP): never a subject on their own.
# A longer run of words is a clause the name finder picked up, not a name (65 subjects in three days were whole sentences).
MAX_NAME_WORDS = 6
NON_SUBJECT_TOKENS = frozenset({"PM", "PLA", "III", "II", "RIP", "LNG", "MRO", "GAAP", "JKM", "ISF"})

_PLACE_LABELS = frozenset({"GPE", "LOC", "NORP"})
_WORD = re.compile(r"[A-Z0-9][A-Z0-9&.\-]*")


# A research house named before a speech verb may be reporting on something else: "Morgan Stanley Reportedly Says 2027 Will Be
# Increasingly About Returns For AI Adopters" is a story about the AI trade, and "Goldman Sachs downgrades Tesla" is about Tesla,
# which rule_trial_story_then_move then joins to Tesla's move. But "Wells Fargo Expects Lower Net Interest Income" is the bank's own
# news. So the bank is dropped only when the first thing named after the verb is another subject (a company, a market, a year), or the
# verb is one that only ever rates somebody else. With no such sign it stays, as in DENY_CONTEXT: dropping every bank before
# "expects" or "warns" lost the banks their own guidance, job cuts and loan losses (review, 23 Dec 2026).
_BANKS = {"MS": r"morgan stanley", "GS": r"goldman sachs", "JPM": r"jpmorgan(?:\s+chase)?", "BAC": r"bank of america", "WFC": r"wells fargo"}
_RATES_OTHERS = r"(?:initiates?|upgrades?|downgrades?)"
_SPEECH = (r"(?:(?:reportedly|also|now)\s+)?(?P<verb>says?|said|sees|saw|expects?|expected|forecasts?|predicts?|estimates?|"
           r"warns?|warned|notes?|noted|reiterates?|maintains?|" + _RATES_OTHERS + r")\b")
# "Reiterates" and "maintains" are a rating of somebody else, known company or not, unless the bank's own business is what is kept.
_KEEPS = r"(?:reiterates?|maintains?)"
_RATING = re.compile(r"\b(overweight|underweight|equal[- ]weight|outperform|underperform|market perform|neutral|buy|sell|hold|rating|price target|"
                     r"conviction list)\b", re.IGNORECASE)
_OWN_OUTLOOK = re.compile(r"\b(?:outlook|forecast)\b(?!\s+(?:on|for)\b)", re.IGNORECASE)
_BANK_SPEAKS = {t: re.compile(r"\b" + name + r"\s+" + _SPEECH, re.IGNORECASE) for t, name in _BANKS.items()}
# The bank as its own object, or a word for its own results, business or staff.
_OWN_BUSINESS = re.compile(
    r"\b(it|its|he|she|they|their|the (?:bank|firm|lender)|ceo|cfo|chief|chair(?:man|woman)?|profits?|earnings|revenues?|net income|"
    r"(?:net )?interest income|nii|(?:credit|loan|trading) loss(?:es)?|provisions?|fees|dividends?|buybacks?|jobs?|layoffs?|headcount|"
    r"staff|bonus(?:es)?|bankers|branches|deposits|asset cap|stress test|guidance|quarter|expenses|costs|capital|settlement|fine|lawsuit)\b",
    re.IGNORECASE)
_MARKET_SUBJECT = re.compile(
    r"\b(stocks?|shares|equities|bonds?|treasur(?:y|ies)|yields?|markets?|s&p|nasdaq|dow|econom(?:y|ic)|recession|inflation|gdp|tariffs?|"
    r"fed|ecb|boj|rates?|rate cuts?|oil|brent|crude|gold|copper|dollar|yen|euro|bitcoin|crypto|china|europe|japan|investors|consumers?|"
    r"(?:ai|carry|momentum|value|growth) trade|20\d\d (?:will|to|could|may))\b", re.IGNORECASE)


def _bank_is_commentator(headline: str, said: "re.Match[str]", ticker: str) -> bool:
    """Whether a bank that `said` something in `headline` is speaking about another subject rather than itself."""
    verb, rest = said.group("verb").lower(), headline[said.end():]
    if verb in ("said", "expected") and re.match(r"\s+to\b", rest, re.IGNORECASE):
        return False                                    # "Goldman Sachs Said to Plan Job Cuts": others say it of the bank
    if re.fullmatch(_RATES_OTHERS, verb):
        return True
    if re.fullmatch(_KEEPS, verb) and (_RATING.search(rest) or not (_OWN_BUSINESS.search(rest) or _OWN_OUTLOOK.search(rest))):
        return True
    others = [m.start() for n, t in HEADLINE_COMPANIES.items() if t != ticker
              for m in re.finditer(r"\b" + re.escape(n) + r"\b", rest, re.IGNORECASE) if m.group(0)[0].isupper()]
    others += [m.start() for m in _MARKET_SUBJECT.finditer(rest)]
    own = _OWN_BUSINESS.search(rest)
    return bool(others) and (own is None or min(others) < own.start())


def _fold(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[’'`]s?\b", "", str(text or "")).replace("&", " ").upper()).strip()


def refused_spans(text: str, name: str, ticker: str) -> List[Tuple[int, int]]:
    """Where in `text` the name is an ordinary phrase ("price target") or a bank speaking about somebody else, so it names no company."""
    deny = DENY_CONTEXT.get(name.split(" ")[0])
    spans = [d.span() for d in deny.finditer(text.lower())] if deny is not None else []
    if ticker in _BANK_SPEAKS:
        spans += [d.span() for d in _BANK_SPEAKS[ticker].finditer(text) if _bank_is_commentator(text, d, ticker)]
    return spans


def headline_company_tickers(title: str) -> List[str]:
    """Tickers of curated companies named in a headline, in order of first appearance. A name must appear capitalised in the original text
    ("Target" the retailer, not "target" the verb), as a whole word or phrase."""
    text = re.sub(r"[’'`]", "", re.sub(r"[’'`]s\b", "", str(title or "")))
    hits: List[Tuple[int, str]] = []
    for name, ticker in sorted(HEADLINE_COMPANIES.items(), key=lambda kv: -len(kv[0])):
        pattern = r"(?<![A-Za-z0-9])" + r"\s+".join(re.escape(w) for w in name.split(" ")) + r"(?![A-Za-z0-9])"
        spans = refused_spans(text, name, ticker)
        # the first capitalised occurrence that is not inside a deny context ("price target on Target Corp" must find the second one)
        m = next((x for x in re.finditer(pattern, text, flags=re.IGNORECASE)
                  if x.group(0)[0].isupper() and not any(a <= x.start() and x.end() <= b for a, b in spans)), None)
        if m is None:
            continue
        if not any(t == ticker for _, t in hits):
            hits.append((m.start(), ticker))
    return [t for _, t in sorted(hits)]


def is_place_or_agency(name: str) -> bool:
    return _fold(name) in PLACES_AND_AGENCIES


def pick_primary(resolved: Sequence[str], company_tickers: Sequence[str], extracted_tickers: Sequence[str],
                 spacy_entities: Iterable[Tuple[str, str]], source: str) -> Tuple[str, str]:
    """The primary entity's id and its type value ("company", "country", "unknown" or "media_source").

    Order: tickers the collector resolved; companies mapped to a listed issuer; tickers read from the text that are not ordinary words or places; then the first
    named entity, typed by what it is (a place or agency is `country`, never `company`); the source last."""
    for t in resolved:
        if t:
            return str(t).strip().upper(), "company"
    for t in company_tickers:
        if t:
            return str(t).strip().upper(), "company"
    for t in extracted_tickers:
        up = str(t).strip().upper()
        if up and up not in NON_SUBJECT_TOKENS and not is_place_or_agency(up):
            return up, "company"
    for text, label in spacy_entities:
        name = str(text or "").strip()
        if not name or not any(ch.isalnum() for ch in name) or name.replace(".", "").replace(",", "").isdigit() or is_non_company_subject(name) \
                or len(name.split()) > MAX_NAME_WORDS:
            continue                         # an emoji or punctuation run is not an entity (spaCy tagged a money-bag emoji as a place on 21 Nov)
        if label in _PLACE_LABELS or is_place_or_agency(name):
            return name, "country"
        return name.upper(), "unknown"      # upper-cased as the old company typing did, so subject joins on the id string still match
    for t in extracted_tickers:
        if is_place_or_agency(t):
            return str(t).strip().upper(), "country"
    return str(source or "").strip(), "media_source"

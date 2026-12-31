"""
services/enrichment/enrichers/news.py

Handles RSS/news raw events from collector-news.
Runs spaCy NER to extract named entities.
Scores sentiment and anomaly.
"""

import asyncio
import logging
import os
from collections import deque
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import dropped, swallowed
from services.enrichment.company_table_cache import company_table, shadow_table
from services.enrichment.enrichers.ground_truth import ground_truth_event
from datetime import datetime, timezone
from typing import Any, Iterable, List, Mapping, Optional, Tuple
import re
import time
try:
    import spacy
except ImportError:
    spacy = None

from shared.models import NormalizedEvent, EventType, Entity, EntityType, HeadlineStory
from shared.utils.sanctions import headline_sanctions
from shared.utils.subjects import AMBIGUOUS_BARE_WORDS, keep_subject_tokens
from shared.utils.company_table import CompanyTable, companies_in
from shared.utils.entity_primary import headline_company_tickers, pick_primary
from shared.utils.market_entities import strip_wire_tags
from shared.utils.ordinary_names import is_only_a_word
from shared.utils.equities import is_valid_primary_equity, looks_like_a_ticker, confirm_tickers, ALERT_WORDS
from shared.utils.corroboration import CorroborationTracker
from shared.utils.source_scorecard import get_source_scorecard
from services.enrichment.anomaly_scorer import lift_score
from shared.utils.soft_ceiling import soft_ceiling
from shared.utils import score_fixes
from shared.utils.instrument_reach import EXPOSES_PREFIX, quoted_company_tickers
from shared.utils import crypto_topics, developments, headline_facts, named_catalysts
from shared.utils import exchange_flows
from shared.utils.story_memory import StoryMemory
from shared.utils.osint_bridges import crypto_exposure_tags, text_exposure_tags
from shared.utils.headline_mapping import equities, map_headline, mapping_tags, zone_tags
from shared.utils.watchlists import WATCHED_EQUITIES_KEY

# A second, independent source must name a mapped equity within this window
# before it is promoted onto the streamed watchlist.
MAPPED_CORROBORATION_SEC = 6 * 3600

logger = logging.getLogger("enrichment.news")

# Stored whatever they score (the owner's decision, 4 Dec 2026): a calmly worded rate decision moves every instrument. The score is not raised.
ALWAYS_KEPT_SOURCES = frozenset({"fed_press", developments.SOURCE, exchange_flows.SOURCE})
REGISTER_TTL_SEC = 300

COMPANY_SUFFIX_PATTERN = re.compile(
    r"\b(Inc|Corp|Corporation|Co|Company|Ltd|Limited|LLC|PLC|SA|AG|NV|SE|Holdings|Group|"
    r"Technologies|Tech|Therapeutics|Pharmaceuticals|Pharma|Biotech|Capital|Partners|Bank|"
    r"Financial|Motors|Airlines|Energy|Resources|Mining|Semiconductor|Systems|Software|Labs|"
    r"Brands|Enterprises|Stores|Aviation|Maritime)\b",
    re.IGNORECASE
)

GOV_COUNTRY_KEYWORDS = {
    "US", "USA", "UNITED STATES", "CHINA", "RUSSIA", "NATO", "EU", "UN", "UKRAINE", 
    "IRAN", "ISRAEL", "TAIWAN", "FED", "SEC", "TREASURY", "PENTAGON", "KREMLIN", "WHITE HOUSE", "CISA"
}

# Dynamic Stock Ticker & Cashtag Extractor Pattern:
# Matches $NVDA, (AAPL), [TSLA], NASDAQ: MSFT, NYSE: BABA, etc.
RE_TICKER_EXTRACT = re.compile(
    r"(?<![A-Za-z0-9_])\$([A-Z]{1,5})\b|\((?:NASDAQ|NYSE|AMEX|INDEX):\s*([A-Z]{1,5})\)|\b(?:NASDAQ|NYSE|AMEX):\s*([A-Z]{1,5})\b|\(([A-Z]{1,5})\)|\[([A-Z]{1,5})\]",
    re.IGNORECASE
)

def resolve_news_entity_type(name: str, source: str) -> EntityType:
    """Dynamically classifies entity names into EntityType (ticker symbols, corporations, countries, media)."""
    if not name:
        return EntityType.UNKNOWN
    
    clean = str(name or "").strip("$,.():;[]{}'\"").strip()
    if not clean:
        return EntityType.UNKNOWN
    clean_upper = clean.upper()

    # 1. Dynamic Stock Ticker / Equity Instrument Check (e.g. $NVDA, AAPL, TSLA, BTC)
    if is_valid_primary_equity(clean_upper) or (clean.isupper() and 1 <= len(clean) <= 5 and clean.isalpha()):
        return EntityType.COMPANY

    # 2. Corporate Suffix & Industry Keyword Check
    if COMPANY_SUFFIX_PATTERN.search(clean):
        return EntityType.COMPANY

    # 3. Geopolitical & Government / Country Check
    if clean_upper in GOV_COUNTRY_KEYWORDS:
        return EntityType.COUNTRY

    # 4. Media Source Fallback
    src_upper = str(source or "").strip().upper()
    if (src_upper and clean_upper == src_upper) or any(m in clean.lower() for m in ("reuters", "bloomberg", "cnbc", "wsj", "ft", "feed", "news")):
        return EntityType.MEDIA_SOURCE

    return EntityType.COMPANY if (clean[0].isupper() and " " in clean) else EntityType.UNKNOWN

try:
    nlp = spacy.load("en_core_web_sm") if spacy is not None else None
except Exception as e:
    logger.warning(f"Could not load spaCy en_core_web_sm: {e}. Named entity extraction will fall back to empty lists.")
    nlp = None

NEG_PATTERNS = [
    r"\battack(?:s|ed|ing)?\b", r"\bwars?\b", r"\bkill(?:s|ed|ing)?\b", r"\bexplod(?:e|es|ed|ing)?\b", r"\bexplosions?\b",
    r"\bsanction(?:s|ed|ing)?\b", r"\bseiz(?:e|es|ed|ure|ures|uring)?\b", r"\bcrash(?:es|ed|ing)?\b", r"\bdisasters?\b",
    r"\bcollaps(?:e|es|ed|ing)?\b", r"\bcrisis\b", r"\bcrises\b", r"\bthreat(?:s|ened|ening)?\b", r"\bmissiles?\b", r"\bdetain(?:ed|s|ing)?\b",
    r"\bconflicts?\b", r"\bstrik(?:e|es|ing)?\b", r"\bblockad(?:e|es|ed|ing)?\b", r"\barrest(?:ed|s|ing)?\b", r"\bhijack(?:s|ed|ing)?\b",
    r"\bpiracy\b", r"\bbankruptcy\b", r"\bdefault(?:s|ed|ing)?\b", r"\bliquidat(?:e|es|ed|ion|ions)?\b", r"\bplung(?:e|es|ed|ing)?\b",
    r"\brecessions?\b", r"\binflations?\b", r"\bmargin_calls?\b", r"\bdowngrad(?:e|es|ed|ing)?\b", r"\bbearish\b",
    r"\bbreach(?:es|ed|ing)?\b", r"\bransomware\b", r"\bhack(?:s|ed|ing)?\b", r"\bvulnerabilit(?:y|ies)\b", r"\bexploit(?:s|ed|ing)?\b",
    r"\boutages?\b", r"\bmalware\b", r"\bescalat(?:e|es|ed|ion|ions)?\b", r"\binvad(?:e|es|ed)?\b", r"\binvasions?\b",
    r"\bcoups?\b", r"\briot(?:s|ed|ing)?\b", r"\bembargo(?:es|ed)?\b", r"\btensions?\b", r"\bterroris(?:m|t|ts)\b",
    r"\bfrauds?\b", r"\bscam(?:s|med|ming)?\b", r"\bindict(?:ed|s|ment|ments)?\b", r"\blawsuits?\b", r"\bselloffs?\b",
    r"\bpenalt(?:y|ies)\b", r"\brugpulls?\b", r"\bdelist(?:ed|s|ing)?\b", r"\bslump(?:s|ed|ing)?\b", r"\btank(?:ed|s|ing)?\b",
    r"\bunderperform(?:s|ed|ing)?\b", r"\bcapitulat(?:e|es|ed|ion)?\b", r"\bdilution\b", r"\bdeflat(?:e|es|ed|ion)?\b",
    r"\bdiv(?:e|es|ed|ing)?\b", r"\bsink(?:s|ing)?\b", r"\btumbl(?:e|es|ed|ing)?\b", r"\bplummet(?:s|ed|ing)?\b",
    r"\bdrop(?:s|ped|ping)?\b", r"\bfall(?:s|ing)?\b",
    # A refusal: "denied approval" scored as "wins approval", +0.33 (stress harness, 18 Dec 2026).
    r"\bden(?:y|ies|ied|ial|ials)\b", r"\breject(?:s|ed|ing|ion|ions)?\b", r"\brefus(?:e|es|ed|al|ing)\b"
]

POS_PATTERNS = [
    r"\bdeals?\b", r"\bagreements?\b", r"\bpeace\b", r"\bgrowth\b", r"\brecovery\b", r"\bcooperation\b",
    r"\bceasefires?\b", r"\bdiplomatic\b", r"\balliances?\b", r"\btrades?\b", r"\baccords?\b",
    r"\bbullish\b", r"\bmergers?\b", r"\bacquisitions?\b", r"\bprofit(?:s|ed|ing)?\b", r"\bdividends?\b",
    r"\bsurg(?:e|es|ed|ing)?\b", r"\brall(?:y|ies|ied|ying)?\b", r"\bstimulus\b", r"\bbreakouts?\b", r"\bupgrad(?:e|es|ed|ing)?\b",
    r"\btreat(?:y|ies)\b", r"\bnegotiat(?:e|es|ed|ion|ions)?\b", r"\bpartnerships?\b", r"\baids?\b", r"\bpatch(?:ed|es|ing)?\b",
    r"\bsecur(?:e|ed|es|ing)?\b", r"\bresolv(?:e|ed|es|ing)?\b", r"\brescue[ds]?\b", r"\bfunding\b", r"\badoption\b",
    r"\bapprov(?:e|ed|es|al|ing)?\b", r"\bbreakthroughs?\b", r"\bunder-valued\b", r"\bbull-run\b", r"\bsoar(?:s|ed|ing)?\b",
    r"\bjump(?:s|ed|ing)?\b", r"\bbeat(?:s|ing|en)?\b", r"\bclimb(?:s|ed|ing)?\b", r"\bgain(?:s|ed|ing)?\b", r"\brecords?\b"
]

NEG_REGEXES = [re.compile(p, re.IGNORECASE) for p in NEG_PATTERNS]
POS_REGEXES = [re.compile(p, re.IGNORECASE) for p in POS_PATTERNS]

NEGATION_WORDS = {"no", "not", "never", "none", "neither", "nor", "prevent", "avoid", "halt", "stop", "fail", "don't", "can't", "won't",
                  # A refusal reverses what is refused: "denied approval", "fails to win approval" (18 Dec 2026).
                  "fails", "failed", "failing", "deny", "denies", "denied", "reject", "rejects", "rejected", "refuse", "refuses", "refused"}

THREAT_KEYWORDS = {
    # Kinetic / Warfare
    r"\bnuclear\b", r"\binva(sion|de|ded)\b", r"\bmissile\s+strike\b", r"\bassassina(ted|tion)\b",
    r"\bdeclaration\s+of\s+war\b", r"\bweapons?\s+grade\b", r"\bkinetic\s+attack\b",
    # Financial / Macro
    r"\bsovereign\s+default\b", r"\bdefault\s+on\s+(debt|bonds)\b", r"\bsystemic\s+collapse\b",
    # Cyber / Infrastructure
    r"\bcyber\s*war(fare)?\b", r"\bgrid\s+blackout\b", r"\bcritical\s+infrastructure\s+compromise\b"
}
THREAT_REGEXES = [re.compile(p, re.IGNORECASE) for p in THREAT_KEYWORDS]

INFLATION_COST_BURDEN_KEYWORDS = [
    r"\bgasoline\b", r"\bgas\s+price[s]*\b", r"\bfuel\s+price[s]*\b", r"\binflation\b",
    r"\bconsumer\s+price[s]*\b", r"\bcpi\b", r"\bmortgage\s+rate[s]*\b", r"\bcost\s+of\s+living\b"
]
INFLATION_COST_REGEXES = [re.compile(p, re.IGNORECASE) for p in INFLATION_COST_BURDEN_KEYWORDS]

# Cue count at which the polarity is trusted at half its face value.
#
# Two is deliberate: the lexicons below are broad enough that one match is
# routinely incidental ("records", "gains", "secure" appear in headlines with no
# directional content) while two co-occurring cues are usually about the same
# claim.
SENTIMENT_EVIDENCE_HALFWAY = float(os.getenv("NEWS_SENTIMENT_EVIDENCE_HALFWAY", "2"))

# How fast an entity's running sentiment follows the latest headline, and how
# long it is remembered. A single story should move the mean, not replace it.
ENTITY_SENTIMENT_ALPHA = float(os.getenv("NEWS_ENTITY_SENTIMENT_ALPHA", "0.3"))
ENTITY_SENTIMENT_TTL_SEC = int(os.getenv("NEWS_ENTITY_SENTIMENT_TTL_SEC", str(14 * 86400)))


def _sentiment(text: str) -> float:
    t = text.lower()
    is_cost_burden_topic = any(rx.search(t) for rx in INFLATION_COST_REGEXES)
    tokens = re.findall(r'\b\w+\b', t)
    
    neg = 0
    pos = 0
    
    for idx, token in enumerate(tokens):
        is_neg_match = any(rx.match(token) for rx in NEG_REGEXES)
        is_pos_match = any(rx.match(token) for rx in POS_REGEXES)
        
        negated = False
        start_lookback = max(0, idx - 3)
        for j in range(start_lookback, idx):
            if tokens[j] in NEGATION_WORDS or tokens[j].endswith("n't"):
                negated = True
                break
                
        if is_cost_burden_topic and token in {"climb", "climbs", "climbing", "climbed", "surge", "surges", "surging", "surged", "soar", "soars", "soaring", "soared", "jump", "jumps", "jumped", "jumping", "spike", "spikes", "spiked", "spiking", "rise", "rises", "rising", "rose"}:
            if negated:
                pos += 1
            else:
                neg += 1
        elif is_neg_match:
            if negated:
                pos += 1
            else:
                neg += 1
        elif is_pos_match:
            if negated:
                neg += 1
            else:
                pos += 1
                
    total = neg + pos
    if total == 0:
        return 0.0
    # The polarity, shrunk toward neutral by how little evidence there was.
    #
    # This returned `(pos - neg) / total` outright, so a headline containing
    # exactly ONE matched word scored +/-1.000 -- the top of the scale -- and one
    # containing none scored 0.0. The live distribution was the function's own
    # signature rather than anything about the news: of 1,605 headlines in 48
    # hours, 995 sat at 0.00, 351 at -1.00 and 222 at +1.00, with the remainder
    # on small fractions. 573 carried maximal sentiment on the strength of a
    # single keyword.
    #
    # A ratio is the right shape and a ratio of one observation is not a
    # measurement. Weighting by total/(total + k) is the standard shrinkage: one
    # cue reaches a third of the scale, two a half, four two thirds, and the
    # ceiling is approached but never touched -- the same argument as every
    # other bounded score in this platform. Ordering between headlines is
    # preserved; what changes is that a one-word match can no longer outrank a
    # story with five.
    polarity = (pos - neg) / total
    weight = total / (total + SENTIMENT_EVIDENCE_HALFWAY)
    return round(polarity * weight, 3)

FINANCIAL_KEYWORDS = {
    # ── MACRO & MONETARY POLICY ──
    "fed": "macro", "fomc": "macro", "powell": "macro", "interest rates": "macro",
    "inflation": "macro", "cpi": "macro", "ppi": "macro", "gdp": "macro",
    "treasury": "macro", "yield curve": "macro", "recession": "macro", 
    "payrolls": "macro", "unemployment": "macro", "ecb": "macro", "boj": "macro",
    "liquidity": "macro", "stimulus": "macro", "quantitative tightening": "macro",

    # ── CORPORATE & EQUITIES ──
    "earnings": "corporate", "guidance": "corporate", "ipo": "corporate",
    "merger": "corporate", "acquisition": "corporate", "buyback": "corporate",
    "dividend": "corporate", "bankruptcy": "corporate", "chapter 11": "corporate",
    "sec": "regulatory", "insider trading": "regulatory", "antitrust": "regulatory",
    "subpoena": "regulatory", "ftc": "regulatory", "doj": "regulatory",

    # ── ENERGY & COMMODITIES ──
    "opec": "energy", "crude oil": "energy", "brent": "energy", "wti": "energy",
    "natgas": "energy", "lng": "energy", "aramco": "energy", "refinery": "energy",
    "spr": "energy", "strategic petroleum reserve": "energy", "gold": "metals",
    "copper": "metals", "uranium": "metals", "agriculture": "commodities",

    # ── GEOPOLITICAL & DEFENSE ──
    "pentagon": "defense", "nato": "geopolitical", "sanctions": "geopolitical",
    "embargo": "geopolitical", "tariff": "macro", "taiwan strait": "geopolitical",
    "south china sea": "geopolitical", "kremlin": "geopolitical", "idf": "defense",
    "houthis": "geopolitical", "red sea": "geopolitical", "defense contract": "defense",
    "missile": "defense", "drone strike": "defense", "dod": "defense", "hormuz": "geopolitical", 
    "iran nuclear": "geopolitical", "nuclear test": "geopolitical",

    # ── TECH & SEMICONDUCTORS ──
    "semiconductor": "tech", "artificial intelligence": "tech", "ai": "tech",
    "chip foundry": "tech", "gpu": "tech", "data center": "tech", 
    "export controls": "geopolitical", "tsmc": "tech", "asml": "tech",

    # ── LOGISTICS, MARITIME & AVIATION ──
    "supply chain": "logistics", "suez": "maritime", "panama canal": "maritime",
    "baltic dry": "logistics", "freight": "logistics", "port strike": "logistics",
    "faa": "aviation", "grounding": "aviation", "airspace": "aviation",

    # ── CRYPTO & DEFI ──
    "crypto": "crypto", "bitcoin": "crypto", "ethereum": "crypto", "etf": "crypto",
    "binance": "crypto", "coinbase": "crypto", "stablecoin": "crypto", 
    "tether": "crypto", "defi": "crypto", "halving": "crypto", "airdrop": "crypto",

    # ── CYBERSECURITY ──
    "ransomware": "cyber", "data breach": "cyber", "ddos": "cyber", 
    "zero-day": "cyber", "cisa": "cyber", "apt": "cyber", "malware": "cyber"
}

_FINANCIAL_KEYWORD_PATTERNS = [
    (re.compile(rf"\b{re.escape(kw)}\b", re.IGNORECASE), category)
    for kw, category in FINANCIAL_KEYWORDS.items()
]


def _named_in(words: str, table: Optional[CompanyTable]) -> List[str]:
    """The listed companies a few words of a headline name, by the reader in use."""
    return headline_company_tickers(words) if table is None else [t for t, _ in companies_in(words, table)]


class NewsEnricher:

    def __init__(self, scorer, redis_client, graph_writer):
        self.scorer = scorer
        self.redis = redis_client
        self.graph = graph_writer
        # Answers "is anyone else reporting this", which nothing asked before.
        # Held per-process rather than in Redis: it is a sliding window of token
        # sets consulted on every news event, and a round trip per comparison
        # would cost more than the comparison. A restart loses the window, which
        # costs at most one window's corroboration history.
        self._corroboration = CorroborationTracker()
        self._memory = StoryMemory()
        self._corroboration_updates: deque = deque(maxlen=2000)      # drained after each batch is stored

    async def _register(self) -> dict:
        """The developments register, read at most every few minutes."""
        read_at, register = getattr(self, "_developments", (0.0, {}))
        if time.monotonic() - read_at > REGISTER_TTL_SEC and self.redis:
            try:
                register = developments.parse(await getattr(self.redis, "raw", self.redis).get(developments.REGISTER_KEY))
            except Exception as exc:
                swallowed("enrichment.news.developments", exc, logger)
            self._developments = (time.monotonic(), register)
        return register

    async def enrich(self, raw) -> Optional[NormalizedEvent]:
        p     = raw.raw_payload
        if p.get("is_ground_truth") is True:
            # A sensor or registry reading, not a story: it keeps its own fields and is never read as a headline.
            return ground_truth_event(raw)
        title = (p.get("title") or "").strip()
        if not title:
            return None

        summary     = (p.get("summary") or "")[:1000]
        url         = p.get("url", "")
        
        source_name = getattr(raw, "source", None) or p.get("source") or ""
        if source_name and self.redis:
            try:
                card = await get_source_scorecard(self.redis, source_name)
                reliability = card.reliability_weight
            except Exception as e:
                logger.debug(f"Failed to fetch scorecard for {source_name}: {e}")
                reliability = float(p.get("reliability", 0.8))
        else:
            reliability = float(p.get("reliability", 0.8))

        combined_text = f"{title} {summary}"
        # Names are read without a wire tag at the front ("(2nd LD)" was read as the name "LD"); the headline keeps it.
        name_text = f"{strip_wire_tags(title)} {summary}"

        sentiment = _sentiment(combined_text[:200])

        tags = list(p.get("tags", []))
        tags.append(p.get("category", "news"))

        for pat, category in _FINANCIAL_KEYWORD_PATTERNS:
            if pat.search(combined_text):
                if category not in tags:
                    tags.append(category)
                    
        # SANCTIONS CHECK: a listed organisation, or a sanctioned country in a story about sanctions
        ofac_hits = headline_sanctions(combined_text)
        if ofac_hits:
            tags.append("sanctioned_ofac_mention")
            tags.extend(ofac_hits)

        # Headlines about a followed development join what it affects.
        tags.extend(developments.recognise(await self._register(), title))

        # Extract named entities using spaCy
        # 1. Dynamic Stock Ticker & Cashtag Extractor ($NVDA, (AAPL), [TSLA], NASDAQ: MSFT)
        extracted_tickers = []
        for groups in RE_TICKER_EXTRACT.findall(name_text[:600]):
            for candidate in groups:
                if candidate:
                    clean_t = candidate.strip("$,.():;[]{}'\"").upper()
                    if looks_like_a_ticker(clean_t):
                        extracted_tickers.append(clean_t)

        # 2. Standalone word equity check for major tickers
        # Case is the discriminator, and .upper() destroys it before the check.
        #
        # Membership in the live universe removes THE and AND, and cannot remove
        # HONG, KONG, AMID, WAR, TIME, YEAR or SAY -- every one of those is a
        # genuinely listed symbol and also an ordinary English word. Measured
        # over 1,200 headlines, those homographs were the top "tickers" the news
        # produced: AI 60, WAR 51, HONG 46, TIME 45, SAY 44, from "Hong Kong",
        # "amid", "next year".
        #
        # A real mention is written AAPL, not Aapl. Requiring the token to be
        # upper-case *as it appeared* keeps NVDA and AI while dropping the prose,
        # and the cashtag path above still catches $aapl and (NASDAQ: msft)
        # regardless of case. Single letters are excluded: a lone capital in
        # prose is an initial far more often than it is Agilent.
        letters = [ch for ch in combined_text[:400] if ch.isalpha()]
        # In a headline written in capitals, case carries no information, so ERA and END are only words.
        shouting = len(letters) >= 12 and sum(ch.isupper() for ch in letters) / len(letters) > 0.7
        for word in ([] if shouting else combined_text[:400].split()):
            token = word.strip("$,.():;[]{}'\"")
            if not token.isupper() or len(token) < 2:
                continue
            clean_word = token.upper()
            if clean_word not in AMBIGUOUS_BARE_WORDS and len(clean_word) <= 5 and clean_word.isalpha() and looks_like_a_ticker(clean_word):
                extracted_tickers.append(clean_word)

        # Bare words that are never a subject ("AI", "EPS", "IPO") are dropped unless written as a cashtag ($AI): layer audit 2.1.
        extracted_tickers = keep_subject_tokens(extracted_tickers, {w.strip(",.():;[]{}'\"")[1:] for w in combined_text[:400].split() if w.startswith("$")})

        # Confirmed against the live universe before anything downstream sees
        # them. The shape test above is a denylist and lets ZZZZZ through; the
        # 11,821-symbol set is the allowlist. One round trip for the handful of
        # survivors, not one per word.
        #
        # This column and `tags` are read by the scenario tracker's array
        # matching and counted by the anomaly scorer -- `entity_boost` is
        # len(named_entities) * per_entity -- so an unlisted token here does not
        # merely look untidy, it raises the score of a headline for containing
        # more ordinary English. Measured before this: the most frequently
        # "named entities" in 48 hours of news were THE (1,098), TO (891),
        # IN (813), OF (806), A (742) and AND (738).
        extracted_tickers = await confirm_tickers(extracted_tickers, self.redis)

        # 3. spaCy Named Entity Recognition
        named_entities = list(dict.fromkeys(extracted_tickers))
        org_names: List[str] = []
        spacy_entities: List[Tuple[str, str]] = []
        if nlp:
            try:
                doc = await asyncio.to_thread(nlp, name_text[:500])
                for ent in doc.ents:
                    if ent.text.strip(" .:!$").upper() in ALERT_WORDS or ent.text.strip(" .:!") in AMBIGUOUS_BARE_WORDS:
                        continue
                    if ent.label_ in ("ORG", "GPE", "PERSON", "LOC", "PRODUCT"):
                        named_entities.append(ent.text)
                        spacy_entities.append((ent.text, ent.label_))
                    if ent.label_ == "ORG":
                        org_names.append(ent.text)
            except Exception as e:
                logger.debug(f"spaCy NER extraction failed: {e}")

        # Company names, to the tickers this platform quotes. Ahead of spaCy's
        # spellings, because a ticker is the identity the rest of the platform
        # joins on: "Nvidia Hits Record High" had the primary entity "AI".
        table = await company_table(self.redis)
        if table is None:
            company_tickers = await quoted_company_tickers(org_names, self.redis)
            headline_tickers = headline_company_tickers(title)
        else:
            # NEWS_COMPANY_TABLE=1: one generated table in place of the two readers above.
            named = companies_in(title, table)
            company_tickers, headline_tickers = [t for t, _ in named], []
            # "GE Vernova" is not also GE: a symbol that is one word of a longer name was not named itself.
            part_of_name = {w.upper() for _, words in named if " " in words for w in words.split()} - set(company_tickers)
            extracted_tickers = [t for t in extracted_tickers if t not in part_of_name]
            named_entities = [n for n in named_entities if n not in part_of_name]
        company_tickers = [t for t in company_tickers if not is_only_a_word(t, combined_text)]
        if company_tickers:
            named_entities = company_tickers + [n for n in named_entities if n not in company_tickers]
            tags.append("named_company")
        tags.extend(f"{EXPOSES_PREFIX}{t}" for t in company_tickers)
        tags.extend(text_exposure_tags(combined_text))
        # A rating change, a stake or a strike: rule_trial_story_then_move joins it to the stock's 5-8% move (17 Dec 2026, N5).
        tags.extend(named_catalysts.tags(title))
        # Crypto news names its coin, so it joins the coin's own transfers and big moves.
        topics = crypto_topics.topic_tags(title)
        if topics:
            tags.extend(topics + crypto_exposure_tags("BTC"))

        # Sectors, country markets and conflict zones the title is about, each
        # an `exposes:` tag plus a `sector:` / `country:` / `zone:` tag naming
        # why. The title only: summaries mention far more than they are about.
        affected = map_headline(title)
        tags.extend(mapping_tags(affected))
        tags.extend(zone_tags(title))
        await self._promote_corroborated(equities(affected), source_name)
        
        # Subjects the collector already resolved, ahead of anything spaCy can
        # infer from a title.
        #
        # `collector-macro/regulatory.py` reads the Federal Register and
        # resolves `affected_tickers` for each rule it finds -- the one field
        # that makes a regulatory action tradeable. Nothing read it. An export
        # control naming semiconductor equipment arrived with AMAT, LRCX and
        # KLAC already attached, and the enricher discarded them and extracted
        # "Bureau of Industry and Security" from the headline instead.
        #
        # First, because the subject join compares identity tokens and a
        # resolved ticker is the strongest identity a news event can carry.
        resolved = [
            str(t).strip().upper()
            for t in (p.get("affected_tickers") or [])
            if t and str(t).strip()
        ]
        if resolved:
            named_entities = resolved + named_entities
            tags.append("resolved_tickers")

        # Where it was posted, and by whom.
        #
        # The social collector emits `subreddit` or `channel` and `author` on
        # every primary_social item, and the enricher read neither. That is the
        # difference between one subreddit shouting and three independently
        # discussing the same name -- which is the whole content of a
        # coordinated-push signal, and the only thing that makes the social
        # half of this feed worth more than its loudest thread.
        #
        # Carried as tags rather than folded into `source`: a venue is not a
        # collector, and `source` is what the scorecards, the freshness monitor
        # and the unrouted-source counter all key on. Whether independent
        # corroboration should count venues as well as feeds is a scoring
        # decision, and it is recorded in tests/test_social_venue_is_carried.py
        # rather than made here as one change among eight.
        venue = p.get("subreddit") or p.get("channel")
        if venue:
            tags.append(f"venue:{str(venue).strip().lower()}")
        author = p.get("author")
        if author:
            tags.append(f"author:{str(author).strip().lower()}")

        unique_entities = list(dict.fromkeys(named_entities))
        # A name read out of a headline is not a platform tag: one shaped like `exposes:XYZ` or `zone:...` would be trusted by the rules.
        tags.extend(e for e in unique_entities if ":" not in e)
            
        # ── Anomaly Scoring: First Story Detection (TDT novelty) + Dynamic Multi-Signal Context ──
        anomaly, semantic_tags = await self.scorer.score_news(
            unique_entities, sentiment, reliability,
            headline=title, summary=summary, story_id=str(raw.event_id),
        )

        # Hawkes cross-domain intensity excitation boost
        if hasattr(self.scorer, "get_hawkes_intensity"):
            hawkes_ratio = self.scorer.get_hawkes_intensity("news")
            if hawkes_ratio and isinstance(hawkes_ratio, (int, float)) and hawkes_ratio > 1.2:
                hawkes_boost = min(0.15, (hawkes_ratio - 1.0) * 0.05)
                # Headroom lift, as everywhere else. The 0.15 cap and the 1.2
                # trigger are this domain's own; how the boost lands is not.
                anomaly = lift_score(anomaly, hawkes_boost)

        if ofac_hits:
            # Deliberately a floor and not a lift. A sanctions match is a
            # categorical fact about the subject, not evidence to be weighed
            # against the detector's opinion, so it sets a minimum rather than
            # taking a share of the headroom. This is the domain-specific half
            # of the split: the composition rule above is shared, this is not.
            # Bounded below certainty. A sanctions match is a categorical fact
            # about the subject and rightly sets a floor -- but any anomaly at
            # or above 0.60 then landed on exactly 1.0, and twelve headlines did
            # on 4 September. Nothing in this platform should publish certainty;
            # the floor stays, the ceiling joins every other detector's.
            anomaly = soft_ceiling(max(0.85, anomaly + 0.40))

        threat_hits = {rx.pattern for rx in THREAT_REGEXES if rx.search(combined_text)}
        is_threat = bool(threat_hits)
        # THREAT_CIVIL_NUCLEAR_FIX (default off): a civil power-industry story whose only match is the word "nuclear" is not a threat.
        if is_threat and score_fixes.nuclear_fix_enabled() and score_fixes.civil_nuclear_only(combined_text, threat_hits):
            is_threat = False
        if is_threat:
            # The same bound as the sanctions floor three lines above.
            #
            # That one was corrected to FALLBACK_MAX_SCORE and this identical
            # adjacent branch was missed, so any headline matching a threat
            # regex with an anomaly at or above 0.65 landed on exactly 1.000 --
            # and it runs after the sanctions floor, overwriting it. Nine
            # headlines were sitting at certainty, all of them Iran/UN Security
            # Council wire copy matching both branches.
            anomaly = soft_ceiling(max(0.80, anomaly + 0.35))

        if source_name in (developments.SOURCE, exchange_flows.SOURCE):
            anomaly = max(anomaly, 0.6)          # published only when already judged worth it: a followed change, or an unusual day of flows

        anomaly = round(anomaly, 3)

        # Record in Hawkes tracker for cross-domain excitation
        if anomaly >= 0.5:
            self.scorer.record_hawkes_event("news")

        tags.extend(semantic_tags)

        # Before the floor. A second outlet's report of a known story scores as a repeat and is dropped below, and that report is the
        # corroboration: observed only for stories that were kept, 0 of 10 stories run by three outlets counted a second one (24 Dec 2026).
        facts, tone = headline_facts.read(title, lambda who: next(iter(_named_in(who, table)), None))
        numbers = headline_facts.numbers_in(title)
        # Before the report is counted: from there to mark_stored nothing may wait, or a second outlet read meanwhile is lost to this row.
        story = await self._story(title, facts, numbers, tone, company_tickers + headline_tickers + extracted_tickers, table)
        published = raw.occurred_at.timestamp() if getattr(raw, "occurred_at", None) else time.time()
        memory = self._memory.look(str(raw.event_id), title, min(published, time.time()), facts, numbers)
        if memory is not None:
            story = story or HeadlineStory()
            story.memory = memory
        support = self._corroboration.observe(
            f"{title} {summary}".strip(),
            source=str(raw.source or "unknown"),
            reliability=reliability,
            # When the story was filed, not when the poller reached it.
            # Headlines arrive a mean of 2h50m after publication and up to
            # 11.5 hours, so an arrival-keyed window measured this
            # platform's cadence rather than the world's.
            published_at=(
                raw.occurred_at.timestamp()
                if getattr(raw, "occurred_at", None) else None
            ),
            story_id=str(raw.event_id),
            title=title, facts=facts, numbers=numbers,
        )
        self._corroboration_updates.extend(self._corroboration.outdated_rows(str(raw.event_id)))

        if anomaly < 0.35 and source_name not in ALWAYS_KEPT_SOURCES:
            # Counted per feed: Federal Reserve releases of 24 Nov to 1 Dec 2026 were collected and left no row, with nothing saying why.
            dropped("enrichment.news.below_score_floor", f"score {anomaly} is under 0.35", logger,
                    detail=str(source_name), variant=str(source_name))
            return None

        logger.info(
            f"📰 ENRICHED NEWS | Anomaly: {anomaly:.3f} | Sentiment: {sentiment:.2f} | "
            f"Reliability: {reliability:.2f} | Threat: {is_threat} | OFAC: {bool(ofac_hits)} | "
            f"{title[:65]}..."
        )

        # No graph proposal from here.
        #
        # Every headline scoring 0.5 or more merged one constant node,
        # "High_Impact_News", with no edge to the headline or to anything it
        # named -- so each write overwrote the last headline's confidence on a
        # node nothing could reach. NewsEvent is not a canonical label either,
        # so the live graph held two of them, one NewsEvent and one Entity,
        # both at degree 0, rewritten about five times an hour through the
        # supervisor. The entities a headline names reach the graph through the
        # knowledge graph engine's extraction, which is where relationships
        # come from.

        primary_name = unique_entities[0] if unique_entities else raw.source
        entity_type = resolve_news_entity_type(primary_name, raw.source)
        if os.getenv("NEWS_PRIMARY_V2", "1") == "1":
            # P7 (owner-approved 21 Nov 2026): a company only when it maps to a listed issuer; places and agencies are `country`. On by
            # default since 18 Dec 2026, as it has run live: off by default, a container started without the setting typed "the US
            # dollar" as a company called US (stress harness). NEWS_PRIMARY_V2=0 restores the old typing.
            primary_name, kind = pick_primary(resolved, list(company_tickers), list(extracted_tickers) + headline_tickers, spacy_entities, raw.source)
            entity_type = {"company": EntityType.COMPANY, "country": EntityType.COUNTRY, "media_source": EntityType.MEDIA_SOURCE}.get(kind, EntityType.UNKNOWN)
        entity = Entity(
            id=primary_name,
            type=entity_type,
            name=primary_name
        )

        source_type = p.get("source_type") or ("primary_social" if getattr(raw, "source", "") in ("telegram", "reddit", "twitter", "social") else "wire")
        tags.append(f"source_type:{source_type}")

        event_type = EventType.SOCIAL_SIGNAL if source_type == "primary_social" else EventType.HEADLINE

        # The rolling per-entity sentiment the scorer has always read.
        #
        # `anomaly_scorer` looks up `sentinel:semantic_sentiment:{entity}` for
        # every named entity, at two sites, and contributes `abs(val) * 0.1` to
        # the score. Nothing in the tree had ever written that key -- zero of
        # them existed -- so the term was structurally always zero and the
        # "semantic" half of the news score did nothing.
        #
        # Written here because this is the only place that holds both a
        # sentiment and the entities it is about. An EMA rather than the latest
        # value: one alarming headline about a company is not that company's
        # standing sentiment, and the scorer's own `abs(val)` reading treats the
        # magnitude as conviction.
        safe_create_task(
            self._record_entity_sentiment(unique_entities, sentiment),
            name="news-entity-sentiment",
        )

        event = NormalizedEvent(
            event_id=raw.event_id, trace_id=raw.trace_id,
            type=event_type,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=reliability,
            primary_entity=entity,
            headline=title,
            summary=summary,
            url=url,
            tags=tags,
            named_entities=unique_entities,
            sentiment=sentiment,
            anomaly_score=anomaly,
            # Distinct from source_reliability above: that is this outlet's
            # historical record, this is whether the claim itself has independent
            # support right now. Four outlets running the same wire copy score as
            # one, so syndication cannot masquerade as consensus.
            corroboration=support.to_dict(),
            story_id=support.story_id or str(raw.event_id),
            story=story,
        )
        self._corroboration.mark_stored(str(raw.event_id), event.occurred_at, support.independent_sources, len(support.disputed_by))
        self._memory.mark_stored(str(raw.event_id))
        return event

    async def _story(self, title: str, facts: list, numbers: list, tone: Optional[int], today: List[str], table) -> Optional[HeadlineStory]:
        """What the headline states, for the row. Where the name table is not in use, also what it would have answered, if that differs."""
        check = None
        shadow = await shadow_table(self.redis) if table is None else None
        if shadow is not None:
            would = list(dict.fromkeys(t for t, _ in companies_in(title, shadow)))
            if set(would) != set(today):
                check = {"today": list(dict.fromkeys(today)), "table": would}
        if not (facts or numbers or tone is not None or check):
            return None
        return HeadlineStory(facts=facts, numbers=numbers, tone=tone, company_check=check)

    def restore_stories(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Reads the window's stored headlines back after a restart (shared/utils/corroboration.py, restore)."""
        return self._corroboration.restore(rows)

    def restore_memory(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Remembers the stored headlines of the last days again (shared/utils/story_memory.py), oldest first."""
        for row in rows:
            self._memory.add(str(row["event_id"]), str(row["headline"]), row["occurred_at"].timestamp(), row.get("thread_id"))
        return len(self._memory)

    def take_corroboration_updates(self) -> List[Tuple[str, datetime, dict]]:
        """Stored stories a later report has supported since the last call: (event id, occurred_at, assessment)."""
        taken = list(self._corroboration_updates)
        self._corroboration_updates.clear()
        return taken

    async def _promote_corroborated(self, symbols: List[str], source: str) -> None:
        """Track a mapped equity once two different sources have named it.

        A mapping only joins to a price move if the market collector streams
        the ticker, and its subscription slots are scarce. Requiring a second,
        independent source within six hours keeps one noisy feed from filling
        them, and puts the slot where the news is converging.
        """
        if not self.redis or not symbols or not source:
            return
        raw = getattr(self.redis, "raw", self.redis)
        try:
            for sym in symbols[:6]:
                key = f"sentinel:news:mapped_sources:{sym}"
                await raw.sadd(key, source)
                await raw.expire(key, MAPPED_CORROBORATION_SEC)
                if await raw.scard(key) >= 2:
                    await raw.zadd(WATCHED_EQUITIES_KEY, {sym: time.time()})
        except Exception as exc:
            swallowed("enrichment.news.promote_corroborated", exc, logger)

    async def _record_entity_sentiment(self, entities: list, sentiment: float) -> None:
        """Fold this headline's sentiment into each named entity's running mean.

        Bounded to [-1, 1] like its input, expiring so a company is judged on
        recent coverage rather than on everything ever written about it.
        """
        if not entities or not self.redis or getattr(self.redis, "raw", None) is None:
            return
        try:
            value = float(sentiment)
        except (TypeError, ValueError):
            return
        if value != value:                                  # NaN
            return
        raw_redis = self.redis.raw
        try:
            pipe = raw_redis.pipeline()
            keys = [f"sentinel:semantic_sentiment:{str(e).lower()}" for e in entities[:12]]
            for k in keys:
                pipe.get(k)
            prior = await pipe.execute()

            pipe = raw_redis.pipeline()
            for k, was in zip(keys, prior):
                try:
                    previous = float(was) if was is not None else None
                except (TypeError, ValueError):
                    previous = None
                blended = (
                    value if previous is None
                    else (ENTITY_SENTIMENT_ALPHA * value
                          + (1.0 - ENTITY_SENTIMENT_ALPHA) * previous)
                )
                blended = max(-1.0, min(1.0, blended))
                pipe.set(k, f"{blended:.4f}", ex=ENTITY_SENTIMENT_TTL_SEC)
            await pipe.execute()
        except Exception as _exc:
            swallowed("enrichment.enrichers.news._record_entity_sentiment", _exc, logger)

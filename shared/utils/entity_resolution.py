"""
shared/utils/entity_resolution.py

One real-world subject, one node.

graph_node_id settles how an *identifier* is spelled -- it is what stopped the
same wallet existing under 0X... and 0x.... It says nothing about identity: to
it, "Gazprom", "PJSC Gazprom" and "Gazprom PJSC" are three different subjects,
and the graph holds three nodes for one company.

That fragmentation is not cosmetic. Three things in this platform key on entity
identity and all three are weakened by it:

  - The consensus engine fuses bulletins *by entity*. Two agents looking at the
    same company under two spellings cannot corroborate or contradict each
    other, which is one reason sixteen of seventeen live signals carried
    contributing_agents: 1.
  - Centrality is a node's degree. An entity split across three nodes has its
    degree split too, and the correlation tier that reads centrality reads a
    third of the truth.
  - The pattern library and the correlation store both retrieve by entity, so a
    precedent filed under one spelling is invisible to a query using another.

The resolution here is deliberately conservative, in this order:

  1. An explicit alias, if one has been recorded. Nothing beats being told.
  2. A ticker, if the string is one and it validates. Tickers are already
     canonical and the platform has a validator for them.
  3. Structural normalisation: strip legal-form suffixes, punctuation and
     casing. "PJSC Gazprom" and "Gazprom, PJSC" both fold to GAZPROM.

What it deliberately does not do is fuzzy-match names. "Delta Air Lines" and
"Delta Apparel" are four characters apart and merging them would be worse than
the fragmentation this fixes: a wrong merge is unrecoverable downstream, where a
missed merge is merely a smaller graph. Fuzzy candidates are surfaced through
suggest_merges() for a human to confirm, and never applied automatically.
"""

import asyncio
import html
import json
import logging
import os
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("shared.entity_resolution")

# Recorded aliases: an arbitrary spelling to the canonical key it resolves to.
ALIAS_KEY = "sentinel:entities:alias"


async def load_aliases(raw: Any) -> Dict[str, str]:
    """The SEC name table {NAME: TICKER}; empty when it cannot be read, which leaves the listed names."""
    try:
        stored = await raw.hgetall(ALIAS_KEY) or {}
    except Exception as e:
        swallowed("utils.entity_resolution.load_aliases", e, logger)
        return {}
    return {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in stored.items()}
# Who asserted each merge, how sure, and when -- so a wrong link is
# traceable to the decision that made it.
ALIAS_PROVENANCE_KEY = "sentinel:entities:alias_provenance"

# The display name last seen for a canonical key, so resolving does not cost the
# readable form. The graph stores the canonical id; people read the name.
DISPLAY_KEY = "sentinel:entities:display"

# Merge candidates awaiting human confirmation, and the ones a human refused.
# A refusal is as much a fact as a confirmation and has to survive, or the same
# candidate is proposed forever.
MERGE_CANDIDATE_KEY = "sentinel:entities:merge_candidates"
MERGE_REJECTED_KEY = "sentinel:entities:merge_rejected"

# Legal-form suffixes and prefixes, which carry no identity. Ordered longest
# first so "PUBLIC JOINT STOCK COMPANY" strips before "COMPANY".
_LEGAL_FORMS = [
    # Spelled-out forms first: filings from German, French, Dutch, Japanese and
    # Spanish registries write these in full where their tickers abbreviate.
    "PUBLIC JOINT STOCK COMPANY",
    "AKTIENGESELLSCHAFT",
    "KABUSHIKI KAISHA",
    "NAAMLOZE VENNOOTSCHAP",
    "SOCIETE ANONYME",
    "SOCIEDAD ANONIMA",
    "AKTIEBOLAG",
    "LIMITED",
    "JOINT STOCK COMPANY",
    "PUBLIC LIMITED COMPANY",
    "LIMITED LIABILITY COMPANY",
    "INCORPORATED",
    "CORPORATION",
    "COMPANY",
    "HOLDINGS",
    "HOLDING",
    "GROUP",
    "PJSC", "OJSC", "ZAO", "OAO", "JSC",
    "PLC", "LLC", "LTD", "INC", "CORP", "CO",
    "GMBH", "AG", "NV", "BV", "SA", "SE", "SPA", "SRL", "AB", "AS", "OY",
    "PTE", "PTY", "SDN BHD", "BHD", "KK", "KGAA",
    "TRUST", "FUND", "PARTNERS", "LP", "LLP",
    "PAO", "AO", "OOO", "S A", "A S", "B V", "N V", "A G", "P L C", "L L C",
]

# Unicode transliteration map for scripts and ligatures that NFKD decomposition
# alone does not fold cleanly into ASCII Latin letters (Cyrillic, Nordic, German).
_TRANSLIT_TABLE = str.maketrans({
    "ß": "SS", "ẞ": "SS",
    "Æ": "AE", "æ": "AE", "Œ": "OE", "œ": "OE",
    "Ø": "O", "ø": "O", "Ł": "L", "ł": "L", "Đ": "D", "đ": "D", "Þ": "TH", "þ": "TH",
    # Cyrillic (GOST / BGN-friendly ASCII folding)
    "А": "A", "Б": "B", "В": "V", "Г": "G", "Д": "D", "Е": "E", "Ё": "E",
    "Ж": "ZH", "З": "Z", "И": "I", "Й": "Y", "К": "K", "Л": "L", "М": "M",
    "Н": "N", "О": "O", "П": "P", "Р": "R", "С": "S", "Т": "T", "У": "U",
    "Ф": "F", "Х": "KH", "Ц": "TS", "Ч": "CH", "Ш": "SH", "Щ": "SHCH",
    "Ъ": "", "Ы": "Y", "Ь": "", "Э": "E", "Ю": "YU", "Я": "YA",
    "І": "I", "Ї": "YI", "Є": "YE", "Ґ": "G",
})


def transliterate_unicode(raw: Any) -> str:
    """Fold diacritics, ligatures, and Cyrillic letters deterministically to ASCII uppercase."""
    if raw is None:
        return ""
    text = str(raw).strip().upper().translate(_TRANSLIT_TABLE)
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))

# Words that are not identity but appear inside names often enough to matter.
_NOISE_TOKENS = {"THE", "AND", "OF"}

_PUNCT = re.compile(r"[^A-Z0-9 ]+")
# Yahoo-style futures (CL=F) and FX (EURUSD=X) symbols.
_CONTRACT_SYMBOL = re.compile(r"^[A-Z0-9]{1,8}=[FX]$")
# Trailing possessive, in the straight and typographic forms news feeds
# actually emit. Anchored to a word boundary so "IT'S" style contractions
# inside a longer token are untouched.
_POSSESSIVE = re.compile(r"['’ʼ]S\b")
_WS = re.compile(r"\s+")
_TICKERISH = re.compile(r"^[A-Z]{1,5}([.\-][A-Z]{1,2})?$")


# Words that cannot stand alone as a company's identity.
#
# A fold landing on one of these has not identified a company, it has described
# an industry -- and two different companies described the same way would then
# share a canonical key and be merged everywhere at once.
# Shortest leading legal form that may be stripped. Below this the token is
# more often part of the name than a form attached to it.
MIN_LEADING_FORM_LEN = 3

_GENERIC_FOLDS = frozenset({
    "RECYCLING", "ARCHITECTS", "AUTOMOTIVE", "HOLDINGS", "HOLDING", "PARTNERS",
    "CAPITAL", "VENTURES", "INTERNATIONAL", "GLOBAL", "NATIONAL", "AMERICAN",
    "GENERAL", "STANDARD", "UNITED", "FIRST", "PACIFIC", "ATLANTIC", "CENTRAL",
    "MANAGEMENT", "INVESTMENTS", "INVESTMENT", "PROPERTIES", "RESOURCES",
    "INDUSTRIES", "TECHNOLOGIES", "TECHNOLOGY", "SYSTEMS", "SOLUTIONS",
    "SERVICES", "ENTERPRISES", "ASSOCIATES", "CONSULTING", "ENERGY", "MEDIA",
    "FINANCIAL", "BANCORP", "PHARMA", "BIOSCIENCES", "MOTORS", "AIRLINES",
})


def _is_usable_fold(text: str) -> bool:
    """Whether a folded name still identifies a particular company."""
    if not text:
        return False
    tokens = text.split()
    if not tokens:
        return False
    if len(tokens) == 1:
        only = tokens[0]
        # A single token that is a legal form, a generic industry word, or too
        # short to be a name identifies nothing.
        if only in _LEGAL_FORMS or only in _GENERIC_FOLDS or len(only) < 2:
            return False
    return True


def normalize_name(raw: Any) -> str:
    """The structural core of a name, with legal form and punctuation removed.

    Deterministic and side-effect free: the same string always folds the same
    way, which is what lets two services agree without consulting a store.

        "PJSC Gazprom"      -> "GAZPROM"
        "Gazprom, PJSC"     -> "GAZPROM"
        "Apple Inc."        -> "APPLE"
        "The Kroger Co."    -> "KROGER"
    """
    if raw is None:
        return ""
    text = transliterate_unicode(raw)
    if not text:
        return ""

    # Possessives, before punctuation becomes whitespace.
    #
    # _PUNCT replaces every non-alphanumeric with a space, so "Boris Johnson's"
    # became "BORIS JOHNSON S" -- a second entity for every subject a headline
    # mentions possessively. Live merge candidates showed it plainly:
    # BORIS JOHNSON ~ BORIS JOHNSON S, DONALD TRUMP JR ~ DONALD TRUMP JR S,
    # ANTHONY JOSHUA ~ ANTHONY JOSHUA S. News writes about people in the
    # possessive constantly, so this split a large share of the person entities
    # the news path produces.
    text = _POSSESSIVE.sub("", text)

    text = _PUNCT.sub(" ", text)
    text = _WS.sub(" ", text).strip()

    # Strip legal forms wherever they sit -- Russian and Chinese filings lead
    # with them, Anglophone ones trail -- but never down to a name that no
    # longer identifies anybody.
    #
    # Stripping leading forms unconditionally destroys companies whose names
    # begin with those letters, and the residue is generic, which turns a
    # cosmetic error into a merge. Measured on the previous version:
    # "SA Recycling" and "AB Recycling" both folded to RECYCLING; "AG Growth
    # International" and "SA Growth International" both to GROWTH
    # INTERNATIONAL; "CO Architects" and "AB Architects" both to ARCHITECTS.
    # AG Growth International is a real listed company whose own name is "AG".
    # And "Holding AG" folded to AG -- the loop stripped HOLDING from the front
    # and left the legal form standing as the identifier.
    #
    # Two guards. A strip is rejected if it would leave nothing, a single
    # generic word, or a token that is itself a legal form; and leading strips
    # additionally require that more than one token survives, since a leading
    # form is far more often part of the name than a trailing one is.
    changed = True
    while changed:
        changed = False
        for form in _LEGAL_FORMS:
            if text.endswith(" " + form) and len(text) > len(form) + 1:
                candidate = text[: -len(form)].strip()
                if _is_usable_fold(candidate):
                    text, changed = candidate, True
            elif text.startswith(form + " ") and len(form) >= MIN_LEADING_FORM_LEN:
                # Length is the discriminator, because ambiguity is.
                #
                # "PJSC", "GMBH" and "AKTIENGESELLSCHAFT" leading a name are
                # legal forms and essentially never part of it, so stripping
                # them is safe and is the case this branch exists for. Two-letter
                # forms -- AG, SA, AB, CO -- are far more often the company's
                # own name: AG Growth International, SA Recycling, CO
                # Architects. Requiring more than one token instead was too
                # blunt and broke "PJSC Gazprom", which must fold to GAZPROM.
                candidate = text[len(form):].strip()
                if _is_usable_fold(candidate):
                    text, changed = candidate, True

    tokens = [t for t in text.split() if t not in _NOISE_TOKENS]
    folded = " ".join(tokens).strip()
    # Never return a fold that identifies nobody. Falling back to the
    # punctuation-normalised name keeps two distinct companies distinct, which
    # is the only property this function has to guarantee.
    return folded if _is_usable_fold(folded) else text


def looks_like_ticker(raw: Any) -> bool:
    """Whether a string is shaped like an equity symbol."""
    if raw is None:
        return False
    return bool(_TICKERISH.match(str(raw).strip().upper()))


# Names that cannot be a subject, whatever the extractor said.
#
# Two junk nodes reached the live graph and acquired ten MACRO_CORRELATED edges
# to real companies: one named "GLOBAL CONTEXT" -- a section heading from a
# prompt -- and one named "0.80" -- a confidence score printed inside the text
# being read. Nothing asked whether a proposed entity name could name an entity
# at all, so both became nodes, both gained degree, and centrality counted a
# decimal number as a hub.
#
# Structural, not a blocklist of observed junk: the first rule rejects anything
# made only of digits and separators, which no company name is.
_NON_ENTITY_SHAPE = re.compile(r"^[\s\d.,:;%+\-/()\[\]]*$")

# Prompt scaffolding the reasoning tier prints into its own context and then
# reads back out. Real English phrases, so matched exactly -- a shape rule wide
# enough to catch these would catch real names too.
_PROMPT_SCAFFOLD = frozenset({
    "GLOBAL CONTEXT", "MARKET CONTEXT", "EXECUTIVE SUMMARY", "KEY FINDINGS",
    "ANALYSIS", "SUMMARY", "CONTEXT", "BACKGROUND", "RECOMMENDATION",
    "RECOMMENDATIONS", "CONCLUSION", "ASSESSMENT", "OVERVIEW",
    "UNKNOWN", "N/A", "NONE", "NULL", "TBD", "ETC",
})

# Below this a name is a fragment, not an identification -- unless it is shaped
# like a ticker, which is short by construction.
#
# Two, not three: "3M" is a company and is not ticker-shaped (the ticker is
# MMM), so a floor of three rejected it. The rule that does the work here is the
# requirement below that a name contain at least one letter.
MIN_ENTITY_NAME_LEN = 2


def is_plausible_entity_name(raw: Any) -> bool:
    """Whether a string could name a real-world subject.

    Deliberately permissive: it rejects what cannot be an entity rather than
    accepting only what is known to be one. A wrong rejection loses a real
    subject, and the platform's whole premise is joining mentions of the same
    subject across domains.
    """
    if raw is None:
        return False
    text = str(raw).strip()
    if not text or _NON_ENTITY_SHAPE.match(text):
        return False
    upper = text.upper()
    if upper in _PROMPT_SCAFFOLD:
        return False
    if looks_like_ticker(text):
        return True
    if len(text) < MIN_ENTITY_NAME_LEN:
        return False
    # A name with no letter in it at all is an identifier fragment, not a name.
    return any(ch.isalpha() for ch in text)


def canonical_key(raw: Any) -> str:
    """The key a subject folds to before any store is consulted.

    This is the fallback the whole module rests on: it is available with no
    Redis, no network and no history, so a resolution never fails open into a
    fresh fragment when the alias store is unreachable.
    """
    if raw is None:
        return ""
    text = _strip_decoration(str(raw).strip())
    if looks_like_ticker(text):
        return text.upper()
    # A futures or FX symbol is a symbol, not a name to fold. Folded as a
    # name, punctuation is stripped and ZW=F became "ZW F": live on 1 October
    # the consensus report carried wheat futures as subject "ZW F", classified
    # as an equity, where no agent publishing ZW=F could ever meet it.
    if _CONTRACT_SYMBOL.match(text.upper()):
        return text.upper()
    normalised = normalize_name(text)
    return normalised or text.upper()


# A ticker with a price stuck to it is still that ticker.
#
# Measured: "AAPL", "Apple Inc." and "APPLE INC" all fold to AAPL, so genuine
# name variants were never the problem. `CPB ($21.53)` folded to `CPB 21 53` --
# a subject of its own, unable to corroborate or contradict the CPB that every
# other agent published. That exact string is recorded elsewhere in this audit
# as a bulletin's ticker.
#
# Only a trailing parenthetical is removed, and only when what remains still
# looks like a symbol. "SLTA V (GP), L.L.C." keeps its shape and stays a
# company name rather than becoming the ticker GP, which is the other half of
# the same mistake.
_DECORATION = re.compile(r"\s*\((?:[^()]*)\)\s*$")


def _strip_decoration(text: str) -> str:
    if not text or "(" not in text:
        return text
    stripped = _DECORATION.sub("", text).strip()
    if stripped and stripped != text and looks_like_ticker(stripped):
        return stripped
    return text


async def resolve_entity(
    redis_client: Any,
    raw: Any,
    *,
    record_display: bool = True,
) -> str:
    """The canonical identifier for a subject, consulting recorded aliases.

    Falls back to canonical_key when the store is unavailable, so this is safe
    on a hot path: a Redis outage costs alias knowledge, never correctness of
    the deterministic fold.
    """
    if raw is None:
        return ""
    text = str(raw).strip()
    if not text:
        return ""

    fold = canonical_key(text)
    if not redis_client:
        return fold

    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        # Both the literal string and its fold are looked up: an alias may have
        # been recorded against either.
        found = await raw_redis.hmget(ALIAS_KEY, [text.upper(), fold])
        for value in found or []:
            if value:
                resolved = value.decode() if isinstance(value, bytes) else str(value)
                if resolved:
                    if record_display:
                        await _remember_display(raw_redis, resolved, text)
                    return resolved
        if record_display:
            await _remember_display(raw_redis, fold, text)
    except Exception as e:
        logger.debug("Alias lookup failed for %r: %s", text, e)

    return fold


async def _remember_display(raw_redis: Any, canonical: str, seen_as: str) -> None:
    """Keeps the most recent readable spelling for a canonical key."""
    try:
        await raw_redis.hset(DISPLAY_KEY, canonical, seen_as)
    except Exception as _exc:
        swallowed("utils.entity_resolution._remember_display", _exc, logger)


async def display_name(redis_client: Any, canonical: str) -> str:
    """The readable name for a canonical key, or the key itself."""
    if not canonical or not redis_client:
        return canonical or ""
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        value = await raw_redis.hget(DISPLAY_KEY, canonical)
        if value:
            return value.decode() if isinstance(value, bytes) else str(value)
    except Exception as _exc:
        swallowed("utils.entity_resolution.display_name", _exc, logger)
    return canonical


async def record_alias(
    redis_client: Any,
    alias: Any,
    canonical: Any,
    *,
    source: str = "unknown",
    confidence: float = 1.0,
) -> bool:
    """Records that `alias` names the same subject as `canonical`.

    Explicit and permanent: this is the top of the resolution order precisely
    so that being told beats being inferred.

    Provenance travels with the merge. Identity is the backbone of cross-domain
    correlation -- the platform's central premise is worth exactly as much as
    its ability to know two mentions are the same subject -- and this layer has
    been the fragile one throughout: one instrument occupied three graph nodes,
    an AS registrant became the named subject of a correlation so a law firm
    appeared as an actor, and entity folds collapsed distinct companies onto
    shared keys until they were repaired. Every one of those was a merge, and
    none of them recorded who made it or how sure they were.

    A wrong link should be traceable to the decision that caused it rather than
    appearing as an inexplicable claim, so `source` says who asserted it and
    `confidence` how strongly. Neither is consulted at resolution time -- an
    alias that exists is still authoritative -- they exist so a bad merge can be
    found and attributed after the fact.
    """
    if not redis_client or alias is None or canonical is None:
        return False
    alias_s = str(alias).strip().upper()
    canon_s = canonical_key(canonical)
    if not alias_s or not canon_s or alias_s == canon_s:
        return False
    try:
        conf = min(1.0, max(0.0, float(confidence)))
    except (TypeError, ValueError):
        conf = 1.0
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        await raw_redis.hset(ALIAS_KEY, alias_s, canon_s)
        # And the fold of the alias, so a differently-punctuated form of the
        # same alias resolves without a second entry.
        fold = canonical_key(alias_s)
        if fold and fold != alias_s:
            await raw_redis.hset(ALIAS_KEY, fold, canon_s)
        await _record_alias_provenance(raw_redis, alias_s, canon_s, str(source), conf)
        return True
    except Exception as e:
        logger.debug("Could not record alias %r -> %r: %s", alias, canonical, e)
        return False


# How many aliases one pipeline round trip carries. The SEC registry is about
# twelve thousand companies; at this size the seed is a few dozen round trips
# rather than twenty-four thousand.
_ALIAS_SEED_BATCH = 500


async def seed_aliases(
    redis_client: Any,
    pairs,
    *,
    source: str,
    confidence: float = 0.95,
) -> int:
    """Bulk-record aliases from an authoritative registry. Returns how many were new.

    `record_alias` existed, was correct, and had exactly one caller: an admin
    route where a human types one merge at a time. So the alias hash was empty
    on the running deployment, and every consumer of `resolve_entity` -- the
    consensus engine fusing bulletins by subject, the centrality the correlation
    tier reads, the pattern library's retrieval by entity -- operated on the
    structural fold alone. Under that fold "AAPL" is AAPL and "Apple Inc." is
    APPLE: two subjects, one company, no corroboration possible between them.

    The mapping was already in the platform. The filings collector downloads the
    SEC's own company_tickers.json -- title to ticker for every registrant -- and
    used it only to label 13F holdings.

    HSETNX rather than HSET, per field: a merge a human recorded through the
    attribution route is a deliberate decision and outranks a bulk seed, so an
    existing entry is never overwritten. Provenance is written only for the
    entries that were actually new, so it describes what happened.
    """
    if not redis_client:
        return 0
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
    except Exception:
        return 0

    try:
        conf = min(1.0, max(0.0, float(confidence)))
    except (TypeError, ValueError):
        conf = 0.95

    # Deduplicate before touching Redis: a registry lists several share classes
    # under near-identical titles and the fold collapses them onto one key.
    candidates: Dict[str, str] = {}
    for alias, canonical in pairs:
        alias_s = str(alias or "").strip().upper()
        canon_s = canonical_key(canonical)
        if not alias_s or not canon_s or alias_s == canon_s:
            continue
        candidates.setdefault(alias_s, canon_s)
        fold = canonical_key(alias_s)
        if fold and fold != alias_s:
            candidates.setdefault(fold, canon_s)

    if not candidates:
        return 0

    recorded = 0
    items = list(candidates.items())
    now = datetime.now(timezone.utc).isoformat()
    for start in range(0, len(items), _ALIAS_SEED_BATCH):
        chunk = items[start:start + _ALIAS_SEED_BATCH]
        try:
            pipe = raw_redis.pipeline()
            for alias_s, canon_s in chunk:
                pipe.hsetnx(ALIAS_KEY, alias_s, canon_s)
            results = await pipe.execute()
        except Exception as e:
            logger.warning("Alias seed batch failed (%s): %s", source, e)
            continue

        provenance = {
            f"{alias_s}->{canon_s}": json.dumps({
                "source": source,
                "confidence": round(conf, 4),
                "recorded_at": now,
            })
            for (alias_s, canon_s), was_new in zip(chunk, results or [])
            if was_new
        }
        recorded += len(provenance)
        if provenance:
            try:
                await raw_redis.hset(ALIAS_PROVENANCE_KEY, mapping=provenance)
            except Exception as _exc:
                swallowed("utils.entity_resolution.seed_aliases_provenance", _exc, logger)

    if recorded:
        logger.info("Recorded %d new aliases from %s.", recorded, source)
    return recorded


async def _record_alias_provenance(
    raw_redis: Any, alias: str, canonical: str, source: str, confidence: float
) -> None:
    """Who asserted this merge, how sure, and when. Best effort."""
    try:
        await raw_redis.hset(
            ALIAS_PROVENANCE_KEY,
            f"{alias}->{canonical}",
            json.dumps({
                "source": source,
                "confidence": round(confidence, 4),
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }),
        )
    except Exception as e:
        swallowed("utils.entity_resolution.alias_provenance_write", e, logger, detail=str(alias))


async def alias_provenance(redis_client: Any, alias: Any, canonical: Any) -> Optional[dict]:
    """How a recorded merge came to be, or None if nothing was recorded."""
    if not redis_client or alias is None or canonical is None:
        return None
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        blob = await raw_redis.hget(
            ALIAS_PROVENANCE_KEY,
            f"{str(alias).strip().upper()}->{canonical_key(canonical)}",
        )
        if not blob:
            return None
        return json.loads(blob if isinstance(blob, str) else blob.decode("utf-8"))
    except Exception as e:
        swallowed("utils.entity_resolution.alias_provenance_read", e, logger)
        return None


# ── Merge candidates: proposed, never applied ────────────────────────────────

# How close two names must be before they are worth a human's attention. High,
# because the cost of a proposal is an analyst's time and the cost of a wrong
# merge is permanent.
MERGE_SUGGESTION_RATIO = 0.90

# Below this length a shared prefix means very little -- "BP" and "BPX" are 67%
# similar and unrelated.
MIN_NAME_LEN_FOR_SUGGESTION = 6


def _similarity(a: str, b: str) -> float:
    """Ratio in [0,1] between two normalised names, without a dependency.

    difflib is standard library and adequate here: this only ever ranks
    candidates for a person to look at, and is never the basis of a merge.
    """
    from difflib import SequenceMatcher
    return SequenceMatcher(None, a, b).ratio()


def _length_bound_ok(la: int, lb: int, threshold: float) -> bool:
    """Can two strings of these lengths possibly reach `threshold`?

    difflib's ratio is 2*M/T, where M is the number of matched characters and T
    the total length of both strings. M cannot exceed the shorter string, so

        ratio <= 2 * min(la, lb) / (la + lb)

    is an upper bound that depends on nothing but the lengths. At the 0.90 used
    for merge suggestions this admits only pairs whose lengths are within about
    22% of each other, and it is a *bound* rather than a heuristic -- a pair it
    rejects could not have scored the threshold however similar the characters.
    """
    if la <= 0 or lb <= 0:
        return False
    return (2.0 * min(la, lb)) / (la + lb) >= threshold


def _scan_pairs(
    keys: List[str],
    folded: Dict[str, str],
    rejected: set,
    limit: int,
) -> List[Dict[str, Any]]:
    """The pairwise pass, synchronous and off the event loop.

    This was an unguarded double loop over every folded name, inline in an
    async handler. With the 2,000-row scan above it, that is 1,999,000 difflib
    comparisons on the event loop before `limit` is applied -- measured on the
    running gateway at 61.0s for the call, during which an unrelated
    `health/sources` that normally answers in 0.02s took 31.0s because it was
    queued behind this. One page load, the whole gateway stalled, and CLAUDE.md
    names the rule it breaks.

    Two changes, both needed. Names are visited in length order so the bound
    above can stop each inner loop instead of filtering inside it, which turns
    the quadratic into a sweep over a narrow window; and difflib's own
    `real_quick_ratio`/`quick_ratio` upper bounds are consulted before the real
    comparison, which is what they exist for. The caller runs this in a thread.
    """
    from difflib import SequenceMatcher

    ordered = sorted(keys, key=len)
    out: List[Dict[str, Any]] = []
    matcher = SequenceMatcher()

    for i, a in enumerate(ordered):
        la = len(a)
        matcher.set_seq2(a)
        for b in ordered[i + 1:]:
            lb = len(b)
            # Sorted by length, so once the bound fails it fails for every
            # remaining b and the inner loop is done.
            if not _length_bound_ok(la, lb, MERGE_SUGGESTION_RATIO):
                break
            pair_id = f"{a}|{b}" if a < b else f"{b}|{a}"
            if pair_id in rejected:
                continue
            matcher.set_seq1(b)
            # Two progressively tighter upper bounds before the O(n*m) pass.
            if matcher.real_quick_ratio() < MERGE_SUGGESTION_RATIO:
                continue
            if matcher.quick_ratio() < MERGE_SUGGESTION_RATIO:
                continue
            ratio = matcher.ratio()
            if ratio >= MERGE_SUGGESTION_RATIO:
                first, second = (a, b) if a < b else (b, a)
                out.append({
                    "pair_id": pair_id,
                    "a": first,
                    "b": second,
                    "a_seen_as": folded[first],
                    "b_seen_as": folded[second],
                    "similarity": round(ratio, 4),
                })

    out.sort(key=lambda r: -r["similarity"])
    return out[:limit]


async def suggest_merges(
    redis_client: Any,
    names: List[str],
    limit: int = 25,
) -> List[Dict[str, Any]]:
    """Pairs that look like the same subject, for a human to confirm.

    Never applied automatically. "Delta Air Lines" and "Delta Apparel" are four
    characters apart, and a wrong merge propagates into the graph, the consensus
    fusion and every stored correlation, where a missed merge costs only a
    smaller graph. Pairs a human has already refused are not proposed again.
    """
    folded: Dict[str, str] = {}
    for n in names:
        f = canonical_key(n)
        if f and len(f) >= MIN_NAME_LEN_FOR_SUGGESTION:
            folded.setdefault(f, str(n))

    rejected = set()
    if redis_client:
        try:
            raw_redis = getattr(redis_client, "raw", redis_client)
            members = await raw_redis.smembers(MERGE_REJECTED_KEY)
            rejected = {
                (m.decode() if isinstance(m, bytes) else str(m)) for m in (members or [])
            }
        except Exception:
            rejected = set()

    # Off the event loop. The pass is pure CPU over in-memory strings, which is
    # exactly what CLAUDE.md requires explicit thread-pool offloading for, and
    # what a single `/operations` page load was holding the gateway on.
    return await asyncio.to_thread(
        _scan_pairs, sorted(folded), folded, rejected, limit
    )


async def reject_merge(redis_client: Any, pair_id: str) -> bool:
    """Records that a human looked at a candidate pair and said no."""
    if not redis_client or not pair_id:
        return False
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        await raw_redis.sadd(MERGE_REJECTED_KEY, str(pair_id))
        return True
    except Exception as e:
        logger.debug("Could not record merge rejection %r: %s", pair_id, e)
        return False


# ── Phase 5: FollowTheMoney / rigour-Style Typing, Identifiers & Subsidiary Graph ──

CANONICAL_ENTITY_TYPES: Tuple[str, ...] = (
    "Company",
    "Person",
    "Vessel",
    "Aircraft",
    "GovernmentAgency",
    "LegalCase",
    "Contract",
    "Sanction",
)

_ENTITY_TYPE_ALIASES: Dict[str, str] = {
    "company": "Company",
    "corporation": "Company",
    "organization": "Company",
    "organisation": "Company",
    "legalentity": "Company",
    "publicbody": "GovernmentAgency",
    "issuer": "Company",
    "instrument": "Company",
    "person": "Person",
    "individual": "Person",
    "officer": "Person",
    "vessel": "Vessel",
    "ship": "Vessel",
    "maritime": "Vessel",
    "aircraft": "Aircraft",
    "airplane": "Aircraft",
    "plane": "Aircraft",
    "governmentagency": "GovernmentAgency",
    "government_agency": "GovernmentAgency",
    "government": "GovernmentAgency",
    "agency": "GovernmentAgency",
    "regulator": "GovernmentAgency",
    "legalcase": "LegalCase",
    "legal_case": "LegalCase",
    "docket": "LegalCase",
    "lawsuit": "LegalCase",
    "case": "LegalCase",
    "contract": "Contract",
    "award": "Contract",
    "procurement": "Contract",
    "sanction": "Sanction",
    "sanctions": "Sanction",
    "designation": "Sanction",
    "etf": "ETF",
    "exchange": "Exchange",
    "filing": "Filing",
    "theme": "Theme",
    "predictionmarket": "PredictionMarket",
    "prediction_market": "PredictionMarket",
    "port": "Port",
    "chokepoint": "Chokepoint",
    "airport": "Airport",
    "infrastructure": "Infrastructure",
    "conflictzone": "ConflictZone",
    "conflict_zone": "ConflictZone",
    "mediasource": "MediaSource",
    "media_source": "MediaSource",
    "court": "Court",
    "lobbyist": "Lobbyist",
    "law": "Law",
    "statute": "Law",
    "surveillancetech": "SurveillanceTech",
    "surveillance_tech": "SurveillanceTech",
}

IDENTIFIER_TYPES: Tuple[str, ...] = ("CIK", "LEI", "IMO", "ICAO24", "DUNS", "UEI", "ticker")

DEFAULT_OVERRIDES_PATH = Path(__file__).resolve().parents[1] / "data" / "entity_overrides.json"
SUBSIDIARY_KEY = "sentinel:entities:subsidiary_parent"

_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_UEI_RE = re.compile(r"^[A-Z0-9]{12}$")
_ICAO24_RE = re.compile(r"^[0-9a-f]{6}$")
_IMO_DIGITS_RE = re.compile(r"^(?:IMO)?[\s:\-]*([0-9]{7})$", re.I)
_SOUNDEX_MAP = str.maketrans("BFPV CGJKQSXZ D T L MN R", "1111 22222222 3 3 4 55 6")
_EXCHANGE_PREFIX_RE = re.compile(r"^(?:NYSE|NASDAQ|AMEX|ARCA|BATS|OTC|TSX|LSE|XETRA):|\$", re.I)


def canonical_entity_type(raw: Any, default: str = "Company") -> str:
    """Map FtM / Postgres / Neo4j entity schema names into the 8 canonical Phase-5 types."""
    if not raw:
        return default
    cleaned = re.sub(r"[^a-z0-9_]", "", str(raw).strip().lower())
    return _ENTITY_TYPE_ALIASES.get(cleaned, default)


def validate_lei(lei: str) -> bool:
    """Validate an ISO 17442 20-character LEI using MOD-97-10 checksum."""
    code = re.sub(r"\s+", "", str(lei or "")).upper()
    if not _LEI_RE.match(code):
        return False
    expanded = "".join(str(ord(ch) - 55) if ch.isalpha() else ch for ch in code)
    return int(expanded) % 97 == 1


def validate_imo(imo: str) -> bool:
    """Validate an IMO ship identification number's 7th check digit."""
    m = _IMO_DIGITS_RE.match(str(imo or "").strip())
    if not m:
        return False
    digits = [int(d) for d in m.group(1)]
    check = sum(digits[i] * (7 - i) for i in range(6)) % 10
    return check == digits[6]


def normalize_identifier(kind: str, value: Any, *, strict: bool = False) -> Optional[str]:
    """Normalize CIK, LEI, IMO, ICAO24, DUNS, UEI, or ticker into canonical form.

    Returns None when the value is empty or fails format/checksum validation.
    """
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    k = str(kind or "").strip().upper()
    if k == "CIK":
        digits = re.sub(r"\D", "", raw)
        if not digits or len(digits) > 10:
            return None
        return digits.zfill(10)
    if k == "LEI":
        code = re.sub(r"[^A-Z0-9]", "", raw.upper())
        if not _LEI_RE.match(code):
            return None
        if strict and not validate_lei(code):
            return None
        return code
    if k == "IMO":
        m = _IMO_DIGITS_RE.match(raw)
        if not m:
            return None
        digits = m.group(1)
        if strict and not validate_imo(digits):
            return None
        return f"IMO{digits}"
    if k == "ICAO24":
        code = re.sub(r"[^0-9a-fA-F]", "", raw).lower()
        return code if _ICAO24_RE.match(code) else None
    if k == "DUNS":
        digits = re.sub(r"\D", "", raw)
        return digits if len(digits) == 9 else None
    if k == "UEI":
        code = re.sub(r"[^A-Z0-9]", "", raw.upper())
        return code if _UEI_RE.match(code) else None
    if k == "TICKER":
        sym = _EXCHANGE_PREFIX_RE.sub("", raw).strip().upper()
        sym = _strip_decoration(sym)
        return sym if looks_like_ticker(sym) else None
    return raw


def token_fingerprint(raw: Any) -> str:
    """OpenRefine / rigour-style sorted unique token fingerprint over normalized name."""
    norm = normalize_name(raw)
    if not norm:
        return ""
    return " ".join(sorted(set(norm.split())))


def _soundex_token(token: str) -> str:
    letters = re.sub(r"[^A-Z]", "", token.upper())
    if not letters:
        return ""
    first = letters[0]
    digits: List[str] = []
    prev = ""
    for ch in letters[1:]:
        if ch in "AEIOUYHW":
            prev = ""
            continue
        code = ch.translate(_SOUNDEX_MAP)
        if code.isdigit() and code != prev:
            digits.append(code)
            prev = code
    return (first + "".join(digits) + "000")[:4]


def phonetic_key(raw: Any) -> str:
    """Deterministic phonetic signature over normalized name tokens (sorted for order invariance)."""
    norm = normalize_name(raw)
    if not norm:
        return ""
    codes = sorted({_soundex_token(t) for t in norm.split() if len(t) >= 2})
    return " ".join(c for c in codes if c)


@dataclass(frozen=True)
class EntityOverride:
    alias: str
    parent_ticker: str
    relationship: str = "SUBSIDIARY_OF"
    entity_type: str = "Company"
    identifiers: Dict[str, str] = field(default_factory=dict)
    sanctioned: bool = False


def load_overrides(path: Optional[Path] = None) -> List[EntityOverride]:
    """Load datapatch-style JSON or YAML alias/subsidiary overrides."""
    target = path
    if target is None:
        env_path = os.getenv("ENTITY_OVERRIDES_PATH")
        target = Path(env_path) if env_path else DEFAULT_OVERRIDES_PATH
    if not target.exists():
        return []
    text = target.read_text(encoding="utf-8")
    if target.suffix.lower() in (".yaml", ".yml"):
        try:
            import yaml
            payload = yaml.safe_load(text) or {}
        except Exception as e:
            swallowed("utils.entity_resolution.load_overrides_yaml", e, logger)
            return []
    else:
        payload = json.loads(text)
    rows = payload.get("overrides", []) if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
    out: List[EntityOverride] = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        alias = str(r.get("alias") or "").strip()
        parent = str(r.get("parent_ticker") or r.get("canonical") or "").strip().upper()
        if not alias or not parent:
            continue
        raw_ids = r.get("identifiers") if isinstance(r.get("identifiers"), dict) else {}
        norm_ids = {k: v for k, v in ((ik, normalize_identifier(ik, iv)) for ik, iv in raw_ids.items()) if v}
        out.append(EntityOverride(
            alias=alias,
            parent_ticker=parent,
            relationship=str(r.get("relationship") or "SUBSIDIARY_OF").upper(),
            entity_type=canonical_entity_type(r.get("entity_type"), default="Company"),
            identifiers=norm_ids,
            sanctioned=bool(r.get("sanctioned", False)),
        ))
    return out


SANCTION_TIERS: Tuple[str, ...] = ("none", "linked", "control_50pct", "direct")
_SANCTION_TIER_RANK: Dict[str, int] = {t: i for i, t in enumerate(SANCTION_TIERS)}
OWNERSHIP_CONTROL_THRESHOLD_PCT: float = 50.0
CONTROL_RELATIONSHIPS = frozenset({
    "SUBSIDIARY_OF",
    "OWNED_BY",
    "OPERATED_BY",
    "CONTROLLED_BY",
    "BRANCH_OF",
})
LINKED_RELATIONSHIPS = frozenset({
    "ASSOCIATED_WITH",
    "DIRECTOR_OF",
    "AFFILIATED_WITH",
    "LINKED_TO",
    "BUSINESS_PARTNER",
    "ALIAS_OF",
})


def _parse_ownership_pct(raw: Any) -> Optional[float]:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if 0.0 <= val <= 100.0 else None
    text = str(raw).strip().rstrip("%").strip()
    if not text:
        return None
    try:
        val = float(text)
    except ValueError:
        return None
    return val if 0.0 <= val <= 100.0 else None


def resolve_sanction_tier(
    direct_tier: str = "none",
    inherited_tier: str = "none",
    *,
    relationship: Optional[str] = None,
    ownership_pct: Optional[float] = None,
) -> Tuple[bool, str]:
    """Combine direct and inherited sanctions under the OFAC 50% rule.

    Separates:
      - ``direct``: entity is itself designated on a sanctions list (legally sanctioned).
      - ``control_50pct``: owned/controlled >= 50% (or via a control relationship without
        minority-stake evidence) by a legally sanctioned parent (legally sanctioned).
      - ``linked``: adjacent director, affiliate, or minority (< 50%) stake (reputational
        risk only; ``sanctioned=False``).
      - ``none``: no sanctions exposure.
    """
    own = direct_tier if direct_tier in _SANCTION_TIER_RANK else "none"
    inh = inherited_tier if inherited_tier in _SANCTION_TIER_RANK else "none"
    effective_inh = "none"
    if inh in ("direct", "control_50pct"):
        rel = (relationship or "SUBSIDIARY_OF").strip().upper()
        pct = _parse_ownership_pct(ownership_pct)
        if rel in LINKED_RELATIONSHIPS or (pct is not None and pct < OWNERSHIP_CONTROL_THRESHOLD_PCT):
            effective_inh = "linked"
        elif rel in CONTROL_RELATIONSHIPS:
            effective_inh = "control_50pct"
        else:
            effective_inh = "linked"
    elif inh == "linked":
        effective_inh = "linked"

    best = own if _SANCTION_TIER_RANK[own] >= _SANCTION_TIER_RANK[effective_inh] else effective_inh
    return (best in ("direct", "control_50pct")), best


@dataclass(frozen=True)
class SubsidiaryLink:
    subsidiary_name: str
    parent_ticker: str
    parent_cik: Optional[str] = None
    jurisdiction: Optional[str] = None
    relationship: str = "SUBSIDIARY_OF"
    source: str = "sec_exhibit_21"
    confidence: float = 0.98
    child_lei: Optional[str] = None
    parent_lei: Optional[str] = None
    ownership_pct: Optional[float] = None


_EX21_TR_RE = re.compile(r"<tr\b[^>]*>(.*?)</tr>", re.I | re.S)
_EX21_TD_RE = re.compile(r"<t[dh]\b[^>]*>(.*?)</t[dh]>", re.I | re.S)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_EX21_HEADER_WORDS = frozenset({
    "name of subsidiary", "subsidiary name", "subsidiary", "entity name", "legal name",
    "jurisdiction", "state or jurisdiction", "state of incorporation", "country",
    "exhibit 21", "exhibit 21.1", "list of subsidiaries", "subsidiaries of",
})


def _clean_cell(text: str) -> str:
    unescaped = html.unescape(_HTML_TAG_RE.sub(" ", text))
    return _WS.sub(" ", unescaped).strip(" \t\r\n*†‡(1)(2)")


def _is_ex21_header(name: str) -> bool:
    low = name.strip().lower()
    if not low or len(low) < 2:
        return True
    if any(low == h or low.startswith(h + " ") or low.startswith("exhibit 21") for h in _EX21_HEADER_WORDS):
        return True
    if low.startswith("note:") or low.startswith("certain subsidiaries") or low.startswith("as of "):
        return True
    return False


def parse_exhibit_21(
    content: str,
    parent_ticker: str,
    parent_cik: Optional[str] = None,
) -> List[SubsidiaryLink]:
    """Parse SEC 10-K Exhibit 21 subsidiary tables (HTML table or plain-text rows)."""
    ticker = normalize_identifier("ticker", parent_ticker) or str(parent_ticker or "").strip().upper()
    cik = normalize_identifier("CIK", parent_cik) if parent_cik else None
    if not content or not ticker:
        return []

    raw_pairs: List[Tuple[str, Optional[str]]] = []
    if "<tr" in content.lower():
        for tr in _EX21_TR_RE.findall(content):
            cells = [_clean_cell(c) for c in _EX21_TD_RE.findall(tr)]
            cells = [c for c in cells if c]
            if not cells:
                continue
            name = cells[0]
            jurisdiction = cells[1] if len(cells) >= 2 else None
            raw_pairs.append((name, jurisdiction))
    else:
        for line in content.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = [p.strip(" \t*†‡") for p in re.split(r"\t+|\s{2,}|\s*\|\s*", line) if p.strip()]
            if not parts:
                continue
            name = parts[0]
            jurisdiction = parts[1] if len(parts) >= 2 else None
            raw_pairs.append((name, jurisdiction))

    seen: Set[str] = set()
    out: List[SubsidiaryLink] = []
    for name, jurisdiction in raw_pairs:
        if _is_ex21_header(name) or not is_plausible_entity_name(name):
            continue
        norm = normalize_name(name)
        if not norm or norm == ticker or norm in seen:
            continue
        seen.add(norm)
        out.append(SubsidiaryLink(
            subsidiary_name=name,
            parent_ticker=ticker,
            parent_cik=cik,
            jurisdiction=jurisdiction[:80] if jurisdiction else None,
            relationship="SUBSIDIARY_OF",
            source="sec_exhibit_21",
            confidence=0.98,
        ))
    return out


def parse_gleif_relationships(
    relationships: Sequence[Mapping[str, Any]],
    entities_by_lei: Optional[Mapping[str, Mapping[str, Any]]] = None,
    lei_to_ticker: Optional[Mapping[str, str]] = None,
) -> List[SubsidiaryLink]:
    """Parse GLEIF Level 2 relationship records into parent-child subsidiary links.

    Supports both flat dicts (`start_lei`, `end_lei`, `relationship_type`) and
    GLEIF JSON:API records (`attributes.relationship.startNode.id` / `endNode.id`).
    """
    entities_by_lei = entities_by_lei or {}
    lei_to_ticker = {normalize_identifier("LEI", k) or k: v.upper() for k, v in (lei_to_ticker or {}).items()}

    # Build child_lei -> parent_lei map (prefer ultimate parent when present).
    direct_parent: Dict[str, str] = {}
    ultimate_parent: Dict[str, str] = {}
    for rec in relationships or []:
        attrs = rec.get("attributes") if isinstance(rec.get("attributes"), dict) else rec
        rel = attrs.get("relationship") if isinstance(attrs.get("relationship"), dict) else attrs
        rel_type = str(
            rel.get("relationshipType") or rel.get("relationship_type") or rel.get("type") or ""
        ).upper()
        if rel_type not in ("IS_DIRECTLY_CONSOLIDATED_BY", "IS_ULTIMATELY_CONSOLIDATED_BY", "SUBSIDIARY_OF", ""):
            continue
        start_node = rel.get("startNode") if isinstance(rel.get("startNode"), dict) else {}
        end_node = rel.get("endNode") if isinstance(rel.get("endNode"), dict) else {}
        child = normalize_identifier("LEI", start_node.get("id") or rel.get("start_lei") or rel.get("child_lei"))
        parent = normalize_identifier("LEI", end_node.get("id") or rel.get("end_lei") or rel.get("parent_lei"))
        if not child or not parent or child == parent:
            continue
        if rel_type == "IS_ULTIMATELY_CONSOLIDATED_BY":
            ultimate_parent[child] = parent
        else:
            direct_parent[child] = parent

    def _ultimate_ticker(lei: str) -> Tuple[Optional[str], Optional[str]]:
        visited: Set[str] = set()
        cur = lei
        while cur and cur not in visited:
            visited.add(cur)
            if cur in lei_to_ticker:
                return lei_to_ticker[cur], cur
            nxt = ultimate_parent.get(cur) or direct_parent.get(cur)
            if not nxt:
                break
            cur = nxt
        return None, cur

    out: List[SubsidiaryLink] = []
    all_children = set(direct_parent) | set(ultimate_parent)
    for child_lei in sorted(all_children):
        parent_lei = ultimate_parent.get(child_lei) or direct_parent.get(child_lei)
        parent_ticker, resolved_lei = _ultimate_ticker(parent_lei or "")
        if not parent_ticker:
            continue
        child_meta = entities_by_lei.get(child_lei, {})
        child_name = str(
            child_meta.get("legal_name") or child_meta.get("name") or child_lei
        ).strip()
        out.append(SubsidiaryLink(
            subsidiary_name=child_name,
            parent_ticker=parent_ticker,
            jurisdiction=child_meta.get("jurisdiction"),
            relationship="SUBSIDIARY_OF",
            source="gleif_lei",
            confidence=0.99,
            child_lei=child_lei,
            parent_lei=resolved_lei or parent_lei,
        ))
    return out


@dataclass(frozen=True)
class CanonicalEntityRecord:
    canonical_id: str
    name: str
    entity_type: str
    identifiers: Dict[str, str] = field(default_factory=dict)
    aliases: Tuple[str, ...] = ()
    parent_ticker: Optional[str] = None
    sanctioned: bool = False
    sanction_programs: Tuple[str, ...] = ()
    topics: Tuple[str, ...] = ()
    source: str = "unknown"
    sanction_tier: str = "none"


def _first_prop(props: Mapping[str, Any], *keys: str) -> Optional[str]:
    for k in keys:
        vals = props.get(k)
        if isinstance(vals, (list, tuple)) and vals:
            v = str(vals[0]).strip()
            if v:
                return v
        elif isinstance(vals, str) and vals.strip():
            return vals.strip()
    return None


def _all_props(props: Mapping[str, Any], *keys: str) -> List[str]:
    out: List[str] = []
    for k in keys:
        vals = props.get(k)
        if isinstance(vals, (list, tuple)):
            out.extend(str(v).strip() for v in vals if str(v).strip())
        elif isinstance(vals, str) and vals.strip():
            out.append(vals.strip())
    return out


def parse_opensanctions_entities(
    records: Iterable[Mapping[str, Any]],
) -> Tuple[List[CanonicalEntityRecord], List[Tuple[str, str, str]]]:
    """Parse OpenSanctions FollowTheMoney JSONL / dict records.

    Returns `(entities, relations)` where each relation is `(child_id, predicate, parent_id)`
    derived from `Ownership`, `Directorship`, and `Sanction` FtM link schemas.
    """
    entities: List[CanonicalEntityRecord] = []
    relations: List[Tuple[str, str, str]] = []
    sanctioned_ids: Set[str] = set()
    programs_by_id: Dict[str, Set[str]] = {}

    raw_list = [r for r in (records or []) if isinstance(r, Mapping)]
    # Pass 1: collect explicit Sanction / Ownership / Directorship links.
    for rec in raw_list:
        schema = str(rec.get("schema") or "")
        props = rec.get("properties") if isinstance(rec.get("properties"), dict) else {}
        if schema == "Sanction":
            targets = _all_props(props, "entity")
            progs = _all_props(props, "program", "authority")
            for tid in targets:
                sanctioned_ids.add(tid)
                programs_by_id.setdefault(tid, set()).update(progs)
                for prog in progs or ["OpenSanctions"]:
                    relations.append((tid, "SANCTIONED_BY", prog))
        elif schema == "Ownership":
            owners = _all_props(props, "owner")
            assets = _all_props(props, "asset")
            for asset in assets:
                for owner in owners:
                    relations.append((asset, "OWNED_BY", owner))
        elif schema == "Directorship":
            directors = _all_props(props, "director")
            orgs = _all_props(props, "organization")
            for director in directors:
                for org in orgs:
                    relations.append((director, "AFFILIATED_WITH", org))

    # Pass 2: build canonical entity records.
    for rec in raw_list:
        schema = str(rec.get("schema") or "")
        if schema in ("Ownership", "Directorship", "Sanction", "UnknownLink"):
            continue
        ent_id = str(rec.get("id") or "").strip()
        props = rec.get("properties") if isinstance(rec.get("properties"), dict) else {}
        name = _first_prop(props, "name", "alias", "weakAlias") or str(rec.get("caption") or "").strip()
        if not name:
            continue
        etype = canonical_entity_type(schema, default="Company")
        identifiers: Dict[str, str] = {}
        for id_kind, prop_keys in (
            ("CIK", ("cik", "secCik")),
            ("LEI", ("leiCode", "lei")),
            ("IMO", ("imoNumber", "imo")),
            ("ICAO24", ("icaoCode", "icao24", "registrationNumber")),
            ("DUNS", ("dunsCode", "duns")),
            ("UEI", ("uei", "samUei")),
            ("ticker", ("ticker", "symbol")),
        ):
            raw_val = _first_prop(props, *prop_keys)
            if raw_val:
                norm_val = normalize_identifier(id_kind, raw_val)
                if norm_val:
                    identifiers[id_kind] = norm_val

        topics = tuple(sorted(set(_all_props(props, "topics"))))
        datasets = tuple(sorted(str(d) for d in (rec.get("datasets") or []) if d))
        is_direct = (
            ent_id in sanctioned_ids
            or "sanction" in topics
            or bool(rec.get("target") and any("sanction" in d.lower() or "ofac" in d.lower() for d in datasets))
        )
        if is_direct:
            sanc_tier = "direct"
        elif "sanction.control" in topics:
            sanc_tier = "control_50pct"
        elif "sanction.linked" in topics:
            sanc_tier = "linked"
        else:
            sanc_tier = "none"
        is_sanc = sanc_tier in ("direct", "control_50pct")
        progs = tuple(sorted(programs_by_id.get(ent_id, set()) | set(datasets)))
        aliases = tuple(sorted({a for a in _all_props(props, "alias", "weakAlias", "previousName", "name") if a != name}))
        canon = identifiers.get("ticker") or identifiers.get("IMO") or identifiers.get("ICAO24") or canonical_key(name) or ent_id
        entities.append(CanonicalEntityRecord(
            canonical_id=canon,
            name=name,
            entity_type=etype,
            identifiers=identifiers,
            aliases=aliases,
            parent_ticker=identifiers.get("ticker"),
            sanctioned=is_sanc,
            sanction_programs=progs,
            topics=topics,
            source="opensanctions",
            sanction_tier=sanc_tier,
        ))
    return entities, relations


def parse_bis_csl_records(
    records: Iterable[Mapping[str, Any]],
) -> List[CanonicalEntityRecord]:
    """Parse U.S. Trade.gov Consolidated Screening List (CSL) JSON/CSV records.

    Covers BIS Entity List, Denied Persons List, Unverified List, Military End-User (MEU),
    ITAR Debarred, and OFAC SDN entries.
    - Unverified List entries are tagged `sanction_tier="linked"` (`sanctioned=False`, enhanced
      due-diligence red flag rather than a full blocking sanction).
    - Entity List, Denied Persons, MEU, ITAR Debarred, and OFAC entries are tagged `direct`.
    """
    out: List[CanonicalEntityRecord] = []
    for rec in records or ():
        if not isinstance(rec, Mapping):
            continue
        name = str(rec.get("name") or "").strip()
        if not name:
            continue
        source_list = str(rec.get("source") or "BIS_CSL").strip()
        src_low = source_list.lower()
        is_unverified = "unverified" in src_low
        tier = "linked" if is_unverified else "direct"
        raw_alts = rec.get("alt_names") or ()
        if isinstance(raw_alts, str):
            alt_list = [a.strip() for a in raw_alts.split(";") if a.strip()]
        else:
            alt_list = [str(a).strip() for a in raw_alts if str(a).strip()]
        aliases = tuple(sorted({a for a in alt_list if a != name}))
        raw_progs = rec.get("programs") or ()
        if isinstance(raw_progs, str):
            prog_list = [p.strip() for p in raw_progs.split(";") if p.strip()]
        else:
            prog_list = [str(p).strip() for p in raw_progs if str(p).strip()]
        programs = tuple(sorted(set(prog_list) | {source_list}))
        raw_type = str(rec.get("type") or "Company").strip()
        etype = "Person" if raw_type.lower() == "individual" else canonical_entity_type(raw_type, default="Company")
        canon = str(rec.get("id") or canonical_key(name) or name)
        out.append(CanonicalEntityRecord(
            canonical_id=canon,
            name=name,
            entity_type=etype,
            aliases=aliases,
            sanctioned=(tier == "direct"),
            sanction_programs=programs,
            topics=("export_control", "bis_csl"),
            source="bis_csl",
            sanction_tier=tier,
        ))
    return out


async def query_yente_reconcile(
    session: Any,
    name: str,
    *,
    schema: str = "Company",
    identifiers: Optional[Mapping[str, str]] = None,
    yente_url: Optional[str] = None,
    score_threshold: float = 0.70,
    timeout_sec: float = 10.0,
) -> List[Dict[str, Any]]:
    """Query a local OpenSanctions `yente` `/match/default` endpoint when configured.

    Returns [] cleanly when YENTE_URL is unset or unreachable (never blocks ingestion).
    """
    base = (yente_url or os.getenv("YENTE_URL") or "").strip().rstrip("/")
    if not base or not name:
        return []
    props: Dict[str, List[str]] = {"name": [str(name).strip()]}
    for k, v in (identifiers or {}).items():
        if v:
            props[k] = [str(v)]
    payload = {"queries": {"q1": {"schema": canonical_entity_type(schema), "properties": props}}}
    try:
        async with session.post(f"{base}/match/default", json=payload, timeout=timeout_sec) as resp:
            if resp.status != 200:
                return []
            body = await resp.json(content_type=None)
    except Exception as e:
        swallowed("utils.entity_resolution.yente", e, logger)
        return []
    results = ((body or {}).get("responses") or {}).get("q1", {}).get("results") or []
    return [r for r in results if float(r.get("score") or 0.0) >= score_threshold]


@dataclass(frozen=True)
class ResolutionMatch:
    query: str
    canonical_id: str
    parent_ticker: Optional[str]
    entity_type: str
    matched_via: str
    chain: Tuple[str, ...] = ()
    identifiers: Dict[str, str] = field(default_factory=dict)
    confidence: float = 1.0
    sanctioned: bool = False
    sanction_programs: Tuple[str, ...] = ()
    sanction_tier: str = "none"


class CorporateGraphIndex:
    """In-memory FollowTheMoney / subsidiary-to-parent resolver & Neo4j proposal builder.

    Resolves subsidiaries, shells, vessels, and aliases to their parent public ticker
    using deterministic order:
      1. Exact normalized identifier (`CIK`, `LEI`, `IMO`, `ICAO24`, `UEI`, `DUNS`, `ticker`)
      2. Explicit alias / `datapatch` override / SEC Exhibit 21 / GLEIF / OpenSanctions link
      3. Token-fingerprint match (order-invariant normalized tokens)
      4. Optional phonetic fallback (strictly within indexed single-candidate collisions)
    """

    def __init__(self, *, load_default_overrides: bool = True) -> None:
        self._by_norm: Dict[str, CanonicalEntityRecord] = {}
        self._by_fingerprint: Dict[str, List[str]] = {}
        self._by_phonetic: Dict[str, List[str]] = {}
        self._by_identifier: Dict[Tuple[str, str], str] = {}
        self._parent_of: Dict[str, Tuple[str, str, float]] = {}  # child_norm -> (parent_norm_or_ticker, rel, conf)
        self._known_tickers: Set[str] = set()
        self._sanctions: Dict[str, Set[str]] = {}  # norm_or_ticker -> programs
        self._sanction_tiers: Dict[str, str] = {}  # norm_or_ticker -> direct|control_50pct|linked
        self._ownership_pct: Dict[str, Optional[float]] = {}  # child_norm -> primary ownership %
        self._owners: Dict[str, List[Tuple[str, str, Optional[float]]]] = {}  # child_norm -> [(parent, rel, pct), ...]
        self._subsidiary_links: List[SubsidiaryLink] = []

        if load_default_overrides:
            for ov in load_overrides():
                self.add_override(ov)

    def _add_owner_edge(self, child: str, parent: str, rel: str, pct: Optional[float]) -> None:
        if not child or not parent or child == parent:
            return
        edges = self._owners.setdefault(child, [])
        rel_u = rel.upper()
        for i, (ep, er, _epct) in enumerate(edges):
            if ep == parent and er == rel_u:
                if pct is not None:
                    edges[i] = (ep, er, pct)
                return
        edges.append((parent, rel_u, pct))

    def _set_tier(self, key: str, tier: str) -> None:
        if not key or tier not in _SANCTION_TIER_RANK or tier == "none":
            return
        prev = self._sanction_tiers.get(key, "none")
        if _SANCTION_TIER_RANK[tier] > _SANCTION_TIER_RANK[prev]:
            self._sanction_tiers[key] = tier

    def _eval_node_sanction(
        self, node: str, visiting: Set[str]
    ) -> Tuple[str, Set[str]]:
        """Evaluate OFAC 50%-rule sanction tier recursively with multi-owner aggregation."""
        if node in visiting:
            return "none", set()
        visiting.add(node)
        try:
            own_tier = self._sanction_tiers.get(node, "none")
            progs: Set[str] = set(self._sanctions.get(node, set()))
            rec = self._by_norm.get(node)
            if rec is not None:
                rec_norm = normalize_name(rec.name) or canonical_key(rec.canonical_id)
                if rec_norm and rec_norm != node:
                    rec_tier = self._sanction_tiers.get(rec_norm, "none")
                    if _SANCTION_TIER_RANK.get(rec_tier, 0) > _SANCTION_TIER_RANK.get(own_tier, 0):
                        own_tier = rec_tier
                    progs.update(self._sanctions.get(rec_norm, set()))
            best_tier = own_tier
            if best_tier == "direct":
                return "direct", progs

            edges = list(self._owners.get(node, ()))
            if not edges and node in self._parent_of:
                p, r, _c = self._parent_of[node]
                edges = [(p, r.upper(), self._ownership_pct.get(node))]

            blocked_pct_sum = 0.0
            has_unbounded_blocked_control = False
            has_linked_exposure = False
            seen_blocked_owners: Set[str] = set()

            for parent, rel, pct in edges:
                p_tier, p_progs = self._eval_node_sanction(parent, visiting)
                if p_tier == "none":
                    continue
                progs.update(p_progs)
                if p_tier in ("direct", "control_50pct"):
                    if rel in CONTROL_RELATIONSHIPS and rel not in LINKED_RELATIONSHIPS:
                        if pct is None:
                            has_unbounded_blocked_control = True
                        elif parent not in seen_blocked_owners:
                            seen_blocked_owners.add(parent)
                            blocked_pct_sum += pct
                    else:
                        has_linked_exposure = True
                elif p_tier == "linked":
                    has_linked_exposure = True

            if has_unbounded_blocked_control or blocked_pct_sum >= OWNERSHIP_CONTROL_THRESHOLD_PCT:
                if _SANCTION_TIER_RANK["control_50pct"] > _SANCTION_TIER_RANK[best_tier]:
                    best_tier = "control_50pct"
            elif blocked_pct_sum > 0.0 or has_linked_exposure:
                if _SANCTION_TIER_RANK["linked"] > _SANCTION_TIER_RANK[best_tier]:
                    best_tier = "linked"

            return best_tier, progs
        finally:
            visiting.discard(node)

    def _resolve_sanction_status(
        self, start_key: str, chain: Tuple[str, ...]
    ) -> Tuple[bool, str, Tuple[str, ...]]:
        """Propagate OpenSanctions-style sanction tiers including multi-owner OFAC 50% aggregation."""
        best_tier, progs = self._eval_node_sanction(start_key, set())
        # Also collect any direct parent_ticker sanction on chain endpoints not in _owners
        for anc in chain[1:]:
            if anc not in self._owners and anc in self._sanction_tiers:
                anc_tier = self._sanction_tiers[anc]
                if anc_tier != "none":
                    progs.update(self._sanctions.get(anc, set()))
        return (best_tier in ("direct", "control_50pct")), best_tier, tuple(sorted(progs))

    def register_entity(self, rec: CanonicalEntityRecord) -> None:
        norm = normalize_name(rec.name) or canonical_key(rec.canonical_id)
        if not norm:
            return
        self._by_norm[norm] = rec
        if rec.parent_ticker:
            self._known_tickers.add(rec.parent_ticker.upper())
        if rec.identifiers.get("ticker"):
            self._known_tickers.add(rec.identifiers["ticker"].upper())
        for id_kind, id_val in rec.identifiers.items():
            nid = normalize_identifier(id_kind, id_val)
            if nid:
                self._by_identifier[(id_kind.upper(), nid)] = norm
        for alias in (rec.name, rec.canonical_id, *rec.aliases):
            anorm = normalize_name(alias)
            if anorm and anorm not in self._by_norm:
                self._by_norm[anorm] = rec
            fp = token_fingerprint(alias)
            if fp and norm not in self._by_fingerprint.setdefault(fp, []):
                self._by_fingerprint[fp].append(norm)
            pk = phonetic_key(alias)
            if pk and norm not in self._by_phonetic.setdefault(pk, []):
                self._by_phonetic[pk].append(norm)
        tier = rec.sanction_tier if rec.sanction_tier in _SANCTION_TIER_RANK else "none"
        if tier == "none" and rec.sanctioned:
            tier = "direct"
        if tier != "none":
            progs = rec.sanction_programs or ("Sanctioned",)
            self._sanctions.setdefault(norm, set()).update(progs)
            self._set_tier(norm, tier)
            if rec.parent_ticker and tier in ("direct", "control_50pct"):
                pt = rec.parent_ticker.upper()
                self._sanctions.setdefault(pt, set()).update(progs)
                self._set_tier(pt, tier)

    def add_override(self, ov: EntityOverride) -> None:
        parent = ov.parent_ticker.upper()
        if looks_like_ticker(parent):
            self._known_tickers.add(parent)
        rec = CanonicalEntityRecord(
            canonical_id=parent,
            name=ov.alias,
            entity_type=ov.entity_type,
            identifiers=dict(ov.identifiers),
            parent_ticker=parent if looks_like_ticker(parent) else None,
            sanctioned=ov.sanctioned,
            sanction_programs=("override_sanction",) if ov.sanctioned else (),
            source="entity_overrides",
        )
        self.register_entity(rec)
        norm = normalize_name(ov.alias) or ov.alias.upper()
        self._parent_of[norm] = (parent, ov.relationship, 1.0)
        self._add_owner_edge(norm, parent, ov.relationship, None)
        self._subsidiary_links.append(SubsidiaryLink(
            subsidiary_name=ov.alias,
            parent_ticker=parent,
            relationship=ov.relationship,
            source="entity_overrides",
            confidence=1.0,
        ))

    def add_subsidiary_links(self, links: Sequence[SubsidiaryLink]) -> int:
        added = 0
        for link in links:
            norm = normalize_name(link.subsidiary_name)
            raw_parent = link.parent_ticker.strip().upper()
            if not norm or not raw_parent:
                continue
            parent_is_ticker = looks_like_ticker(raw_parent)
            parent = raw_parent if parent_is_ticker else (normalize_name(raw_parent) or raw_parent)
            if parent_is_ticker:
                self._known_tickers.add(parent)
            ids: Dict[str, str] = {}
            if link.child_lei:
                ids["LEI"] = link.child_lei
            self.register_entity(CanonicalEntityRecord(
                canonical_id=norm,
                name=link.subsidiary_name,
                entity_type="Company",
                identifiers=ids,
                parent_ticker=parent if parent_is_ticker else None,
                source=link.source,
            ))
            self._parent_of[norm] = (parent, link.relationship, link.confidence)
            parsed_pct = _parse_ownership_pct(link.ownership_pct) if link.ownership_pct is not None else None
            if parsed_pct is not None:
                self._ownership_pct[norm] = parsed_pct
            self._add_owner_edge(norm, parent, link.relationship, parsed_pct)
            if link.parent_lei:
                self._by_identifier[("LEI", link.parent_lei)] = parent
            if link.parent_cik:
                self._by_identifier[("CIK", link.parent_cik)] = parent
            self._subsidiary_links.append(link)
            added += 1
        return added

    def add_opensanctions(self, records: Iterable[Mapping[str, Any]]) -> int:
        raw_list = [r for r in (records or []) if isinstance(r, Mapping)]
        entities, relations = parse_opensanctions_entities(raw_list)
        id_to_norm: Dict[str, str] = {}
        for ent in entities:
            self.register_entity(ent)
            norm = normalize_name(ent.name) or ent.canonical_id
            id_to_norm[ent.canonical_id] = norm
            if norm:
                id_to_norm[norm] = norm
        # Link raw OpenSanctions entity ids to normalized keys and extract Ownership percentages.
        ownership_pcts: Dict[Tuple[str, str], float] = {}
        for rec in raw_list:
            schema = str(rec.get("schema") or "")
            rid = str(rec.get("id") or "").strip()
            props = rec.get("properties") if isinstance(rec.get("properties"), dict) else {}
            if schema == "Ownership":
                pct = _parse_ownership_pct(_first_prop(props, "percentage"))
                if pct is not None:
                    for asset in _all_props(props, "asset"):
                        for owner in _all_props(props, "owner"):
                            ownership_pcts[(asset, owner)] = pct
                continue
            nm = _first_prop(props, "name", "alias") or str(rec.get("caption") or "").strip()
            if rid and nm:
                id_to_norm[rid] = normalize_name(nm) or rid
        for child_id, pred, parent_id in relations:
            if pred in ("OWNED_BY", "AFFILIATED_WITH"):
                cnorm = id_to_norm.get(child_id, normalize_name(child_id))
                pnorm = id_to_norm.get(parent_id, normalize_name(parent_id))
                if cnorm and pnorm and cnorm != pnorm:
                    conf = 0.90 if pred == "OWNED_BY" else 0.75
                    self._parent_of.setdefault(cnorm, (pnorm, pred, conf))
                    pct = ownership_pcts.get((child_id, parent_id))
                    if pct is not None:
                        self._ownership_pct[cnorm] = pct
                    self._add_owner_edge(cnorm, pnorm, pred, pct)
        return len(entities)

    def add_bis_csl(self, records: Iterable[Mapping[str, Any]]) -> int:
        """Index U.S. Trade.gov Consolidated Screening List (BIS Entity List, MEU, ITAR, etc.)."""
        entities = parse_bis_csl_records(records)
        for ent in entities:
            self.register_entity(ent)
        return len(entities)

    def _walk_to_parent(self, start_key: str) -> Tuple[Optional[str], Tuple[str, ...], float]:
        chain: List[str] = [start_key]
        visited: Set[str] = {start_key}
        conf = 1.0
        cur = start_key
        while cur in self._parent_of:
            nxt, _rel, edge_conf = self._parent_of[cur]
            conf = min(conf, edge_conf)
            if nxt in visited:
                break
            chain.append(nxt)
            visited.add(nxt)
            if nxt in self._known_tickers:
                return nxt, tuple(chain), conf
            cur = nxt
        rec = self._by_norm.get(cur)
        if rec and rec.parent_ticker:
            if rec.parent_ticker not in chain:
                chain.append(rec.parent_ticker)
            return rec.parent_ticker, tuple(chain), conf
        if cur in self._known_tickers:
            return cur, tuple(chain), conf
        return None, tuple(chain), conf

    def resolve_to_parent(
        self,
        raw: Any,
        *,
        identifiers: Optional[Mapping[str, Any]] = None,
        allow_phonetic: bool = False,
        allow_ticker: bool = True,
    ) -> Optional[ResolutionMatch]:
        """Resolve a company, subsidiary, vessel, shell, or identifier to its canonical entity & parent ticker.

        `allow_ticker=False` is for running text (a case caption, a rule title), where "Cook" or "All" is a word, not a symbol.
        """
        # 1. Exact normalized identifier lookup.
        for id_kind, id_val in (identifiers or {}).items():
            nid = normalize_identifier(id_kind, id_val)
            if not nid:
                continue
            hit = self._by_identifier.get((id_kind.upper(), nid))
            if hit:
                parent, chain, conf = self._walk_to_parent(hit)
                rec = self._by_norm.get(hit)
                is_sanc, sanc_tier, progs = self._resolve_sanction_status(hit, chain)
                return ResolutionMatch(
                    query=str(raw or nid),
                    canonical_id=parent or (rec.canonical_id if rec else hit),
                    parent_ticker=parent,
                    entity_type=rec.entity_type if rec else "Company",
                    matched_via=f"identifier:{id_kind.upper()}",
                    chain=chain,
                    identifiers=dict(rec.identifiers) if rec else {id_kind.upper(): nid},
                    confidence=conf,
                    sanctioned=is_sanc,
                    sanction_programs=progs,
                    sanction_tier=sanc_tier,
                )

        text = str(raw or "").strip()
        if not text:
            return None

        # Check if raw text itself is a known ticker (and not an intermediate subsidiary with its own parent).
        upper = _strip_decoration(text).upper()
        if allow_ticker and upper in self._known_tickers and upper not in self._parent_of:
            is_sanc, sanc_tier, progs = self._resolve_sanction_status(upper, (upper,))
            return ResolutionMatch(
                query=text,
                canonical_id=upper,
                parent_ticker=upper,
                entity_type="Company",
                matched_via="ticker",
                chain=(upper,),
                identifiers={"ticker": upper},
                confidence=1.0,
                sanctioned=is_sanc,
                sanction_programs=progs,
                sanction_tier=sanc_tier,
            )

        # 2. Exact normalized name / override / subsidiary lookup.
        norm = normalize_name(text)
        if not allow_ticker and upper in self._known_tickers and norm not in self._parent_of:
            # Each record is also indexed under its symbol; in running text that is only a match when it is the company's name too.
            named = self._by_norm.get(norm)
            if named is None or normalize_name(named.name) != norm:
                return None
        if norm and (norm in self._parent_of or norm in self._by_norm):
            parent, chain, conf = self._walk_to_parent(norm)
            rec = self._by_norm.get(norm)
            is_sanc, sanc_tier, progs = self._resolve_sanction_status(norm, chain)
            return ResolutionMatch(
                query=text,
                canonical_id=parent or (rec.canonical_id if rec else norm),
                parent_ticker=parent,
                entity_type=rec.entity_type if rec else "Company",
                matched_via="exact_normalized",
                chain=chain,
                identifiers=dict(rec.identifiers) if rec else {},
                confidence=conf,
                sanctioned=is_sanc,
                sanction_programs=progs,
                sanction_tier=sanc_tier,
            )

        # 3. Order-invariant token fingerprint (only when unambiguous).
        fp = token_fingerprint(text)
        if fp and len(self._by_fingerprint.get(fp, ())) == 1:
            hit = self._by_fingerprint[fp][0]
            parent, chain, conf = self._walk_to_parent(hit)
            rec = self._by_norm.get(hit)
            is_sanc, sanc_tier, progs = self._resolve_sanction_status(hit, chain)
            return ResolutionMatch(
                query=text,
                canonical_id=parent or (rec.canonical_id if rec else hit),
                parent_ticker=parent,
                entity_type=rec.entity_type if rec else "Company",
                matched_via="token_fingerprint",
                chain=chain,
                identifiers=dict(rec.identifiers) if rec else {},
                confidence=round(conf * 0.95, 4),
                sanctioned=is_sanc,
                sanction_programs=progs,
                sanction_tier=sanc_tier,
            )

        # 4. Optional phonetic fallback (strictly single-candidate match, >= 2 tokens to avoid collisions).
        if allow_phonetic and norm and len(norm.split()) >= 2:
            pk = phonetic_key(text)
            if pk and len(self._by_phonetic.get(pk, ())) == 1:
                hit = self._by_phonetic[pk][0]
                parent, chain, conf = self._walk_to_parent(hit)
                rec = self._by_norm.get(hit)
                is_sanc, sanc_tier, progs = self._resolve_sanction_status(hit, chain)
                return ResolutionMatch(
                    query=text,
                    canonical_id=parent or (rec.canonical_id if rec else hit),
                    parent_ticker=parent,
                    entity_type=rec.entity_type if rec else "Company",
                    matched_via="phonetic",
                    chain=chain,
                    identifiers=dict(rec.identifiers) if rec else {},
                    confidence=round(conf * 0.80, 4),
                    sanctioned=is_sanc,
                    sanction_programs=progs,
                    sanction_tier=sanc_tier,
                )
        return None

    def build_graph_proposals(self) -> List[Dict[str, Any]]:
        """Emit governed Topics.ONTOLOGY_PROPOSALS payloads for Neo4j GraphSupervisor."""
        from shared.models.ontology import VALID_PREDICATES
        from shared.utils.edge_proposals import refusal_reason

        proposals: List[Dict[str, Any]] = []
        seen_edges: Set[Tuple[str, str, str]] = set()
        for link in self._subsidiary_links:
            src = normalize_name(link.subsidiary_name)
            dst = link.parent_ticker.upper()
            if not src or not dst or src == dst:
                continue
            rel_name = link.relationship if link.relationship != "ALIAS_OF" else "AFFILIATED_WITH"
            if rel_name not in VALID_PREDICATES or refusal_reason(rel_name, src, dst, link.source) is not None:
                continue
            key = (src, rel_name, dst)
            if key in seen_edges:
                continue
            seen_edges.add(key)
            props: Dict[str, Any] = {"source": link.source}
            if link.jurisdiction:
                props["jurisdiction"] = link.jurisdiction
            if link.child_lei:
                props["child_lei"] = link.child_lei
            if link.parent_lei:
                props["parent_lei"] = link.parent_lei
            if link.parent_cik:
                props["parent_cik"] = link.parent_cik
            if link.ownership_pct is not None:
                props["ownership_pct"] = link.ownership_pct
            proposals.append({
                "entity_id": src,
                "action": "LINK_ENTITY",
                "source": link.source,
                "data": {
                    "source_label": "Company",
                    "target_id": dst,
                    "target_label": "Company",
                    "relation_type": rel_name,
                    "confidence": link.confidence,
                    "weight": link.confidence,
                    "properties": props,
                },
            })
        for ent_norm, programs in self._sanctions.items():
            rec = self._by_norm.get(ent_norm)
            src_label = rec.entity_type if rec else "Company"
            tier = self._sanction_tiers.get(ent_norm, "direct")
            rel_name = "SANCTIONED_BY" if tier in ("direct", "control_50pct") else "AFFILIATED_WITH"
            if rel_name not in VALID_PREDICATES:
                continue
            for prog in sorted(programs):
                if refusal_reason(rel_name, ent_norm, prog, "opensanctions") is not None:
                    continue
                key = (ent_norm, rel_name, prog)
                if key in seen_edges:
                    continue
                seen_edges.add(key)
                proposals.append({
                    "entity_id": ent_norm,
                    "action": "LINK_ENTITY",
                    "source": "opensanctions",
                    "data": {
                        "source_label": src_label,
                        "target_id": prog,
                        "target_label": "Sanction",
                        "relation_type": rel_name,
                        "confidence": 0.99 if tier == "direct" else (0.90 if tier == "control_50pct" else 0.70),
                        "weight": 0.99 if tier == "direct" else (0.90 if tier == "control_50pct" else 0.70),
                        "properties": {
                            "source": "opensanctions",
                            "program": prog,
                            "sanction_tier": tier,
                        },
                    },
                })
        return proposals

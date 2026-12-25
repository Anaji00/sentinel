"""
shared/utils/sanctions.py
 
Single source of truth for sanctions keyword matching and MMSI→country mapping.
 
FIX (code review): Previously check_sanctions() and MMSI_COUNTRY were defined
  in enrichers/maritime.py AND entity_resolver.py — two copies that would
  inevitably drift. Both files now import from here.
 
Phase 2: replace keyword matching with full OFAC SDN list sync
  (daily download from https://sanctionslist.ofac.treas.gov/Home/SdnList)
  and fuzzy name matching.
"""

import logging
import math
import csv
import re
from difflib import SequenceMatcher
from io import StringIO
from typing import List

logger = logging.getLogger("shared.sanctions")

# The synced OFAC list in Redis: written by enrichment's ofac_sync, read there and by collector-ships.
SANCTIONS_KEY = "sentinel:config:sanctions"

try:
    import ahocorasick
    HAS_AHOCORASICK = True
except ImportError:
    HAS_AHOCORASICK = False

# ── Matching discipline ───────────────────────────────────────────────────────
# A vessel name is matched against sanctions keywords by containment. Two rules
# below exist because the naive form of that test produced 812 falsely flagged
# vessels from 243 keywords, 336 of them from four-character tokens:
#
#   "ific" matched PACIFIC.  "chem" matched every chemical tanker.
#   "star", "atlas", "titan", "maria", "lily" are the commonest words in
#   merchant-vessel naming and are also surnames on the SDN list.
#
# MIN_SYNCED_KEYWORD_LEN  — an auto-synced alias shorter than this cannot
#   identify anything on its own. The curated list below is exempt: "irgc",
#   "dprk" and "nioc" are short *because* they are unambiguous.
# Word-boundary verification — the automaton finds substrings, so every hit is
#   re-checked against token boundaries before it counts. This is what stops
#   "ific" inside "PACIFIC" while still matching "PACIFIC" as a whole word.
MIN_SYNCED_KEYWORD_LEN = 8

# SDN entries typed as individuals are people. Matching a person's surname
# against a ship's name is what produced most of the false positives, so the
# sync keeps only vessel and entity (company) rows.
OFAC_MATCHABLE_TYPES = {"vessel", "entity", "-0-", ""}

SANCTIONED_KEYWORDS = [
    # Iran
    "irgc", "iran", "quds", "nioc", "sepah", "national iranian oil", "naftiran", "iranian oil", "iranian petroleum", "iranian shipping", "iranian maritime", "irisl",
    # North Korea
    "ocean maritime management", "ocean maritime", "korea national insurance", "dprk",
    # Russia
    "novorossiysk", "sovcomflot", "gazprom", "rosneft", "lukoil", "transneft", "wagner", "rostec", "sberbank", "vtb", "uralvagonzavod",
    # Syria
    "syrian arab", "general organization for refining",
    # Venezuela
    "pdvsa", "petroleos de venezuela",
]

# MMSI MID (Maritime Identification Digit) prefix → ISO 3166-1 alpha-2
# Full table: https://www.itu.int/en/ITU-R/terrestrial/fmd/Pages/mid.aspx
MMSI_COUNTRY: dict = {
    # 450-478 and 601-679 checked against the ITU Table of Maritime Identification Digits, 30 Nov 2026. Most of
    # the African block was shifted by one or more codes.
    "201":"AL","203":"AT","209":"CY","210":"CY","211":"DE","212":"CY",
    "213":"SM","215":"MT","218":"DE","219":"DK","220":"DK","224":"ES",
    "225":"ES","226":"FR","227":"FR","228":"FR","229":"MT","230":"FI",
    "231":"FO","232":"GB","233":"GB","234":"GB","235":"GB","236":"GI",
    "237":"GR","238":"HR","239":"GR","240":"GR","241":"GR","242":"MA",
    "244":"NL","245":"NL","246":"NL","247":"IT","248":"MT","249":"MT",
    "250":"IE","251":"IS","252":"LI","253":"LU","254":"MC","255":"PT",
    "256":"MT","257":"NO","258":"NO","259":"NO","261":"PL","263":"PT",
    "264":"RO","265":"SE","266":"SE","270":"CZ","271":"TR","272":"UA",
    "273":"RU","275":"LV","276":"EE","277":"LT","278":"SI","279":"RS",
    "301":"AG","303":"US","304":"AG","305":"AG","306":"CW","307":"AW",
    "308":"BS","309":"BS","310":"BM","311":"BS","312":"BZ","314":"BB",
    "316":"CA","319":"KY","321":"CR","323":"CU","325":"DM","327":"DO",
    "329":"GP","330":"GD","331":"GL","332":"GT","334":"HN","336":"HT",
    "338":"US","339":"JM","341":"KN","343":"LC","345":"MX","347":"MQ",
    "348":"MS","350":"NI","351":"PA","352":"PA","353":"PA","354":"PA",
    "355":"PA","356":"PA","357":"PA","358":"PR","359":"SV","361":"PM",
    "362":"TT","364":"TC","366":"US","367":"US","368":"US","369":"US",
    "370":"PA","371":"PA","372":"PA","373":"PA","374":"PA","375":"VC",
    "376":"VC","377":"VC","378":"VG","379":"VI","401":"AF","403":"SA",
    "405":"BD","408":"BH","410":"BT","412":"CN","413":"CN","414":"CN",
    "416":"TW","417":"LK","419":"IN","422":"IR","423":"AZ","425":"IQ",
    "428":"IL","431":"JP","432":"JP","434":"TM","436":"KZ","437":"UZ",
    "438":"JO","440":"KR","441":"KR","443":"PS","445":"KP","447":"KW",
    "450":"LB","451":"KG","453":"MO","455":"MV","457":"MN","459":"NP",
    "461":"OM","463":"PK","466":"QA","468":"SY","470":"AE","471":"AE",
    "472":"TJ","473":"YE","475":"YE","477":"HK","478":"BA","503":"AU",
    "506":"MM","508":"BN","510":"FM","511":"PW","512":"NZ","514":"KH",
    "515":"KH","516":"CX","518":"CK","520":"FJ","523":"CC","525":"ID",
    "529":"KI","531":"LA","533":"MY","536":"MP","538":"MH","540":"NC",
    "542":"NZ","544":"NR","546":"PF","548":"PH","553":"PG","555":"PN",
    "557":"SB","559":"WS","561":"SG","563":"SG","564":"SG","565":"SG",
    "566":"SG","567":"TH","570":"TO","572":"TV","574":"VN","576":"VU",
    "578":"WF","601":"ZA","603":"AO","605":"DZ","607":"TF","608":"SH",
    "609":"BI","610":"BJ","611":"BW","612":"CF","613":"CM","615":"CG",
    "616":"KM","617":"CV","618":"TF","619":"CI","620":"KM","621":"DJ",
    "622":"EG","624":"ET","625":"ER","626":"GA","627":"GH","629":"GM",
    "630":"GW","631":"GQ","632":"GN","633":"BF","634":"KE","635":"TF",
    "636":"LR","637":"LR","638":"SS","642":"LY","644":"LS","645":"MU",
    "647":"MG","649":"ML","650":"MZ","654":"MR","655":"MW","656":"NE",
    "657":"NG","659":"NA","660":"RE","661":"RW","662":"SD","663":"SN",
    "664":"SC","665":"SH","666":"SO","667":"SL","668":"ST","669":"SZ",
    "670":"TD","671":"TG","672":"TN","674":"TZ","675":"UG","676":"CD",
    "677":"TZ","678":"ZM","679":"ZW",
}

_automaton = None

# The keywords actually in force, which is not the same list as the constant.
#
# The fuzzy branch and the no-automaton fallback both iterated
# `SANCTIONED_KEYWORDS` -- the 31 hardcoded terms, 17 of them long enough to be
# fuzzy-eligible. Meanwhile `fetch_and_sync_ofac_sdn_list` downloads the
# Treasury SDN list and passes thousands of names to `_init_automaton`, which
# feeds the *exact* path only. So exact matching covered the synced universe
# and variant matching covered seventeen names, which is not a threshold
# problem or a scoring problem -- those names were never offered to it.
#
# Set by _init_automaton from the same list the automaton gets, so the two
# paths cannot describe different sanctions universes.
_active_keywords: List[str] = list(SANCTIONED_KEYWORDS)

# The curated list is trusted at any length; anything the sync adds must earn
# its place. Held as a set so the length rule can exempt exactly these.
_CURATED = {k.lower() for k in SANCTIONED_KEYWORDS}

# How few keywords a sync can return before it is treated as a failed download
# rather than a shorter list. The real file gave 13,381 on 4 Nov 2026.
MIN_PLAUSIBLE_SYNC = 5000


def sync_is_plausible(new_count: int, current_count: int = 0) -> bool:
    """Whether a downloaded list may replace the one in force."""
    return new_count >= MIN_PLAUSIBLE_SYNC and new_count >= current_count // 2


def _hit_is_evidence(keyword: str, name_lower: str) -> bool:
    """Whether a boundary-checked hit says anything about this name.

    A curated term is unambiguous and a multi-word entry is distinctive, so both
    count wherever they appear. A single word off the synced list counts only as
    the whole name: `alexandra` and `brilliance` are real SDN vessels, and that
    says nothing about ALEXANDRA MAERSK or STRAITS BRILLIANCE.
    """
    k = keyword.lower()
    return k in _CURATED or " " in k or k == name_lower


def is_usable_keyword(kw: str) -> bool:
    """Can this keyword identify a sanctioned party on its own?

    A curated term is trusted however short -- "irgc" and "dprk" are short
    because they are unambiguous. A synced alias has to be long enough that
    matching it is evidence: a four-letter token is a fragment or a surname,
    and both produce false positives at scale.
    """
    k = (kw or "").strip().lower()
    if not k:
        return False
    if k in _CURATED:
        return True
    if len(k) >= MIN_SYNCED_KEYWORD_LEN:
        return True
    # Two or more words is distinctive even when short ("bank melli").
    return len(k.split()) >= 2 and len(k) >= 6


# ── Fuzzy candidate index ─────────────────────────────────────────────────────
# Which keywords could possibly score the threshold against a given name.
#
# Offering the fuzzy loop the whole synced list is correct and unaffordable:
# measured in the running enricher against the real SDN download, 13,187
# fuzzy-eligible keywords cost 1,367 ms for a single check_sanctions call --
# 615% of one core at the 4.5 events/s this pipeline runs at, on a service
# limited to four. The loop has to see the whole list and must not touch most
# of it.
#
# The score is the ratio of the two token-sorted strings, which is 2*M/T with M
# no longer than the shorter string, so 2*min(la,lb)/(la+lb) is an upper bound that
# depends only on lengths. Nothing outside that window can reach the threshold.
_fuzzy_terms: List[str] = []          # keyword, by index
_fuzzy_joined: List[str] = []         # its tokens, sorted and rejoined
_fuzzy_by_len: dict = {}              # len(joined) -> [index, ...]

# Names repeat constantly on this platform -- the same vessel reports a position
# every few seconds -- so the fuzzy verdict for a name is computed once and
# reused until the keyword list changes. Bounded, and cleared by a rebuild,
# because a cache that outlives the list it was computed from would keep
# answering from a retired sanctions universe.
_FUZZY_CACHE_MAX = 20_000
_fuzzy_cache: dict = {}


def _build_fuzzy_index(keywords: List[str]) -> None:
    global _fuzzy_terms, _fuzzy_joined, _fuzzy_by_len
    terms, joined, by_len = [], [], {}
    for kw in keywords:
        k = (kw or "").strip().lower()
        if len(k) < MIN_SYNCED_KEYWORD_LEN:
            continue
        toks = sorted(set(k.split()))
        if not toks:
            continue
        j = " ".join(toks)
        idx = len(terms)
        terms.append(kw)
        joined.append(j)
        by_len.setdefault(len(j), []).append(idx)
    _fuzzy_terms, _fuzzy_joined, _fuzzy_by_len = terms, joined, by_len
    _fuzzy_cache.clear()


def _fuzzy_candidates(joined_len: int, threshold: float) -> set:
    """Indices of keywords that could reach `threshold` (0-100) for this name."""
    out = set()
    if joined_len > 0 and _fuzzy_by_len:
        # 2*min(a,b)/(a+b) >= thr, solved for b on each side of a. As a fraction:
        # this was handed 92, which made the window empty, so until 4 Nov 2026 only
        # names sharing a whole word with an entry were ever compared at all.
        thr = threshold / 100.0
        lo = int(math.ceil(thr * joined_len / (2.0 - thr)))
        hi = int(math.floor(joined_len * (2.0 - thr) / thr))
        for L in range(max(lo, 1), hi + 1):
            hits = _fuzzy_by_len.get(L)
            if hits:
                out.update(hits)
    return out


# Sanctioned vessels by what identifies the hull. Treasury's vessel rows carry an
# IMO on 1,553 of 1,568 and an MMSI on 833 (4 Nov 2026), and a name match cannot see
# a renamed ship: 470132000 is listed as WHALES DIAMOND and sails as SPEARFISH ANN 2.
#
# `names` holds the vessel names too short for the keyword list. They count only as
# a ship's whole name, and only as a name: 73 of 8,785 real ships shared one, among
# them ATLAS, DIAMOND and FORTUNE, so it is flagged without a sanctions claim.
_IMO_RE = re.compile(r"\bIMO\s*(\d{7})\b", re.IGNORECASE)
_MMSI_RE = re.compile(r"\bMMSI\s*(\d{9})\b", re.IGNORECASE)
_vessel_index: dict = {"imo": {}, "mmsi": {}, "names": set()}


def build_vessel_index(sdn_csv: str, alt_csv: str = "") -> dict:
    """{"imo": {id: name}, "mmsi": {id: name}, "names": [short names]} from Treasury's files.

    SDN columns: ent_num, name, type, program, title, call sign, vessel type, tonnage,
    GRT, flag, owner, remarks. ALT columns: ent_num, alt_num, alt_type, alt_name.
    """
    def clean(value: str) -> str:
        return value.strip(' "\'').lower()

    imo, mmsi, names, owners = {}, {}, set(), set()
    for row in csv.reader(StringIO(sdn_csv or "")):
        if len(row) <= 2 or clean(row[2]) != "vessel":
            continue
        owners.add(row[0].strip())
        name = clean(row[1])
        remarks = row[11] if len(row) > 11 else ""
        imo.update({x: name for x in _IMO_RE.findall(remarks)})
        mmsi.update({x: name for x in _MMSI_RE.findall(remarks)})
        if name and not is_usable_keyword(name):
            names.add(name)
    for row in csv.reader(StringIO(alt_csv or "")):
        if len(row) > 3 and row[0].strip() in owners:
            alias = clean(row[3])
            if alias and not is_usable_keyword(alias):
                names.add(alias)
    return {"imo": imo, "mmsi": mmsi, "names": sorted(names)}


def set_vessel_index(index: dict) -> None:
    """Put a built index in force, as one swap."""
    global _vessel_index
    index = index or {}
    _vessel_index = {"imo": dict(index.get("imo") or {}), "mmsi": dict(index.get("mmsi") or {}),
                     "names": set(index.get("names") or [])}


def _matches_on_boundary(haystack: str, needle: str, end_index: int) -> bool:
    """Verify an automaton hit sits on token boundaries.

    Aho-Corasick reports substrings, which is how "ific" was matching PACIFIC.
    The characters either side of the hit must not be alphanumeric for it to be
    a genuine name match rather than a fragment of a longer word.
    """
    start = end_index - len(needle) + 1
    if start > 0 and haystack[start - 1].isalnum():
        return False
    after = end_index + 1
    if after < len(haystack) and haystack[after].isalnum():
        return False
    return True


def _init_automaton(keywords: List[str] = None):
    global _automaton, _active_keywords
    keywords_to_load = keywords if keywords is not None else SANCTIONED_KEYWORDS

    # Recorded before the ahocorasick guard, deliberately: the slow fallback
    # path runs precisely when the automaton could not be built, and it needs
    # the same universe the fast path would have had.
    _active_keywords = [k for k in keywords_to_load if is_usable_keyword(k)]
    _build_fuzzy_index(_active_keywords)

    if not HAS_AHOCORASICK:
        return

    automaton = ahocorasick.Automaton()

    loaded = 0
    for idx, kw in enumerate(keywords_to_load):
        if not is_usable_keyword(kw):
            continue
        automaton.add_word(kw.lower(), (idx, kw))
        loaded += 1

    if loaded == 0:
        # Never leave the matcher with an empty automaton: an automaton that
        # matches nothing and one that was never built are indistinguishable at
        # the call site, and the second falls through to the slow path.
        logger.warning("No usable sanctions keywords after filtering; keeping previous automaton.")
        return

    automaton.make_automaton()
    _automaton = automaton  # Atomic pointer swap
    logger.info(
        "Sanctions automaton built with %d usable keyword(s) of %d supplied.",
        loaded, len(keywords_to_load),
    )

if HAS_AHOCORASICK:
    _init_automaton() # Boot with hardcoded defaults

# ── Fuzzy matching ────────────────────────────────────────────────────────────
# How close a name has to be to a sanctioned one to be worth a flag.
#
# 92, and measured against the list that is actually in force rather than
# inherited. Over 13,187 fuzzy-eligible SDN keywords and 1,913 real vessel
# names the exact path does not flag:
#
#   threshold 95 ->  0 newly flagged
#   threshold 92 ->  0 newly flagged      <- here
#   threshold 90 ->  6 newly flagged
#   threshold 88 -> 14 newly flagged
#
# The six that appear at 90 are the exact failure this file's history is about,
# in a new form -- merchant-vessel naming words colliding with short SDN
# entries:
#
#   ETERNAL ACE         ~ "eternal peace"   91.7
#   AZOV CONFIDENCE     ~ "confidence p"    90.9
#   DOUBLE HAPPINESS    ~ "happiness i"     90.0
#   BOSPHORUS S         ~ "bosphorus gate dis ticaret limited sirketi"  90.0
#
# So a one-character transliteration like SOVKOMFLOT (90.0 against SOVCOMFLOT)
# is deliberately *not* caught. That is the trade this threshold makes and it
# is the conservative side of it: the flag drives the CRITICAL tier, and six
# innocent vessels raised to CRITICAL costs more than one variant missed.
# Re-measure before moving it -- the number is only as good as the last time it
# was run against the live SDN download.
FUZZY_MATCH_THRESHOLD = 92.0

# The variant half of sanctions screening, and it has to be present.
#
# This read `from rapidfuzz import fuzz` inside a bare try/except that set a
# flag and logged nothing. rapidfuzz is declared in no requirements file and is
# in no image, so the flag was False in every deployment and the whole fuzzy
# branch below has never executed. Measured live in the running enricher:
#
#   SOVCOMFLOT  -> ['sanctioned_ofac', 'sanctioned_kw:sovcomflot']
#   SOVKOMFLOT  -> no flags
#
# One transliteration character, and shadow-fleet naming is exactly where
# transliteration varies. The flag it would have raised drives the CRITICAL
# tier, so the failure was not "fewer matches" -- it was that the platform's
# top severity was unreachable for any name spelled a little differently from
# the Treasury file, with nothing anywhere saying the capability was off.
#
# Implemented on difflib rather than by adding the dependency: CLAUDE.md's rule
# is that a third-party package is not added where the standard library serves.
#
# Whole names, compared token-sorted. This was token_set_ratio, which gives 100 to
# any name contained in an entry, so ANASTASIA matched "ignatova, anastasia
# mikhailovna" and UNISTREAM matched a bank. The exact path already handles a
# complete entry inside a longer name; this path is for spelling variants.
def _closest_entry(joined_name: str):
    """(keyword, score 0-100) of the entry nearest this token-sorted name.

    Called only for a name not seen before, and it can be offered thousands of
    entries, so one matcher is reused and each entry must first pass difflib's two
    cheap upper bounds, the same order difflib.get_close_matches uses.
    """
    best_kw, best = None, FUZZY_MATCH_THRESHOLD / 100.0
    matcher = SequenceMatcher(None, "", joined_name, autojunk=False)
    for idx in _fuzzy_candidates(len(joined_name), FUZZY_MATCH_THRESHOLD):
        matcher.set_seq1(_fuzzy_joined[idx])
        if matcher.real_quick_ratio() < best or matcher.quick_ratio() < best:
            continue
        score = matcher.ratio()
        if score >= best:
            best_kw, best = _fuzzy_terms[idx], score
    return best_kw, best * 100.0


FUZZY_BACKEND = "difflib"

# Always true now. Kept as a name because callers and tests read it, and
# because a future backend that genuinely cannot load should say so here
# rather than silently disabling a control.
HAS_RAPIDFUZZ = True

logger.info(
    "Sanctions fuzzy matching enabled via %s (threshold %.0f, minimum keyword "
    "length %d).",
    FUZZY_BACKEND, FUZZY_MATCH_THRESHOLD, MIN_SYNCED_KEYWORD_LEN,
)

def rebuild_sanctions_from_list(keywords: List[str]):
    """Triggered by Enrichment Service when Redis pushes new OFAC payload."""
    if HAS_AHOCORASICK and keywords:
        _init_automaton(keywords)
        logger.info(f"Sanctions automaton successfully rebuilt in memory with {len(keywords)} keywords.")

async def fetch_and_sync_ofac_sdn_list():
    """
    Downloads and updates OFAC SDN list keywords into memory via Treasury CSV streams.
    """
    try:
        from services.enrichment.ofac_sync import fetch_ofac_lists
        keywords, vessels = await fetch_ofac_lists()
        if sync_is_plausible(len(keywords or []), len(_active_keywords)):
            all_keywords = list(set(SANCTIONED_KEYWORDS + keywords))
            rebuild_sanctions_from_list(all_keywords)
            set_vessel_index(vessels)
            logger.info(f"✅ OFAC SDN list synced successfully. Total entities: {len(all_keywords)}")
            return all_keywords
    except Exception as e:
        logger.warning(f"OFAC SDN dynamic sync skipped (offline/timeout): {e}")
    return list(_active_keywords)

def _flag_state_flags(mmsi: str) -> List[str]:
    """The flag raised by the country code that starts an MMSI."""
    prefix = (mmsi or "")[:3]
    # High risk: Iran (422), DPRK (442, 445), Russia (273), Syria (468), Cuba (323), Venezuela (775)
    # High-risk shadow fleet FoCs: Cameroon (613), Gabon (626), Palau (511), Zanzibar/Tanzania (674, 677), Eswatini (669)
    # Until 30 Nov 2026 the list read 625, 670 and 666, which the ITU gives to Eritrea, Chad and Somalia.
    if prefix in ("422", "442", "445", "273", "468", "323", "775", "613", "626", "511", "674", "677", "669"):
        return ["sanctions_adjacent_flag_state"]
    return []


# Curated terms that are also a country, a city, a surname or a team: right for a ship's name, not for prose. In a headline they count only
# beside a word about sanctions. "Iran beat Qatar in Asian Cup qualifier" and "Honus Wagner baseball card" both scored 0.85 (24 Dec 2026).
_AMBIGUOUS_IN_PROSE = frozenset({"iran", "wagner", "quds", "sepah", "novorossiysk", "iranian oil", "iranian petroleum", "iranian shipping",
                                 "iranian maritime", "syrian arab", "ocean maritime"})
_NAMED_FORCE = re.compile(r"\b(?:quds force|wagner (?:group|mercenar\w+|fighters?|forces?)|bank sepah)\b", re.IGNORECASE)
_SANCTIONS_WORD = re.compile(r"\b(?:sanction(?:s|ed|ing)?|ofac|sdn list|blacklist(?:s|ed|ing)?|embargo(?:es|ed)?|asset freezes?|shadow fleet)\b",
                             re.IGNORECASE)


def headline_sanctions(text: str) -> List[str]:
    """The sanctions flags of a news text: a listed organisation it names, or a sanctioned country or force where it speaks of sanctions.

    A ship is screened by its whole name (`check_sanctions`); a headline is prose, so an entry counts only where it is written as a name,
    and the close-spelling comparison, which is between whole names, is not made at all.
    """
    prose = str(text or "")
    low = prose.lower()
    if not low.strip():
        return []
    if _automaton is not None:
        spans = [(end - len(kw) + 1, kw) for end, (_, kw) in _automaton.iter(low) if _matches_on_boundary(low, kw.lower(), end)]
    else:
        spans = [(m.start(), kw) for kw in _active_keywords
                 for m in re.finditer(rf"(?<![0-9a-z]){re.escape(kw.lower())}(?![0-9a-z])", low)]
    # The original letters, so "bank melli" in a sentence and "Bank Melli" the bank can be told apart. A few characters change length in
    # lower case; the offsets then do not line up, and the text is read without that test.
    aligned = len(low) == len(prose)
    about_sanctions = bool(_SANCTIONS_WORD.search(prose))
    best = None
    for start, kw in spans:
        k = kw.lower()
        if k in _AMBIGUOUS_IN_PROSE:
            counts = about_sanctions or bool(_NAMED_FORCE.search(prose))
        else:
            counts = (k in _CURATED or " " in k) and (not aligned or prose[start].isupper())
        if counts and (best is None or len(kw) > len(best)):
            best = kw
    return ["sanctioned_ofac", f"sanctioned_kw:{best}"] if best else []


def check_sanctions(name: str, mmsi: str = "", imo: str = "") -> List[str]:
    """
    Return list of flag strings for a vessel/aircraft/entity.
    Checks name against known sanctioned keywords (via Aho-Corasick & fuzzy ratio)
    and MMSI prefix against sanctioned flag states.

    Returns empty list if no flags.
    """
    flags = []
    # Before the name, which a ship need not report: the identifiers are the evidence.
    for kind, value in (("mmsi", str(mmsi or "").strip()), ("imo", str(imo or "").strip())):
        listed_as = _vessel_index[kind].get(value)
        if listed_as:
            if "sanctioned_ofac" not in flags:
                flags.append("sanctioned_ofac")
            flags.append(f"sanctioned_id:{kind}:{value}:{listed_as}")

    name_lower = (name or "").strip().lower()
    if not name_lower:
        return flags + _flag_state_flags(mmsi)       # no name to match, but the identifier still says which country's register

    # Only for a ship, which is what passing an identifier says.
    if (mmsi or imo) and name_lower in _vessel_index["names"]:
        flags.append(f"vessel_name_match:{name_lower}")

    # Every candidate hit is collected and the longest one wins. Breaking on the
    # first match recorded whichever term the automaton reached first, so a
    # vessel matching both a real entity and a junk token was tagged with
    # whichever came first in insertion order -- an arbitrary provenance on a
    # flag that drives the CRITICAL tier.
    matched_kw = None
    if _automaton is not None:
        # Aho-Corasick fast path: O(N) where N is length of name_lower.
        # Boundary-verified, because the automaton reports substrings.
        for end_index, (insert_order, original_value) in _automaton.iter(name_lower):
            if not _matches_on_boundary(name_lower, original_value.lower(), end_index):
                continue
            if not _hit_is_evidence(original_value, name_lower):
                continue
            if matched_kw is None or len(original_value) > len(matched_kw):
                matched_kw = original_value
    else:
        # Fallback slow path, held to the same two rules and the same universe.
        for kw in _active_keywords:
            if re.search(rf"(?<![0-9a-z]){re.escape(kw.lower())}(?![0-9a-z])", name_lower) and _hit_is_evidence(kw, name_lower):
                if matched_kw is None or len(kw) > len(matched_kw):
                    matched_kw = kw

    if matched_kw:
        if "sanctioned_ofac" not in flags:
            flags.append("sanctioned_ofac")
        flags.append(f"sanctioned_kw:{matched_kw}")

    # Fuzzy matching only where an exact match did not trigger, and only for
    # keywords long enough that near-misses mean something. The old guard was
    # len(kw) >= 5, which is below the length at which a token is distinctive.
    #
    # Over `_active_keywords`, not the hardcoded constant: the synced SDN list
    # is the sanctions universe, and offering the variant check seventeen
    # curated names made it a rounding error against the thing it exists for.
    if not matched_kw and len(name_lower) >= MIN_SYNCED_KEYWORD_LEN:
        cached = _fuzzy_cache.get(name_lower)
        if cached is not None:
            best_kw, best_score = cached
        else:
            joined_name = " ".join(sorted(set(name_lower.split())))
            best_kw, best_score = _closest_entry(joined_name)
            if len(_fuzzy_cache) >= _FUZZY_CACHE_MAX:
                _fuzzy_cache.clear()
            _fuzzy_cache[name_lower] = (best_kw, best_score)
        # The closest match, not the first one past the post. Breaking on the
        # first hit recorded whichever name the list happened to reach first,
        # which is the same arbitrary-provenance defect the exact path above
        # was already repaired for.
        if best_kw is not None and best_score >= FUZZY_MATCH_THRESHOLD:
            # A spelling that is close to a listed name is a lead, not a listing: it is recorded as
            # sanctioned_fuzzy ("similar" in sanctions_strength) but does not set sanctioned_ofac, the flag
            # that raises the tier. Only an identifier match (MMSI or IMO, above) or an exact listed name does.
            flags.append(f"sanctioned_fuzzy:{best_kw}")

    flags += _flag_state_flags(mmsi)

    return flags

def sanctions_strength(flags) -> str:
    """How much a ship's flags actually say: 'listed', 'similar', 'flag_state' or ''.

    All of them used to read as "sanctioned". 'identified' is the ship's own MMSI or
    IMO on the list; 'listed' is the name matching a list entry; 'similar' is a close
    spelling or a short listed name; 'flag_state' is only the country in the MMSI.
    """
    joined = [str(f) for f in flags or []]
    if any(f.startswith("sanctioned_id") for f in joined):
        return "identified"
    if any(f.startswith("sanctioned_kw") for f in joined):
        return "listed"
    if any(f.startswith(("sanctioned_fuzzy", "vessel_name_match")) for f in joined):
        return "similar"
    if "sanctions_adjacent_flag_state" in joined:
        return "flag_state"
    return ""


def mmsi_to_country(mmsi: str) -> str:
    """Return ISO 3166-1 alpha-2 country code for an MMSI, or empty string."""
    return MMSI_COUNTRY.get((mmsi or "")[:3], "")

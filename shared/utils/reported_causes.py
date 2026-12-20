"""Kinds of company event a headline states in its own words: a reported cause for a stock's move. Pure; no I/O, no model.

Built 17 Dec 2026 for the regime label's "no catalyst" fix (reports/No-catalyst label fix pre-registration - 17 Dec.md). The label
said "no adverse filing, surprise or catalyst found" while a headline naming the stock alone reported, say, a going-concern warning.
The hosted news scorer's event kinds were measured and found too loose (price-target tweaks and partnership releases read as causes),
so each kind here needs the event's own words. Not causes on their own: price targets, "reports results" (the earnings-reaction
input reads results), partnerships, launches, conference talks, board appointments, buybacks, dividends and donations.

The stake, strike and rating kinds reuse shared/utils/named_catalysts.py.
"""
from __future__ import annotations

import re
from typing import Iterable, List, Tuple

from shared.utils import named_catalysts as nc

_KINDS: Tuple[Tuple[str, re.Pattern], ...] = tuple((kind, re.compile(pattern, re.I)) for kind, pattern in (
    # Outlook or guidance raised, cut, withdrawn or suspended; reaffirmed is not a change.
    ("guidance", r"\b(?:rais(?:es|ed|ing|e)|lifts?|lifted|hikes?|hiked|boosts?|boosted|ups|upped|cuts?|lowers?|lowered|slash(?:es|ed)?|"
                 r"trims?|trimmed|reduces?|reduced|withdraws?|withdrew|withdrawn|pulls?|pulled|suspends?|suspended|scraps?|scrapped)\b"
                 r"(?:\s+\S+){0,5}?\s+(?:outlook|guidance|forecasts?)\b|"
                 r"\b(?:outlook|guidance|forecast)\s+(?:raised|lifted|cut|lowered|slashed|trimmed|withdrawn|pulled|suspended)\b"),
    # Added to or removed from a major index.
    ("index", r"\b(?:to\s+join|joins?|joining|added\s+to|to\s+be\s+added\s+to|will\s+be\s+added\s+to|removed\s+from|to\s+be\s+removed\s+from|"
              r"dropped\s+from|deleted\s+from|to\s+replace\s+\S+(?:\s+\S+){0,3}\s+in)\s+(?:the\s+)?"
              r"(?:S&P\s*(?:500|MidCap\s*400|SmallCap\s*600)|Nasdaq[- ]?100|Dow\s+Jones\s+Industrial\s+Average|Dow\b|Russell\s+(?:1000|2000|3000))"),
    # The chief executive, finance chief or chair leaving.
    ("executive", r"\b(?:CEO|chief\s+executive(?:\s+officer)?|CFO|chief\s+financial\s+officer|chair(?:man|woman)?)\b(?:\s+\S+){0,6}?\s+"
                  r"(?:steps?\s+down|stepping\s+down|resigns?|resigned|to\s+resign|quits?|ousted|fired|departs?|departing|to\s+depart|"
                  r"to\s+leave|leaves|leaving|to\s+exit|exits|retires?|to\s+retire|terminated|is\s+out)\b|"
                  r"\b(?:ousts?|fires?|removes?)\s+(?:its\s+)?(?:CEO|chief\s+executive|CFO|chief\s+financial\s+officer|chair(?:man|woman)?)\b"),
    # An investigation, probe, subpoena, charges, indictment or a regulator's suit.
    ("investigation", r"\bunder\s+(?:a\s+|an\s+)?(?:criminal\s+|federal\s+|civil\s+|antitrust\s+)?investigation\b|"
                      r"\b(?:criminal|federal|DOJ|SEC|FTC|antitrust|fraud|bribery|accounting|regulatory)\s+(?:investigation|probe|inquiry)\b|"
                      r"\bsubpoena(?:s|ed)?\b|\bindict(?:ed|ment)\b|"
                      r"\b(?:SEC|DOJ|FTC|Justice\s+Department|attorneys?\s+general|regulators?)\s+(?:sues?|sued|charges?|charged|files?\s+suit)\b|"
                      r"\braid(?:s|ed)?\b(?:\s+\S+){0,3}\s+(?:offices?|headquarters)\b"),
    # Going-concern doubt, bankruptcy, default, a missed payment, or a regulator closing the company.
    ("distress", r"\bgoing[- ]concern\b|\bsubstantial\s+doubt\b|\bmay\s+not\s+survive\b|\bchapter\s+(?:11|7|15)\b|"
                 r"\b(?:files?|filed|filing)\s+for\s+bankruptcy\b|\bbankruptcy\s+(?:filing|protection)\b|"
                 r"\bdefault(?:s|ed)?\s+on\b|\bmiss(?:es|ed)?\s+(?:an?\s+)?(?:interest|debt|bond|coupon|loan)\s+payments?\b|"
                 r"\b(?:regulators?|FDIC)\s+(?:close|closes|closed|shut|shuts|seize|seizes|seized)\b|\btaken\s+into\s+receivership\b"),
    # A crash, a grounding, a blowout, a whole-product recall, or a service outage.
    ("incident", r"\bground(?:s|ed|ing)?\b(?:\s+\S+){0,4}?\s+(?:fleet|jets?|planes?|aircraft|737s?|MAX)\b|"
                 r"\b(?:fleet|jets|planes|aircraft)\s+(?:\S+\s+){0,2}grounded\b|"
                 r"\b(?:plane|jet|train|helicopter|aircraft)\s+crash(?:es|ed)?\b|\bcrash(?:es|ed)?\s+(?:kills?|killing)\b|"
                 r"\bexplosion\s+at\b|\bblowout\b|\bderail(?:s|ed|ment)\b|\bdoor\s+(?:plug|panel)\b|"
                 r"\brecall(?:s|ed)?\s+(?:all|every|its\s+entire)\b|"
                 r"\b(?:global\s+|IT\s+|system\s+|network\s+|service\s+|cloud\s+|massive\s+|major\s+)?outages?\b"),
    # A delayed annual or quarterly report, or an auditor leaving.
    ("late_filing", r"\b(?:delays?|delayed|postpones?|postponed|fails?\s+to\s+file|failed\s+to\s+file|unable\s+to\s+(?:timely\s+)?file|"
                    r"won't\s+file|will\s+not\s+file)\b(?:\s+\S+){0,4}?\s+(?:annual\s+report|10-K|10-Q|quarterly\s+report|financial\s+statements)\b|"
                    r"\bNT\s+10-[KQ]\b|\bauditor\b(?:\s+\S+){0,4}?\s+(?:resigns?|resigned|quits?|dismissed|exits?|withdraws?)\b"),
    # A takeover bid, merger agreement, or reported acquisition talks.
    ("takeover", r"\b(?:agrees?|agreed|plans?|offers?|moves?|deal|set|bids?|seeks?)\s+to\s+(?:buy|acquire|merge)\b|\bto\s+acquire\b|"
                 r"\bto\s+be\s+(?:acquired|bought|taken\s+private)\b|\bmerger\s+agreement\b|\bdefinitive\s+agreement\b|"
                 r"\b(?:takeover|buyout|acquisition)\s+(?:bid|offer|approach|proposal)\b|\btender\s+offer\b|\bhostile\s+bid\b|"
                 r"\b(?:acquisition|takeover|merger|buyout|sale)\s+talks\b|\bin\s+talks\s+to\s+(?:buy|acquire|merge|sell)\b|"
                 r"\bexplor(?:es|ing|e)\s+(?:a\s+)?(?:sale|strategic\s+alternatives)\b|\bacquir(?:es|ed)\s+(?!\S*\s*(?:shares|stake|position)\b)"),
    # Deposit flight, a run, or losing a backer, lender or funding.
    ("funding", r"\bbank\s+run\b|\brun\s+on\s+(?:the\s+)?(?:\S+\s+){0,3}?(?:bank|deposits)\b|\bdeposit\s+(?:flight|outflows?|withdrawals?)\b|"
                r"\brules?\s+out\s+(?:any\s+)?(?:more|further|additional|new)?\s*(?:\S+\s+){0,3}?(?:funding|investment|capital|support)\b|"
                r"\b(?:pulls?|pulled|withdraws?|withdrew|cuts?\s+off|ends?|halts?)\s+(?:its\s+)?(?:funding|financing|credit\s+line|backing)\b|"
                r"\blenders?\s+(?:pull|cut|withdraw)\b"),
    # A share sale or convertible offering by the company (plain debt notes are not).
    ("offering", r"\b(?:public|secondary|follow-on|registered\s+direct|underwritten|at-the-market|equity|stock|share|common\s+stock|ADS)\s+offering\b|"
                 r"\bshare\s+sale\b|\bstock\s+sale\b|\bconvertible\s+(?:senior\s+)?(?:notes?|bonds?|debentures?|preferred)\b|"
                 r"\bsecurities\s+purchase\s+agreement\b"),
    # A regulator's decision on a drug or device, or a trial's main result.
    ("drug", r"\b(?:FDA|EMA|CHMP|European\s+Commission|Health\s+Canada|NMPA)\s+(?:approves?|approved|approval|clears?|cleared|rejects?|rejected|"
             r"declines?|grants?\s+(?:\S+\s+){0,2}approval|accepts?|issues?\s+(?:a\s+)?complete\s+response)\b|"
             r"\b(?:approval|clearance)\s+(?:from|by)\s+(?:the\s+)?(?:FDA|EMA|European\s+Commission)\b|\bcomplete\s+response\s+letter\b|"
             r"\btopline\s+(?:results|data)\b|\bprimary\s+endpoint\b|"
             r"\b(?:phase\s*(?:1|2|3|I|II|III|1/2|2/3|2b|3b|IIb)|pivotal|late-stage|mid-stage)\b(?:\s+\S+){0,8}?\s+(?:trial|study)\b"
             r"(?:\s+\S+){0,6}?\s+(?:met|meets|missed|misses|fails?|failed|succeeds?|positive|negative|win|success)\b"),
))

# Headlines that look like a cause but are not one: law-firm solicitations and fund-filing position notes.
_NOT_A_CAUSE = re.compile(
    r"\b(?:law\s+firm|class\s+action|investors?\s+(?:who|with)\s+(?:lost|losses)|shareholder\s+alert|investor\s+alert|deadline\s+alert|"
    r"on\s+behalf\s+of\s+(?:investors|shareholders)|securities\s+fraud\s+(?:lawsuit|class)|lead\s+plaintiff|"
    r"Rosen|Pomerantz|Levi\s+&\s+Korsinsky|Bragar|Faruqi|Gross\s+Law|Schall|Bronstein|Kessler\s+Topaz|Glancy|Robbins\s+(?:Geller|LLP))\b|"
    # An insider's own trade: the label reads insider clusters as their own input. Added after mark 3, from the dry run (see the report).
    r"\binsiders?\b(?:\s+\S+){0,3}?\s+(?:executes?|executed|sells?|sold|buys?|bought|files?\s+to\s+sell)\b|"
    r"\b(?:Capital|Advisors?|LLC|Management|Partners|Wealth|Investments?|Asset)\b(?:\s+\S+){0,4}?\s+"
    r"(?:acquires|buys|sells|trims|boosts|raises|lowers|cuts|increases|decreases|reduces|grows|takes)\s+(?:its\s+)?(?:new\s+)?"
    r"(?:[\d,]+\s+)?(?:shares|position|stake|holdings)\b",
    re.I)

_SHARED = {"stake": "catalyst:stake", "strike": "catalyst:strike", "rating": "catalyst:rating"}

KINDS: Tuple[str, ...] = tuple(k for k, _ in _KINDS) + tuple(_SHARED)


def kinds(title: str) -> List[str]:
    """The kinds of event the title states, in KINDS order; empty when it states none or is a solicitation or position note."""
    text = (title or "")[:400]
    if not text or _NOT_A_CAUSE.search(text):
        return []
    shared = set(nc.tags(text))
    return [k for k, p in _KINDS if p.search(text)] + [k for k, tag in _SHARED.items() if tag in shared]


def kinds_in(titles: Iterable[str]) -> List[str]:
    """Every kind any of the titles states, once each, in KINDS order."""
    seen = {k for t in titles for k in kinds(t)}
    return [k for k in KINDS if k in seen]


__all__ = ["KINDS", "kinds", "kinds_in"]

"""Two approved score fixes (registered 27 Nov 2026, "OPT" and "NUC"). Pure, and each off unless its flag is 1.

OPT: outside regular hours an option's size score was divided by the session's depth (down to a twentieth), so a trade near $100k scored
like a $5m one. The depth now scales the premium inside the log scale; the result is never above the old one.
NUC: the bare word "nuclear" put a threat floor of 0.80 under civil power-industry stories.
Replay results (27 Nov): OPT met 3 of 4 bars, missing "outcome no worse" by 0.0016. NUC and its one retry FAILED the read-through (each
would have released real incidents), so THREAT_CIVIL_NUCLEAR_FIX should stay off.
"""
from __future__ import annotations

import os
import re
from typing import Callable

from shared.utils.soft_ceiling import soft_ceiling

OPTIONS_FLAG = "OPTIONS_DEPTH_IN_SCALE"
NUCLEAR_FLAG = "THREAT_CIVIL_NUCLEAR_FIX"
BARE_NUCLEAR = r"\bnuclear\b"

_CIVIL = re.compile(
    r"\b(power|energy|reactors?|plants?|utility|utilities|uranium|smrs?|small modular|data\s?cent(?:er|re)s?|electricity|grid|megawatts?|mw|gigawatts?)\b",
    re.IGNORECASE)
_DANGER = re.compile(
    r"\b(weapon\w*|warheads?|missiles?|strikes?|struck|war|wars|wartime|attack\w*|bomb\w*|military|arms|deterren\w*|sanction\w*|tests?|testing|"
    r"meltdown|radiation|radioactive|leak\w*|explosion\w*|blast|accident\w*|threat\w*|drones?|invasion|invade\w*|iaea|iran\w*|north korea\w*|"
    r"russia\w*|ukrain\w*|israel\w*|pakistan\w*|zaporizhzhia|incident\w*|risk\w*|submarine\w*|summit\w*|scrutiny|safety|putin|kim jong|"
    r"proliferation|disarmament|treaty|treaties|navy|naval|defen[cs]e)\b",
    re.IGNORECASE)


def options_fix_enabled() -> bool:
    return os.getenv(OPTIONS_FLAG, "0").strip() == "1"


def nuclear_fix_enabled() -> bool:
    return os.getenv(NUCLEAR_FLAG, "0").strip() == "1"


def session_option_score(premium: float, depth: float, size_score: Callable[[float], float]) -> float:
    """The size score for a trade printed in a session carrying `depth` of normal liquidity (1.0 = regular hours): the smaller of the
    old divide and the score of the premium scaled by the depth. A premium that scores 0 stays at 0."""
    base = size_score(premium)
    if not 0 < depth < 1.0 or base <= 0:
        return base
    return min(soft_ceiling(base / depth), size_score(premium / depth))


def civil_nuclear_only(text: str, matched_patterns: set) -> bool:
    """True when the only threat match is the bare word "nuclear" in a story with civil-energy wording and no conflict or hazard word."""
    return matched_patterns == {BARE_NUCLEAR} and bool(_CIVIL.search(text or "")) and not _DANGER.search(text or "")

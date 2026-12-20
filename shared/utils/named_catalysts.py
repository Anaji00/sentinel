"""Three kinds of company news that move a stock 5-8% while the headline names someone else first. Pure.

Built 17 Dec 2026 for expansion N5 (reports/Crisis gap rules pre-registration - 17 Dec.md): "Morgan Stanley downgrades Tesla",
"Elliott builds $4 billion stake in PepsiCo", "Boeing machinists vote to strike". The news enricher tags the headline, and
rule_trial_story_then_move joins the tag to a stock's 5-8% move. Narrow on purpose: "stake" alone is any deal, "strike" alone is
a missile or an option, and "price target" alone collides with the retailer.
"""
from __future__ import annotations

import re
from typing import List, Tuple

PREFIX = "catalyst:"

_KINDS: Tuple[Tuple[str, re.Pattern], ...] = tuple((kind, re.compile(pattern, re.I)) for kind, pattern in (
    # An analyst or a rating agency changing a rating; a price target alone is not one, and "upgrades its software" is not a rating.
    # A credit grade is read in capitals only: case-blind, "to a new version" read the article as grade A (code review, 17 Dec 2026).
    ("rating", r"\b(?:downgrad|upgrad)\w*\b.{0,60}\b(?:to|from)\s+(?:a\s+)?(?:strong\s+)?(?:buy|sell|hold|neutral|overweight|underweight|"
               r"outperform|underperform|equal[- ]?weight|market[- ]perform|sector[- ]perform|peer[- ]perform|in[- ]line|positive|negative|"
               r"junk|investment grade|(?-i:[AB]{1,3}[+-]?|Baa\d|Ba\d))\b|"
               r"\b(?:analysts?|brokers?|moody'?s|fitch|s&p|credit rating)\b.{0,40}\b(?:downgrad|upgrad)\w*|"
               r"\b(?:downgrad|upgrad)\w*\s+by\s+\w"),
    # An activist, or a holder building or disclosing a stake.
    ("stake", r"\bactivist\b|\b(?:builds?|built|building|takes?|took|taking|discloses?|disclosed|amass(?:es|ed)?|"
              r"acquires?|acquired)\s+(?:an?\s+|its\s+)?(?:[\w$.,%-]+\s+){0,4}stake\b|\b13D\b"),
    # Workers stopping work. "Strike" needs a worker or a vote beside it.
    ("strike", r"\b(?:workers|union|unions|machinists|employees|staff|drivers|nurses|pilots|dockworkers|miners|members)\b"
               r"(?:\s+\w+){0,4}\s+(?:go\s+on\s+|on\s+|vote\s+to\s+|votes\s+to\s+|voted\s+to\s+|to\s+)?strike\b|"
               r"\bstrike\s+(?:by|at)\s+(?:\w+\s+){0,3}(?:workers|union|machinists|employees|plants?|factor(?:y|ies))\b|"
               r"\bwalkout\b|\bwork\s+stoppage\b|\block(?:s|ed)?[- ]?out\b(?=.*\b(?:workers|union|employees)\b)"),
))
TAGS: Tuple[str, ...] = tuple(PREFIX + kind for kind, _ in _KINDS)


def tags(title: str) -> List[str]:
    """`catalyst:rating`, `catalyst:stake`, `catalyst:strike` for each kind the title states; empty otherwise."""
    text = (title or "")[:400]
    return [PREFIX + kind for kind, pattern in _KINDS if pattern.search(text)]


__all__ = ["PREFIX", "TAGS", "tags"]

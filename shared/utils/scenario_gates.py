"""Two gates on writing a scenario, both read before the model slot is claimed (15 December 2026). Pure.

- One living scenario per subject: NVDA got 15 scenarios in 12 days. A subject that already has a scenario from this rule family
  in the last LIVING_DAYS gets no new one; an alert from a family not yet cited still does.
- The peer-cointegration rule wrote 46 of 112 scenarios and none was ever confirmed or ruled out. Its alerts get a scenario only
  when another rule family alerted on the same subject within CORROBORATION_HOURS, or the subject is on the subject board.
  Graded as registered in reports/Downstream proposals pre-registration - 15 Dec.md (item 5).
"""
from __future__ import annotations

from typing import Iterable, Mapping, Optional

from shared.utils.subject_readings import BOARD_KEY as _BOARD_KEY

PEER_FAMILY = "Quantitative Equity Peer Cointegration & Decoupling"
LIVING_DAYS = 3
CORROBORATION_HOURS = 24
SEEN_KEY = "sentinel:reasoning:seen_families:{subject}"      # hash: rule family -> epoch seconds of its latest alert
CITED_KEY = "sentinel:reasoning:scenario_families:{subject}"  # set: rule families that already have a living scenario
# The subject board's key (services/agents/subject_board.py BOARD_KEY), named here so reasoning does not import the agents.
BOARD_KEY = _BOARD_KEY


def subject_of(primary_entity_id: Optional[str]) -> str:
    """The key a cluster's subject is filed under, or "" when it names none."""
    return str(primary_entity_id or "").strip().upper()


def adds_nothing_new(family: str, cited: Iterable[str]) -> bool:
    return family in set(cited)


def corroborated(family: str, subject: str, seen: Mapping[str, float], board_subjects: Iterable[str], now_s: float) -> bool:
    """Another family alerted on the subject recently, or the subject is on the board (as a stock or a market)."""
    if {f"stock:{subject}", f"market:{subject}"} & set(board_subjects):
        return True
    cutoff = now_s - CORROBORATION_HOURS * 3600
    return any(other != family and float(at) >= cutoff for other, at in seen.items())


__all__ = ["BOARD_KEY", "CITED_KEY", "CORROBORATION_HOURS", "LIVING_DAYS", "PEER_FAMILY", "SEEN_KEY", "adds_nothing_new", "corroborated",
           "subject_of"]

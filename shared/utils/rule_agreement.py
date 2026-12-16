"""How far the free rule series agree on a stock's side, for the stock agent, the dossier and grading (15 Dec 2026). Pure.

The stock agent stores one field per stock and macro pair in AGREEMENT_KEY (shared/utils/signal_matrix.py): each pair is graded
with its own forecast, so a later pair no longer overwrites an earlier one (16 Dec 2026).
"""
from __future__ import annotations

import json
from typing import Any, Dict, Mapping, Optional, Sequence


def agreement_count(sides: Sequence[Optional[str]]) -> int:
    """How many of the named sides say the same thing: the size of the largest group, 0 when none is named."""
    named = [s for s in sides if s]
    return max((named.count(s) for s in set(named)), default=0)


def worth_a_slot(base_side: Optional[str], evidence_side: Optional[str], on_board: bool) -> bool:
    """A pair is worth the model sample when the two free rules name opposite sides, or the board flags the stock."""
    return bool(on_board or (base_side and evidence_side and base_side != evidence_side))


def field(ticker: str, macro: str) -> str:
    """The hash field of one stock and macro pair."""
    return f"{ticker.upper()}|{macro}"


def record(base_side: Optional[str], evidence_side: Optional[str], macro: str, at: float) -> Dict[str, Any]:
    """What is stored for one pair."""
    return {"baseline": base_side, "evidence": evidence_side, "macro": macro, "at": at,
            "count": agreement_count([base_side, evidence_side])}


def verdict(sides: Mapping[str, Any]) -> str:
    """"agree", "disagree" or "one named": a count of 1 alone cannot tell two opposed rules from one silent rule."""
    named = [str(sides[k]) for k in ("baseline", "evidence") if sides.get(k)]
    if len(named) < 2:
        return "one named"
    return "agree" if named[0] == named[1] else "disagree"


def latest_by_ticker(raw: Mapping[Any, Any]) -> Dict[str, Dict[str, Any]]:
    """{ticker: the newest pair's record} from the stored hash; unreadable fields are skipped."""
    out: Dict[str, Dict[str, Any]] = {}
    for k, v in (raw or {}).items():
        key = k.decode() if isinstance(k, bytes) else str(k)
        try:
            rec = json.loads(v)
        except (TypeError, ValueError):
            continue
        if not isinstance(rec, dict):
            continue
        ticker = key.split("|", 1)[0].upper()
        if ticker not in out or float(rec.get("at") or 0) >= float(out[ticker].get("at") or 0):
            out[ticker] = rec
    return out


__all__ = ["agreement_count", "field", "latest_by_ticker", "record", "verdict", "worth_a_slot"]

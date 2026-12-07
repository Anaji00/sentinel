"""Vessel readings that are not evidence of anything, told apart from their own headline. Pure; no I/O.

Built 5 December 2026. In seven days 96 of 314 maritime correlations cited at least one of these, and scenarios were written about "a
coordinated Iranian naval exercise" from yachts silent for an hour. The events are still collected, scored and stored; they are only kept out
of correlation, which is what feeds alerts and scenarios.

  a leisure boat going quiet      pleasure and sailing craft switch their transponders off as they like
  a contact lasting over 72 hours two hulls beside each other for days are moored or laid up, not transferring cargo (303 of 11,429 contacts)
  a jump of over 1,000 nm         two transmitters sharing one identity: 33 of 59 identity anomalies were about 6,000 nm, Singapore to the
                                  Gulf of Guinea under one number. Local position spoofing jumps far less and is kept.

A line that does not read as one of these is kept: a missing figure never filters.
"""
from __future__ import annotations

import re
from typing import Any, List, Mapping, Optional, Sequence, Tuple

LONG_CONTACT_HOURS = 72.0
IDENTITY_CLASH_NM = 1000.0
_LEISURE = re.compile(r"^(?:PleasureCraft|Sailing(?:Vessel)?) '")
_CONTACT = re.compile(r"\bfor ([0-9]+(?:\.[0-9]+)?)h at\b")
_JUMP = re.compile(r"\bover ([0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?|[0-9]+(?:\.[0-9]+)?) nm\b")


def reason(event_type: str, headline: Optional[str]) -> Optional[str]:
    """Why this reading is not evidence, or None when it is kept."""
    text = str(headline or "")
    if event_type == "vessel_dark":
        return "a leisure boat going quiet" if _LEISURE.match(text) else None
    if event_type == "vessel_sts":
        found = _CONTACT.search(text)
        return "a contact lasting days is moored hulls" if found and float(found.group(1)) > LONG_CONTACT_HOURS else None
    if event_type == "vessel_spoof":
        found = _JUMP.search(text)
        return "two transmitters sharing an identity" if found and float(found.group(1).replace(",", "")) > IDENTITY_CLASH_NM else None
    return None


def kept(rows: Sequence[Mapping[str, Any]]) -> Tuple[List[Mapping[str, Any]], int]:
    """(the rows that are evidence, how many were set aside)."""
    out = [r for r in rows if reason(str(r.get("type") or ""), r.get("headline")) is None]
    return out, len(rows) - len(out)


__all__ = ["IDENTITY_CLASH_NM", "LONG_CONTACT_HOURS", "kept", "reason"]

"""Vessel readings that are not evidence of anything, told apart from their own headline. Pure; no I/O.

Built 5 December 2026. In seven days 96 of 314 maritime correlations cited at least one of these, and scenarios were written about "a
coordinated Iranian naval exercise" from yachts silent for an hour. The events are still collected, scored and stored; they are only kept out
of correlation, which is what feeds alerts and scenarios.

  a leisure boat going quiet      pleasure and sailing craft switch their transponders off as they like
  a contact lasting over 72 hours two hulls beside each other for days are moored or laid up, not transferring cargo (303 of 11,429 contacts)
  a jump of over 1,000 nm         two transmitters sharing one identity: 33 of 59 identity anomalies were about 6,000 nm, Singapore to the
                                  Gulf of Guinea under one number. Local position spoofing jumps far less and is kept.

With SMALL_CRAFT_SET_OFF_NOTHING=1 also the silence of fishing, passenger, towing, dredging, diving and special craft (pilots, tugs, police, rescue). They
were 11 of the 59 ships marked dark in the eight hours to 14:31 UTC on 1 January 2027, and the silence of one says nothing about trade. A ship on a
sanctions list is kept whatever it is. A silent fishing vessel sets off no alert but still counts beside another ship's: in the Taiwan Strait fishing fleets matter as
a number, which the count of silent ships against normal shows (ship_area_line.py).

A line that does not read as one of these is kept: a missing figure never filters.
"""
from __future__ import annotations

import re
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from shared.utils.sanctions import sanctions_strength
from shared.utils.switches import SMALL_CRAFT_SET_OFF_NOTHING, set_on

LONG_CONTACT_HOURS = 72.0
IDENTITY_CLASH_NM = 1000.0
_LEISURE = re.compile(r"^(?:PleasureCraft|Sailing(?:Vessel)?) '")
# The categories of shared/utils/regions.py that carry no cargo. "Unknown" is not one of them.
_SMALL = re.compile(r"^(Fishing|Passenger|Towing|Dredging|Diving|SpecialCraft) '")
_FLAGGED = re.compile(r" \(flagged: (.*)\)$")
_LISTED = frozenset({"identified", "listed", "similar"})
_CONTACT = re.compile(r"\bfor ([0-9]+(?:\.[0-9]+)?)h at\b")
_JUMP = re.compile(r"\bover ([0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?|[0-9]+(?:\.[0-9]+)?) nm\b")


def _small_craft(text: str) -> Optional[str]:
    """The kind of small craft a "went dark" line is about, or None for any other ship and for one on a sanctions list."""
    found, flagged = _SMALL.match(text), _FLAGGED.search(text)
    if not found or not set_on(SMALL_CRAFT_SET_OFF_NOTHING):
        return None
    return None if flagged and sanctions_strength(flagged.group(1).split(", ")) in _LISTED else found.group(1)


def reason(event_type: str, headline: Optional[str]) -> Optional[str]:
    """Why this reading is not evidence, or None when it is kept."""
    text = str(headline or "")
    if event_type == "vessel_dark":
        if _LEISURE.match(text):
            return "a leisure boat going quiet"
        return "a small craft going quiet" if _small_craft(text) else None
    if event_type == "vessel_sts":
        found = _CONTACT.search(text)
        return "a contact lasting days is moored hulls" if found and float(found.group(1)) > LONG_CONTACT_HOURS else None
    if event_type == "vessel_spoof":
        found = _JUMP.search(text)
        return "two transmitters sharing an identity" if found and float(found.group(1).replace(",", "")) > IDENTITY_CLASH_NM else None
    return None


def kept(rows: Sequence[Mapping[str, Any]]) -> Tuple[List[Mapping[str, Any]], int]:
    """(the rows that are evidence, how many were set aside)."""
    out = [r for r in rows if reason(str(r.get("type") or ""), r.get("headline")) is None
           or (r.get("type") == "vessel_dark" and _small_craft(str(r.get("headline") or "")) == "Fishing")]
    return out, len(rows) - len(out)


__all__ = ["IDENTITY_CLASH_NM", "LONG_CONTACT_HOURS", "kept", "reason"]

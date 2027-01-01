"""Transmitters that are not ships: fishing-net markers, and the numbers kept for buoys and distress beacons. Pure; no I/O.

Built 31 December 2026. In 24 hours at least 132 of 566 "went dark" events were net markers, which carry their battery level in the name
("AIS NET MARK_92%", "CT2-4324-07-88%"), and one of them raised a "Physical Disruption & Freight Repricing" alert. A marker falls silent when
its battery is empty or its net is hauled in. It often uses an ordinary ship's number, so the name is what tells it apart.

Others send no name and a number no ship can have: 20 of the 179 silent ships those two rules left (801942603 to ...612 lie in a line off Tainan).
With SHIP_NUMBERS_CHECKED=1 they are markers too. Both are needed: a ship that gives a name under an impossible number may be hiding, and stays.

Counted always; left out of the ship detectors only with SHIP_SIGNAL_FIXES=1. A name that does not read as a marker is a ship.
"""
from __future__ import annotations

import re
from typing import Optional

from shared.utils import switches

# The battery at the end of the name: "-88%", or volts set apart by spaces ("BUOY35634-08    12V7", "588409            4V") or standing alone.
_BATTERY = re.compile(r"\d\s*%|(?:^|\s{2,})\d{1,2}V\d?$|(?<!\d)\d{1,2}\.\d{1,2}\s*V$")
_MARKER = re.compile(r"(?<![A-Z])(?:FISH(?:ING)?[\s_-]*)?NETS?[\s_-]*(?:MARK(?:ER)?|BUOY|BEACON|LOCATOR|POSITION(?:ER)?)S?(?![A-Z])|^(?:BUOY|BOUY|BUYO)(?![A-Z])")
# ITU-R M.585: 99 aids to navigation, 970 search and rescue transmitters, 972 man overboard, 974 emergency beacons. All have nine digits.
_DEVICE = re.compile(r"(?:99\d{7}|97[024]\d{6})")


def impossible_number(mmsi: object) -> bool:
    """Whether no ship can have this number: a ship's has nine digits and starts with its country's three, 201 to 775, after 98 for a ship's own boat."""
    digits = str(mmsi or "").strip()
    country = digits[2:5] if digits.startswith("98") else digits[:3]
    return not (re.fullmatch(r"[0-9]{9}", digits) and 201 <= int(country) <= 775)


def _gives_a_name(name: Optional[str]) -> bool:
    """Two letters in a row. "MMSI:801942611", our own stand-in, and "251100945" are no names."""
    return bool(re.search(r"[^\W\d_]{2}", str(name or "").upper().replace("MMSI:", "")))


def is_not_a_ship(mmsi: object, name: Optional[str]) -> bool:
    """Whether this number or this name belongs to a marker, a buoy or a beacon."""
    if _DEVICE.fullmatch(str(mmsi or "").strip()):
        return True
    text = str(name or "").upper().strip()
    if _BATTERY.search(text) or _MARKER.search(text):
        return True
    return switches.set_on(switches.SHIP_NUMBERS_CHECKED) and impossible_number(mmsi) and not _gives_a_name(name)


__all__ = ["impossible_number", "is_not_a_ship"]

"""Transmitters that are not ships: fishing-net markers, and the numbers kept for buoys and distress beacons. Pure; no I/O.

Built 31 December 2026. In 24 hours at least 132 of 566 "went dark" events were net markers, which carry their battery level in the name
("AIS NET MARK_92%", "CT2-4324-07-88%"), and one of them raised a "Physical Disruption & Freight Repricing" alert. A marker falls silent when
its battery is empty or its net is hauled in. It often uses an ordinary ship's number, so the name is what tells it apart.

Counted always; left out of the ship detectors only with SHIP_SIGNAL_FIXES=1. A name that does not read as a marker is a ship: a missing name never decides.
"""
from __future__ import annotations

import re
from typing import Optional

# The battery at the end of the name: "-88%", or volts set apart by spaces ("BUOY35634-08    12V7", "588409            4V") or standing alone.
_BATTERY = re.compile(r"\d\s*%|(?:^|\s{2,})\d{1,2}V\d?$|(?<!\d)\d{1,2}\.\d{1,2}\s*V$")
_MARKER = re.compile(r"(?<![A-Z])(?:FISH(?:ING)?[\s_-]*)?NETS?[\s_-]*(?:MARK(?:ER)?|BUOY|BEACON|LOCATOR|POSITION(?:ER)?)S?(?![A-Z])|^(?:BUOY|BOUY|BUYO)(?![A-Z])")
# ITU-R M.585: 99 aids to navigation, 970 search and rescue transmitters, 972 man overboard, 974 emergency beacons. All have nine digits.
_DEVICE = re.compile(r"(?:99\d{7}|97[024]\d{6})")


def is_not_a_ship(mmsi: object, name: Optional[str]) -> bool:
    """Whether this number or this name belongs to a marker, a buoy or a beacon."""
    if _DEVICE.fullmatch(str(mmsi or "").strip()):
        return True
    text = str(name or "").upper().strip()
    return bool(_BATTERY.search(text) or _MARKER.search(text))


__all__ = ["is_not_a_ship"]

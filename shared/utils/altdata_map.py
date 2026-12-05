"""
shared/utils/altdata_map.py

Which stocks each alternative-data series is about. Fixed before the registered tests ran
(reports/Alternative data pre-registration - 2 Dec.md); change it only with a new registration.
"""
from __future__ import annotations

from typing import Dict, Mapping, Optional, Tuple

TOTAL = "TOTAL"

# SIC code -> NAICS retail categories, most specific first. Both the 2017 and 2022 NAICS codes appear because Census releases have used both.
SIC_TO_NAICS: Dict[int, Tuple[str, ...]] = {
    5200: ("444",), 5211: ("444",),
    5311: ("4521", "4522", "4551", "452", "455"),
    5331: ("452", "455"), 5399: ("452", "455"),
    5400: ("4451", "445"), 5411: ("4451", "445"), 5412: ("4451", "445"),
    5500: ("4411,4412", "441"), 5531: ("4413", "441"),
    5600: ("448", "458"), 5621: ("448", "458"), 5651: ("448", "458"),
    5661: ("4482", "4582", "448", "458"),
    5700: ("442", "449"), 5712: ("442", "449"),
    5731: ("443", "449"), 5734: ("443", "449"),
    5810: ("722",), 5812: ("722",),
    5900: ("453", "459"), 5990: ("453", "459"),
    5912: ("44611", "45611", "446", "456"),
    5940: ("451", "459"), 5945: ("451", "459"),
    5944: ("448", "458"),
    5960: ("4541", "454"), 5961: ("4541", "454"),
}

SHIPPING_GROUPS: Dict[str, Tuple[str, ...]] = {
    "tanker": ("FRO", "STNG", "DHT", "TNK", "INSW", "NAT"),
    "dry_bulk": ("SBLK", "GNK"),
    "container": ("ZIM", "DAC", "CMRE", "MATX"),
}

# The 15 US ports with the most vessel calls in PortWatch's port database (read 2 Dec 2026). Only these are collected: see the feasibility report.
US_PORTS: Dict[str, str] = {
    "port481": "Houston", "port812": "New Orleans", "port815": "New York-New Jersey", "port664": "Los Angeles-Long Beach",
    "port1214": "South Louisiana", "port951": "Port Everglades", "port1170": "Savannah", "port103": "Baltimore",
    "port231": "Charleston", "port264": "Corpus Christi", "port513": "Jacksonville", "port2066": "Port of Virginia",
    "port736": "Miami", "port134": "Beaumont", "port933": "Port Arthur",
}


def naics_for(sic: Optional[int], available: Mapping[str, object]) -> Optional[str]:
    """The most specific category for this SIC code that the release actually printed."""
    for code in SIC_TO_NAICS.get(int(sic or 0), ()):
        if code in available:
            return code
    return None


__all__ = ["SHIPPING_GROUPS", "SIC_TO_NAICS", "TOTAL", "US_PORTS", "naics_for"]

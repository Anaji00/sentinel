"""
shared/utils/altdata_keyed.py

Parsing for the two feeds that need a free key, and whether a key is really set. Pure.
First run against the live services on 4 Dec 2026.
"""
from __future__ import annotations

import csv
import io
import os
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel

CENSUS_KEY_ENV = "CENSUS_API_KEY"
FIRMS_KEY_ENV = "NASA_FIRMS_MAP_KEY"
KEY_ENV = {"census_ports": CENSUS_KEY_ENV, "nasa_fires": FIRMS_KEY_ENV}


def configured(name: str, env: Optional[Mapping[str, str]] = None) -> str:
    """The key, or "" when unset or still a placeholder."""
    value = ((env if env is not None else os.environ).get(name) or "").strip()
    return "" if value.startswith("your_") or value.lower() in {"changeme", "placeholder"} else value


class PortImport(BaseModel):
    month: date
    port: str
    port_name: str
    hs2: str
    value_usd: Optional[int]
    vessel_kg: Optional[int]


def _int(v: Any) -> Optional[int]:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def parse_port_imports(payload: Sequence[Sequence[Any]], month: date) -> List[PortImport]:
    """The Census API answers with a header row and then value rows."""
    if not payload:
        raise ValueError("the Census answer holds no header")
    header = list(payload[0])
    missing = {"PORT", "PORT_NAME", "I_COMMODITY", "GEN_VAL_MO", "VES_WGT_MO"} - set(header)
    if missing:
        raise ValueError(f"the Census answer lacks {', '.join(sorted(missing))}")
    out: Dict[Tuple[str, str], PortImport] = {}
    for row in payload[1:]:
        r = dict(zip(header, row))
        if not r["PORT"] or r["PORT"] == "-" or not str(r["I_COMMODITY"]).isdigit():
            continue                                    # all-port and all-commodity totals
        out[(r["PORT"], r["I_COMMODITY"])] = PortImport(month=month, port=r["PORT"], hs2=r["I_COMMODITY"],
                                                        port_name=r["PORT_NAME"] or f"unnamed port {r['PORT']}",   # port 1791 has no name
                                                        value_usd=_int(r["GEN_VAL_MO"]), vessel_kg=_int(r["VES_WGT_MO"]))
    return list(out.values())


def newest_available(text: str, product: str) -> date:
    """The last day FIRMS holds for a product. A product that has stopped still answers with an empty table, which would read as no fires."""
    for r in csv.DictReader(io.StringIO(text)):
        if r.get("data_id") == product and r.get("max_date"):
            return date.fromisoformat(r["max_date"])
    raise ValueError(f"FIRMS lists no data for {product}: {text[:80]!r}")


def parse_fires(text: str) -> Dict[date, Tuple[int, float]]:
    """FIRMS area CSV: detections and total radiative power per acquisition day. Anything that is not the CSV is an error, never zero fires."""
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or not {"latitude", "acq_date", "frp"} <= set(reader.fieldnames):
        raise ValueError(f"not a FIRMS table: {text[:80]!r}")
    out: Dict[date, Tuple[int, float]] = {}
    for r in reader:
        day = date.fromisoformat(r["acq_date"])
        n, power = out.get(day, (0, 0.0))
        out[day] = (n + 1, power + float(r["frp"] or 0.0))
    return out


__all__ = ["CENSUS_KEY_ENV", "FIRMS_KEY_ENV", "KEY_ENV", "PortImport", "configured", "newest_available", "parse_fires", "parse_port_imports"]

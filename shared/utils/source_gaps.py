"""Which sources behind a stock page's sections are frozen or were read only in part, so that an empty section is not taken for "nothing
happened" (24 Dec 2026). Reads what shared/utils/source_coverage.py records.

Pure: coverage rows in, one entry per section out."""
from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping

# The page section a recorded source feeds. The news collector records each feed under the feed's own name, so a name not listed is a feed.
SECTION_OF = {"option_chains": "options"}
NAMES = {"option_chains": "option chains"}
DEFAULT_SECTION = "news"
SECTIONS = ("news", "options")


def gaps(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Per section: how many sources were recorded, and those that are frozen or partly read. None recorded means not known, not fine."""
    out: Dict[str, Dict[str, Any]] = {s: {"recorded": 0, "frozen": [], "partly_read": []} for s in SECTIONS}
    for r in rows:
        source = str(r["source"])
        part = out[SECTION_OF.get(source, DEFAULT_SECTION)]
        name = NAMES.get(source, source.replace("_", " "))
        part["recorded"] += 1
        if r.get("frozen"):
            part["frozen"].append({"source": name, "newest_item_age_days": r.get("newest_item_age_days")})
        if r.get("partly_read"):
            part["partly_read"].append({"source": name, "read": r.get("rows_read"), "total": r.get("rows_total")})
    return out


__all__ = ["SECTIONS", "gaps"]

"""
shared/utils/nga_memos.py

NGA's daily lists of the broadcast warnings in force, one plain text file per area, read into the records its API returns.

The API (msi.nga.mil/api/publications/broadcast-warn) has answered 503 "under maintenance" since November 2026; the maintenance page
links to these lists instead. Pure: text in, records out.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

NGA_MEMO_URL = "https://msi.nga.mil/apology_objects/DailyMem{file}.txt"
# The file's name part -> the area's name in the text, and its code in the API's records.
MEMO_AREAS: Dict[str, Tuple[str, str]] = {
    "IV": ("NAVAREA IV", "4"),
    "XII": ("NAVAREA XII", "12"),
    "LAN": ("HYDROLANT", "A"),
    "PAC": ("HYDROPAC", "P"),
    "ARC": ("HYDROARC", "C"),
}
# The lists are daily but skip weekends and holidays.
MEMO_MAX_AGE = timedelta(days=4)

_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
_STAMP = re.compile(r"^\s*(NAVAREA [IVX]+|HYDRO[A-Z]+) IN FORCE AS OF \d?(\d{2})(\d{2})(\d{2})Z? ([A-Z]{3})\b", re.MULTILINE)
_ISSUED = re.compile(r"^(\d{6})Z? ([A-Z]{3}) (\d{2})\.?$")


class MemoError(ValueError):
    """The text is not a current list of the area asked for."""


def _stamp_time(day: int, hour: int, minute: int, month: str, now: datetime) -> Optional[datetime]:
    """The stamp carries no year: the reading nearest to now."""
    if month not in _MONTHS:
        return None
    options = []
    for year in (now.year - 1, now.year, now.year + 1):
        try:
            options.append(datetime(year, _MONTHS.index(month) + 1, day, hour, minute, tzinfo=timezone.utc))
        except ValueError:
            continue
    return min(options, key=lambda t: abs(t - now)) if options else None


def parse_memo(text: str, file: str, now: datetime) -> Tuple[datetime, List[Dict[str, Any]]]:
    """(as of, warnings) from one list, each warning shaped as in the API's `broadcast-warn`. Raises MemoError when it cannot be trusted."""
    area, code = MEMO_AREAS[file]
    body = (text or "").replace("\r\n", "\n").replace("\r", "\n")
    stamp = _STAMP.search(body)
    if stamp is None or stamp.group(1) != area:
        raise MemoError(f"no 'in force' line for {area}")
    as_of = _stamp_time(int(stamp.group(2)), int(stamp.group(3)), int(stamp.group(4)), stamp.group(5), now)
    if as_of is None:
        raise MemoError(f"unreadable 'in force' time for {area}")
    if now - as_of > MEMO_MAX_AGE:
        raise MemoError(f"{area} list is from {as_of:%d %b}")

    # The full stop is missing when no chart number follows ("NAVAREA IV 2049/26"), about one heading in four.
    heading = re.compile(rf"^(?:RMKS/)?\s*{area} (\d+)/(\d{{2}})(?!\d)\s*(?:\([^)]*\))?(\.?)\s*(.*)$")
    lines = [line.strip() for line in body[stamp.end():].split("\n")]
    found: List[Dict[str, Any]] = []
    current: List[str] = []
    for n, line in enumerate(lines):
        match = heading.match(line)
        before = next((p for p in reversed(lines[:n]) if p), "")
        # A warning's own heading follows its date line. "CANCEL / HYDROPAC 12/26." wrapped onto a new line is a mention, not a heading.
        # After a blank line alone, only the full form with its stop is taken for one.
        if match and (_ISSUED.match(before) or before.startswith(("MSGID/", "RMKS/")) or line.startswith("RMKS/")
                      or (match.group(3) and not lines[n - 1])):
            issued = _ISSUED.match(before)
            current = [match.group(4)] if match.group(4) else []
            found.append({
                "navArea": code, "msgNumber": int(match.group(1)), "msgYear": 2000 + int(match.group(2)),
                "issueDate": f"{issued.group(1)}Z {issued.group(2)} 20{issued.group(3)}" if issued else None,
                "text": current,
            })
        elif found and not _ISSUED.match(line) and not line.startswith(("MSGID/", "RMKS/")):
            current.append(line)
    if not found:
        raise MemoError(f"no warnings read from the {area} list")
    for warning in found:
        warning["text"] = "\n".join(warning["text"]).strip()
    return as_of, found


__all__ = ["MEMO_AREAS", "MEMO_MAX_AGE", "MemoError", "NGA_MEMO_URL", "parse_memo"]

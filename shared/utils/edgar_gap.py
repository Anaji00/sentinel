"""Pure parts of the 8-K gap backfill (scripts/backfill_8k_gap.py): reading EDGAR's daily form index and choosing which archive rows are new."""
import re
from datetime import date, datetime
from typing import Dict, Iterable, List, Set

# The form is the first column, and some forms hold one space ("NT 10-K"); two or more spaces end the column.
_LINE = re.compile(r"^(\S+(?: \S+)*)\s{2,}.*?\s+(\d+)\s+\d{8}\s+edgar/data/\d+/(\d{10}-\d{2}-\d{6})\.txt\s*$")


def daily_index_url(day: date) -> str:
    return f"https://www.sec.gov/Archives/edgar/daily-index/{day.year}/QTR{(day.month - 1) // 3 + 1}/form.{day:%Y%m%d}.idx"


def parse_form_index(text: str, form: str = "8-K") -> Dict[str, Set[str]]:
    """{cik: accession numbers} for exactly `form` (amendments and 8-K12B are other forms, as in the history loader)."""
    out: Dict[str, Set[str]] = {}
    for line in text.splitlines():
        m = _LINE.match(line)
        if m and m.group(1) == form:
            out.setdefault(m.group(2), set()).add(m.group(3))
    return out


def new_rows(rows: Iterable[tuple], wanted: Set[str], stored: Set[str], since: datetime, until: datetime) -> List[tuple]:
    """Archive rows (history.eight_k_rows shape) that the index listed, are accepted inside [since, until) and are not stored yet."""
    out: List[tuple] = []
    seen: Set[str] = set()
    for r in rows:
        accession = str(r[6].get("accession_number") or "")
        if accession in wanted and accession not in stored and accession not in seen and since <= r[1] < until:
            seen.add(accession)
            out.append(r)
    return out

"""8-K item numbers as tags the rules can match. Pure.

An 8-K's items say why it was filed: 2.02 is a results release, 5.02 an officer or director leaving or joining, 4.01 a change of
auditor, 4.02 a warning that past financials can no longer be relied on. The filing reader stored them in `filing_data.items`, but
the rules match tags, so 1,974 8-Ks in a week (16 Dec 2026) all looked alike to them. Each item becomes `8k_item:<n>` and, where it
means something a trader would name, a plain label.
"""
from __future__ import annotations

import re
from typing import Iterable, List

ITEM_PREFIX = "8k_item:"

# The items with a meaning of their own. 9.01 (exhibits) accompanies most filings and says nothing, so it has no label.
LABELS = {
    "1.01": "material_agreement",
    "1.02": "agreement_terminated",
    "1.03": "bankruptcy",
    "1.05": "cyber_incident",
    "2.01": "acquisition_completed",
    "2.02": "earnings_release",
    "2.03": "new_debt",
    "2.04": "debt_acceleration",
    "2.05": "restructuring",
    "2.06": "impairment",
    "3.01": "delisting_notice",
    "3.02": "unregistered_equity_sale",
    "3.03": "shareholder_rights_change",
    "4.01": "auditor_change",
    "4.02": "non_reliance",
    "5.01": "change_in_control",
    "5.02": "officer_change",
    "5.03": "bylaws_change",
    "5.07": "shareholder_vote",
    "7.01": "reg_fd",
    "8.01": "other_event",
}

# Items that on their own usually move a stock, for the filing's score and for readers that want only these.
SEVERE = frozenset({"1.03", "1.05", "2.04", "2.06", "3.01", "4.01", "4.02", "5.01"})

_ITEM = re.compile(r"(\d{1,2})\.(\d{2})")


def normalise(item: object) -> str:
    """'Item 2.02', '2.02' or 2.02 as '2.02'; '' when there is no item number in it."""
    m = _ITEM.search(str(item or ""))
    return f"{int(m.group(1))}.{m.group(2)}" if m else ""


def item_tags(items: Iterable[object]) -> List[str]:
    """`8k_item:<n>` for each item, then its label, without repeats, in the filing's order."""
    out: List[str] = []
    for raw in items or []:
        item = normalise(raw)
        if not item:
            continue
        for tag in (f"{ITEM_PREFIX}{item}", LABELS.get(item)):
            if tag and tag not in out:
                out.append(tag)
    return out


def is_severe(items: Iterable[object]) -> bool:
    """Whether any item is one that on its own usually moves a stock."""
    return any(normalise(i) in SEVERE for i in items or [])


__all__ = ["ITEM_PREFIX", "LABELS", "SEVERE", "is_severe", "item_tags", "normalise"]

"""Which figures in an agent's answer are not in what it was given (24 December 2026). Counted and stored beside the answer; nothing is withheld on it.

The matching is shared/utils/fact_check.check_units: same unit, to the precision written. A figure it flags may still be right (a sum or a difference the
model worked out), which is what the hand check of flagged answers is for. Pure; no I/O.
"""
from __future__ import annotations

import re
import zlib
from typing import Any, List, NamedTuple, Optional

from shared.utils.fact_check import check_units

# Dates and clock times are not claims about size.
_WHEN = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?|\b\d{1,2}:\d{2}(?::\d{2})?\b")
# Fields that name things rather than say things.
_NAMES = re.compile(r"(?:^|_)(?:id|ids|url|uri|ticker|tickers|symbol|timestamp|at|date|model|version)$")
MAX_FIGURES = 20
INPUT_CHARS = 20_000
INPUT_SHARE = 10                # one flagged answer in this many keeps its input text, for the hand check


class FigureCheck(NamedTuple):
    checked: int
    unsupported: List[str]
    inputs: Optional[str]       # the text it was given, on a sample of the flagged answers


def answer_text(payload: Any) -> str:
    """Every sentence in a model's structured answer, one per line, without its names, links and times."""
    found: List[str] = []

    def walk(node: Any, name: str) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                walk(value, str(key).lower())
        elif isinstance(node, (list, tuple)):
            for value in node:
                walk(value, name)
        elif isinstance(node, str) and not _NAMES.search(name):
            found.append(node)

    walk(payload, "")
    return "\n".join(found)


def check_answer(payload: Any, given: str, run_id: str) -> FigureCheck:
    checked, unsupported = check_units(_WHEN.sub(" ", answer_text(payload)), _WHEN.sub(" ", given or ""))
    keep = bool(unsupported) and zlib.crc32(run_id.encode("utf-8")) % INPUT_SHARE == 0
    return FigureCheck(checked, unsupported[:MAX_FIGURES], given[:INPUT_CHARS] if keep else None)


__all__ = ["FigureCheck", "INPUT_SHARE", "answer_text", "check_answer"]

"""Patterns. Add one by adding a module here that sets `PATTERN` or `PATTERNS`; nothing else needs editing. See base.py for the rules."""
from __future__ import annotations

import importlib
import pkgutil
from typing import List, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of


def discover() -> Tuple[List[Pattern], List[str]]:
    """(patterns that load and keep the contract, what went wrong with the rest). One broken module never stops the others."""
    found: List[Pattern] = []
    wrong: List[str] = []
    for info in sorted(pkgutil.iter_modules(__path__), key=lambda i: i.name):
        if info.name == "base":
            continue
        try:
            module = importlib.import_module(f"{__name__}.{info.name}")
            declared = list(getattr(module, "PATTERNS", [])) + ([module.PATTERN] if hasattr(module, "PATTERN") else [])
        except Exception as e:
            wrong.append(f"{info.name}: {type(e).__name__}: {e}")
            continue
        for p in declared:
            problems = p.problems() + (["id used twice"] if any(q.id == p.id for q in found) else [])
            if problems:
                wrong.append(f"{info.name}/{p.id}: {'; '.join(problems)}")
            else:
                found.append(p)
    return found, wrong


__all__ = ["Check", "Finding", "Inputs", "Pattern", "Query", "Verdict", "discover", "rows_of"]

"""What the venue's asset list and our industry codes said on one day. Pure; no I/O.

The factor model's backtest applies today's stock/fund mask, borrow flags and industry to every past date (Frontier bot report, D3), so a past book
is filtered with what became true later. Those attributes cannot be recovered afterwards. A dated copy, kept from now on, is what lets a later test
use only what was known; before the first copy they stay unknown.
"""
from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Tuple

MIN_SYMBOLS = 5000                # the live list holds over 10,000; a short reply is a partial one and is not stored as the day's list
FIELDS = ("kind", "shortable", "easy_to_borrow", "exchange", "sic", "overnight")    # overnight added 29 Nov; the first copies lack it


def build_snapshot(assets: Mapping[str, List[Any]], sic: Mapping[str, int]) -> Optional[Tuple[Dict[str, list], Dict[str, int]]]:
    """({symbol: [kind, shortable, easy_to_borrow, exchange, sic or None, overnight flags or None]}, counts), or None when the list is too short to be the whole one.
    `assets` is asset_universe.compact()'s output."""
    if len(assets) < MIN_SYMBOLS:
        return None
    rows = {sym: [row[0], bool(row[1]), bool(row[2]), row[4] if len(row) > 4 else "", sic.get(sym), list(row[5]) if len(row) > 5 else None]
            for sym, row in assets.items()}
    counts = {"symbols": len(rows),
              "stocks": sum(r[0] == "stock" for r in rows.values()),
              "easy_to_borrow_stocks": sum(r[0] == "stock" and r[1] and r[2] for r in rows.values()),
              "with_sic": sum(r[4] is not None for r in rows.values())}
    return rows, counts


__all__ = ["FIELDS", "MIN_SYMBOLS", "build_snapshot"]

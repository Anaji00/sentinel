"""Counts of the trader's risk-off vetoes per book side and type (B2, 27 Nov 2026). Pure; read-only reporting, never used by the trader."""
from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping

from shared.utils import auto_trade as at

TYPES = ("8-K", "divergence")


def kind_of(reason: str) -> str:
    return "8-K" if str(reason).startswith("8-K") else "divergence"


def count_by_side(vetoes: Mapping[str, str], long: Iterable[str], short: Iterable[str]) -> Dict[str, Dict[str, int]]:
    """{long|short|neither: {8-K: n, divergence: n}} for a {ticker: reason} mapping; each name counts once."""
    longs, shorts = {str(t).upper() for t in long}, {str(t).upper() for t in short}
    out = {side: {k: 0 for k in TYPES} for side in ("long", "short", "neither")}
    for ticker, reason in vetoes.items():
        t = str(ticker).upper()
        side = "long" if t in longs else "short" if t in shorts else "neither"
        out[side][kind_of(reason)] += 1
    return out


def replay_counts(long: Iterable[str], short: Iterable[str], eight_k: Iterable[Mapping[str, Any]], divergences: Iterable[Mapping[str, Any]]) -> Dict[str, Dict[str, int]]:
    """The same rules the trader applies, run once per type so a name hit by both is counted under each (the book keeps only its first reason)."""
    longs, shorts = list(long), list(short)
    eight = count_by_side(at.veto_names(longs, shorts, list(eight_k), []), longs, shorts)
    div = count_by_side(at.veto_names(longs, shorts, [], list(divergences)), longs, shorts)
    return {side: {"8-K": eight[side]["8-K"], "divergence": div[side]["divergence"]} for side in ("long", "short")}


__all__ = ["TYPES", "count_by_side", "kind_of", "replay_counts"]

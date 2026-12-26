"""Jetties, loading terminals, breakwaters, small islands and platforms, so that radar does not call them ships.

shared/data/sea_structures.json holds, for each ship area, the 20 m cells that stood out from the water in nearly every clear photo of a whole
year (scripts/build_sea_structures.py). Checked on 26 December 2026 against the 40 longest radar readings of eleven days: ten were an island
in the strait, Kharg's terminals, breakwaters and Fujairah's oil pier, each with over 90% of its centre line within 40 m of a cell. The other
30 were ships, with 4% at most. A ship tied up along a structure cannot be told from it and is left out with it.
"""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
from scipy import ndimage

DATA = Path(__file__).resolve().parents[1] / "data" / "sea_structures.json"
CELL_M = 20
# Radar places steel a pixel or two off its map position.
REACH_M = 40


def pack(cells: Iterable[Tuple[int, int]]) -> List[List[int]]:
    """Cells (north, east), counted in 20 m steps, as runs [north, first east, how many]."""
    runs: List[List[int]] = []
    for north, east in sorted(set(cells)):
        if runs and runs[-1][0] == north and runs[-1][1] + runs[-1][2] == east:
            runs[-1][2] += 1
        else:
            runs.append([north, east, 1])
    return runs


@lru_cache(maxsize=1)
def _held() -> Dict[str, Dict[str, object]]:
    return json.loads(DATA.read_text(encoding="utf-8"))


def structure_map(area: str, epsg: int, east: float, north: float, pixel_m: float, rows: int, cols: int) -> Optional[np.ndarray]:
    """Where a structure stands on a picture's own grid, with the reach around it. None when the area was never drawn."""
    held = _held().get(area)
    if held is None or held["epsg"] != epsg:
        return None
    return draw(held["runs"], east, north, pixel_m, rows, cols)       # type: ignore[arg-type]


def draw(runs: Sequence[Sequence[int]], east: float, north: float, pixel_m: float, rows: int, cols: int) -> np.ndarray:
    out = np.zeros((rows, cols), dtype=bool)
    if runs:
        n, e, count = np.array(runs).T
        at = np.repeat(n, count)
        along = np.concatenate([np.arange(first, first + k) for first, k in zip(e, count)])
        r = np.floor((north - (at + 0.5) * CELL_M) / pixel_m).astype(int)
        c = np.floor(((along + 0.5) * CELL_M - east) / pixel_m).astype(int)
        here = (r >= 0) & (r < rows) & (c >= 0) & (c < cols)
        out[r[here], c[here]] = True
    return ndimage.binary_dilation(out, np.ones((3, 3)), iterations=int(REACH_M // pixel_m))


__all__ = ["CELL_M", "DATA", "draw", "pack", "structure_map"]

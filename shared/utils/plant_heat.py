"""
shared/utils/plant_heat.py

How many of a gas plant's flares and furnaces are burning, from free Sentinel-2 passes. Pure: the reading is in
services/collector-macro/plant_heat.py.

A flame is far brighter in the short-wave infrared (band 12) than hot ground or a pale roof. "Steady spots" are the places that were hot in at
least 60% of the clear passes between 1 January and 27 February 2026, before the war; they are frozen in shared/data/plant_heat_baseline.json
with the 2026 passes read on 25 December 2026. Each later clear pass counts how many of those spots are hot. That is a sign of activity, not of
output: a plant flares more when it trips, and one flare can serve several units.
"""
from __future__ import annotations

import json
import struct
import zlib
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
from pydantic import BaseModel

CREDIT = "Copernicus Sentinel-2, European Space Agency"
FEED = "plant_heat"
BASELINE = Path(__file__).resolve().parents[1] / "data/plant_heat_baseline.json"

HOT_MIN = 0.6                                            # band 12 reflectance
HOT_OVER_B11 = 1.2                                       # hotter surfaces peak at longer wavelengths
HOT_OVER_B8A = 0.25                                      # sunlit pale ground is bright in both
MISSING_MAX = CLOUD_MAX = 0.05
SCL_MISSING, SCL_CLOUD = 0, (8, 9)                       # classes of the scene map: no data; cloud, medium and high probability
MARK_PX, LINE_PX = 7, 2                                  # two pixels, so a frame survives the picture being shown at half size


class Plant(BaseModel):
    """`row` and `col` are the window's corner in the tile's 20 m grid; `spots` are pixels inside the window."""
    name: str
    what: str
    tile: str
    row: int
    col: int
    height: int
    width: int
    before_scenes: int
    spots: List[List[Tuple[int, int]]]
    history: Dict[date, int]
    pictures: List[date]                                 # passes kept as files in frontend/public/places/plants

    @property
    def before(self) -> float:
        """Spots burning on an average clear pass before the war."""
        held = [lit for day, lit in self.history.items() if day < WAR]
        return sum(held) / len(held)


WAR = date(2026, 2, 28)


@lru_cache(maxsize=1)
def plants() -> Dict[str, Plant]:
    return {key: Plant.model_validate(value) for key, value in json.loads(BASELINE.read_text(encoding="utf-8")).items()}


def is_clear(scl: np.ndarray) -> bool:
    return bool((scl == SCL_MISSING).mean() <= MISSING_MAX and np.isin(scl, SCL_CLOUD).mean() <= CLOUD_MAX)


def hot_mask(b8a: np.ndarray, b11: np.ndarray, b12: np.ndarray) -> np.ndarray:
    """Pixels with a flame, from reflectance (0 to about 1)."""
    return (b12 > HOT_MIN) & (b12 > HOT_OVER_B11 * b11) & (b12 - b8a > HOT_OVER_B8A)


def lit_spots(plant: Plant, hot: np.ndarray) -> List[int]:
    """The numbers of the steady spots with at least one hot pixel."""
    if hot.shape != (plant.height, plant.width):
        raise ValueError(f"the window is {hot.shape}, not {(plant.height, plant.width)}")
    return [i for i, spot in enumerate(plant.spots) if any(hot[r, c] for r, c in spot)]


def picture(plant: Plant, b8a: np.ndarray, b11: np.ndarray, b12: np.ndarray, lit: List[int]) -> bytes:
    """The pass in infrared as a PNG, a white frame around each burning spot."""
    rgb = np.clip(np.stack([b12, b11, b8a], axis=-1) / 0.9, 0.0, 1.0) ** 0.7
    image = (rgb * 255).astype(np.uint8)
    for i in lit:
        rows, cols = zip(*plant.spots[i])
        r, c = sum(rows) // len(rows), sum(cols) // len(cols)
        top, bottom = max(0, r - MARK_PX), min(plant.height, r + MARK_PX + 1)
        left, right = max(0, c - MARK_PX), min(plant.width, c + MARK_PX + 1)
        inside = image[top + LINE_PX:bottom - LINE_PX, left + LINE_PX:right - LINE_PX].copy()
        image[top:bottom, left:right] = 255
        image[top + LINE_PX:bottom - LINE_PX, left + LINE_PX:right - LINE_PX] = inside
    return _png(image)


def _png(image: np.ndarray) -> bytes:
    height, width, _ = image.shape

    def chunk(kind: bytes, body: bytes) -> bytes:
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body))

    raw = b"".join(b"\0" + image[r].tobytes() for r in range(height))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b""))


__all__ = ["CREDIT", "FEED", "Plant", "WAR", "hot_mask", "is_clear", "lit_spots", "picture", "plants"]

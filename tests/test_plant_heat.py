"""Counting flames at a gas plant: heat against bright ground, clear passes only, and a frozen set of spots with its pictures."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from shared.utils import plant_heat as heat
from shared.utils.sensitive_places import PLACES

ROOT = Path(__file__).resolve().parents[1]


def test_a_flame_is_hot_and_a_white_roof_is_not() -> None:
    b8a, b11, b12 = np.array([[0.3, 0.8, 0.3, 0.3]]), np.array([[0.5, 0.8, 0.45, 0.9]]), np.array([[1.1, 0.85, 0.5, 1.0]])
    assert heat.hot_mask(b8a, b11, b12).tolist() == [[True, False, False, False]]


def test_a_cloudy_or_half_missing_pass_is_not_counted() -> None:
    clear = np.full((20, 20), 5)
    cloudy, missing = clear.copy(), clear.copy()
    cloudy[:2], missing[:, :2] = 9, 0
    assert heat.is_clear(clear) and not heat.is_clear(cloudy) and not heat.is_clear(missing)


def test_spots_are_counted_once_and_only_where_the_plant_burned_before() -> None:
    plant = heat.plants()["ras_laffan"]
    hot = np.zeros((plant.height, plant.width), dtype=bool)
    assert heat.lit_spots(plant, hot) == []
    for r, c in plant.spots[3]:
        hot[r, c] = True
    assert heat.lit_spots(plant, hot) == [3]
    assert len(heat.lit_spots(plant, np.ones_like(hot))) == len(plant.spots) == 34
    with pytest.raises(ValueError):
        heat.lit_spots(plant, hot[:-1])


def test_the_picture_is_a_png_of_the_window() -> None:
    plant = heat.plants()["ras_laffan"]
    ground = np.full((plant.height, plant.width), 0.3)
    image = heat.picture(plant, ground, ground, ground, [0, 1])
    assert image[:8] == b"\x89PNG\r\n\x1a\n" and int.from_bytes(image[16:20], "big") == plant.width


def test_every_watched_plant_has_a_baseline_and_its_pictures() -> None:
    for place in PLACES.values():
        for key in place.plants:
            plant = heat.plants()[key]
            assert plant.before > 0.85 * len(plant.spots) and max(plant.history.values()) <= len(plant.spots)
            for day in plant.pictures:
                assert day in plant.history and (ROOT / f"frontend/public/places/plants/{key}-{day:%Y%m%d}.webp").exists()

"""Counting flames at a gas plant: heat against bright ground, clear passes only, and a frozen set of spots with its pictures."""
from __future__ import annotations

import asyncio
import importlib.util
from datetime import date, datetime, timezone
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


class _Heat:
    """plant_heat as the collector uses it."""

    def __init__(self) -> None:
        self.rows: dict = {}

    async def query(self, _sql: str, key: str) -> list:
        return [{"day": d} for k, d in self.rows if k == key]

    async def execute(self, sql: str, key: str, *rest: object) -> None:
        if "INSERT" in sql:
            self.rows[(key, rest[0])] = rest


def _collector(monkeypatch: pytest.MonkeyPatch, clouded: tuple = (), broken: str = ""):
    monkeypatch.syspath_prepend(str(ROOT / "services/collector-ships"))
    spec = importlib.util.spec_from_file_location("ships_plant_heat_test", ROOT / "services/collector-ships/plant_heat.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    read: list = []

    async def scenes(_session, tile, since, today):
        if tile == broken:
            raise mod.images.ImageUnavailable("HTTP 503")
        days = [date(2026, 12, 24), date(2026, 12, 27), date(2026, 12, 29)]
        return [mod.images.PhotoScene(f"S2B_{tile}_{d:%Y%m%d}_0_L2A", tile, "") for d in days if since <= d <= today]

    async def one(_session, scene, plant):
        read.append(scene.scene)
        return None if mod.scene_day(scene) in clouded else (20, b"png")

    async def when(_session, scene):
        return datetime(2026, 12, 24, 7, tzinfo=timezone.utc)

    monkeypatch.setattr(mod.images, "list_photos", scenes)
    monkeypatch.setattr(mod.images, "photo_time", when)
    monkeypatch.setattr(mod, "read_pass", one)
    return mod, read


def test_each_clear_pass_is_stored_once_and_a_clouded_one_never(monkeypatch: pytest.MonkeyPatch) -> None:
    mod, read = _collector(monkeypatch, clouded=(date(2026, 12, 27),))
    db = _Heat()
    assert asyncio.run(mod.sync(None, db, date(2026, 12, 30))) == (4, date(2026, 12, 29), "2 passes under cloud")
    assert {d for _k, d in db.rows} == {date(2026, 12, 24), date(2026, 12, 29)}
    read.clear()
    assert asyncio.run(mod.sync(None, db, date(2026, 12, 30)))[0] == 0 and not read


def test_one_plant_failing_does_not_stop_the_other_and_is_not_a_success(monkeypatch: pytest.MonkeyPatch) -> None:
    mod, _ = _collector(monkeypatch, broken=heat.plants()["ras_laffan"].tile)
    db = _Heat()
    with pytest.raises(mod.images.ImageUnavailable, match="Ras Laffan"):
        asyncio.run(mod.sync(None, db, date(2026, 12, 24)))
    assert [k for k, _d in db.rows] == ["asaluyeh"]
